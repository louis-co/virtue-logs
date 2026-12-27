package store

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

type snapshot struct {
	reads *partReads
	days  []*partition
	parts []*part
	hot   []batch
}

func (db *DB) captureLocked() snapshot {
	v := snapshot{reads: db.reads}
	for _, day := range slices.Sorted(maps.Keys(db.days)) {
		p := db.days[day]
		p.readers.Add(1)
		v.days = append(v.days, p)
		for _, a := range p.parts {
			a.pin()
			v.parts = append(v.parts, a)
		}
		for _, a := range p.staged {
			a.pin()
			v.parts = append(v.parts, a)
		}
		v.hot = append(v.hot, p.hot...)
	}
	return v
}
func (v snapshot) release() {
	for _, p := range v.parts {
		p.release()
	}
	for _, p := range v.days {
		p.readers.Done()
	}
}

func (v snapshot) scan(ctx context.Context, t logdata.Tenant, o ScanOptions, visit func([]logdata.Row) error) error {
	parts := func() error {
		if o.Parallelism > 1 && len(v.parts) > 1 {
			parts := slices.Clone(v.parts)
			if o.Reverse {
				slices.Reverse(parts)
			}
			return parallelScan(ctx, v.reads, parts, t, o, visit)
		}
		for i := range v.parts {
			j := i
			if o.Reverse {
				j = len(v.parts) - 1 - i
			}
			if err := v.parts[j].scan(ctx, v.reads, false, t, o, visit); err != nil {
				return err
			}
		}
		return nil
	}
	hot := func() error {
		for i := range v.hot {
			if err := ctx.Err(); err != nil {
				return err
			}
			j := i
			if o.Reverse {
				j = len(v.hot) - 1 - i
			}
			b := v.hot[j]
			if b.tenant != t {
				continue
			}
			if o.Start != 0 && b.last < o.Start || o.End != 0 && b.first >= o.End {
				if o.Stats != nil {
					o.Stats.BlocksSkipped++
				}
				continue
			}
			b.rows = b.expanded()
			if o.Stats != nil {
				o.Stats.BlocksRead++
				o.Stats.RowsRead += uint64(len(b.rows))
				if o.Details {
					if err := hotDetails(b.rows, o); err != nil {
						return err
					}
				}
			}
			rows := make([]logdata.Row, 0, len(b.rows))
			for _, r := range b.rows {
				if !o.includes(r.Time) {
					continue
				}
				if o.Columns == nil {
					r.Fields = maps.Clone(r.Fields)
				} else {
					projected := make(map[string]string, len(o.Columns))
					for _, k := range o.Columns {
						if val := r.Fields[k]; val != "" {
							projected[k] = val
						}
					}
					r.Fields = projected
				}
				if o.Stats != nil {
					o.Stats.ValuesRead += uint64(len(r.Fields))
					if o.Columns != nil {
						for _, v := range r.Fields {
							o.Stats.RawBytes += uint64(len(v))
						}
					}
				}
				rows = append(rows, r)
			}
			if o.Stats != nil && o.Columns == nil {
				o.Stats.RawBytes += uint64(b.size)
			}
			if o.Reverse {
				slices.Reverse(rows)
			}
			if len(rows) != 0 {
				if err := visit(rows); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if o.Reverse {
		if err := hot(); err != nil {
			return err
		}
		return parts()
	}
	if err := parts(); err != nil {
		return err
	}
	return hot()
}

// Scan hands private, mutable rows to visit. It never holds a store lock during
// a callback. Reverse changes scan preference, not global sort order.
func (db *DB) Scan(ctx context.Context, t logdata.Tenant, o ScanOptions, visit func([]logdata.Row) error) error {
	db.mu.RLock()
	if db.closed {
		db.mu.RUnlock()
		return ErrClosed
	}
	v := db.captureLocked()
	db.mu.RUnlock()
	defer v.release()
	if err := ctx.Err(); err != nil {
		return err
	}
	return v.scan(ctx, t, o, visit)
}

func (db *DB) Tenants(ctx context.Context, start, end int64) ([]logdata.Tenant, error) {
	return db.TenantsLimited(ctx, start, end, 0)
}

var ErrTooManyTenants = errors.New("tenant discovery candidate limit exceeded")

// TenantsLimited caps the number of distinct candidate IDs, including
// unresolved block ranges. Zero disables the cap. Never return a partial list.
func (db *DB) TenantsLimited(ctx context.Context, start, end int64, maxTenants int) ([]logdata.Tenant, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if maxTenants < 0 {
		return nil, ErrTooManyTenants
	}
	db.mu.RLock()
	if db.closed {
		db.mu.RUnlock()
		return nil, ErrClosed
	}
	v := db.captureLocked()
	db.mu.RUnlock()
	defer v.release()
	opts := ScanOptions{Start: start, End: end, Columns: []string{}}
	// A true entry has an event in the interval. A false entry needs an
	// exact scan because its block only overlaps the requested bounds.
	found := map[logdata.Tenant]bool{}
	for _, b := range v.hot {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if b.hasTime(opts) {
			found[b.tenant] = true
			if maxTenants > 0 && len(found) > maxTenants {
				return nil, ErrTooManyTenants
			}
		}
	}
	for _, p := range v.parts {
		for _, b := range p.blocks {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if opts.includes(b.First) || opts.includes(b.Last) {
				found[b.Tenant] = true
			} else if !found[b.Tenant] && b.mightMatch(b.Tenant, opts) {
				found[b.Tenant] = false
			}
			if maxTenants > 0 && len(found) > maxTenants {
				return nil, ErrTooManyTenants
			}
		}
	}
	matched := errors.New("found tenant")
	for t, certain := range found {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if certain {
			continue
		}
		err := v.scan(ctx, t, opts, func([]logdata.Row) error { return matched })
		switch err {
		case matched:
		case nil:
			delete(found, t)
		default:
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	result := slices.SortedFunc(maps.Keys(found), compareTenants)
	if result == nil {
		result = []logdata.Tenant{}
	}
	return result, nil
}

var ErrTailLag = errors.New("tail consumer fell behind")

type subscription struct {
	t   logdata.Tenant
	ch  chan []logdata.Row
	lag atomic.Bool
}

// OpenTail registers a subscriber and captures its history in the same critical
// section. Concurrent appends land on exactly one side of that boundary.
type Tail struct {
	db   *DB
	sub  *subscription
	v    snapshot
	once sync.Once
}

func (db *DB) OpenTail(t logdata.Tenant) (*Tail, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil, ErrClosed
	}
	sub := &subscription{t: t, ch: make(chan []logdata.Row, 64)}
	db.watchers[sub] = struct{}{}
	return &Tail{db: db, sub: sub, v: db.captureLocked()}, nil
}
func (t *Tail) History(ctx context.Context, o ScanOptions, visit func([]logdata.Row) error) error {
	var err error
	t.once.Do(func() {
		defer t.v.release()
		err = t.v.scan(ctx, t.sub.t, o, visit)
		t.v = snapshot{}
	})
	return err
}

// Updates contains immutable batches in commit order. The consumer must clone
// fields before using a query transform which could change them.
func (t *Tail) Updates() <-chan []logdata.Row { return t.sub.ch }
func (t *Tail) Err() error {
	if t.sub.lag.Load() {
		return ErrTailLag
	}
	return nil
}
func (t *Tail) Close() {
	t.once.Do(func() { t.v.release(); t.v = snapshot{} })
	t.db.mu.Lock()
	if _, ok := t.db.watchers[t.sub]; ok {
		delete(t.db.watchers, t.sub)
		close(t.sub.ch)
	}
	t.db.mu.Unlock()
}
func (db *DB) publishLocked(b batch) {
	for s := range db.watchers {
		if s.t != b.tenant {
			continue
		}
		if b.rows == nil {
			b.rows = b.expanded()
		}
		select {
		case s.ch <- b.rows:
		default:
			s.lag.Store(true)
			delete(db.watchers, s)
			close(s.ch)
		}
	}
}

// Read immutable parts concurrently but visit them in deterministic order.
// Unbuffered handoff limits each reader to one outstanding decoded block.
func parallelScan(ctx context.Context, reads *partReads, parts []*part, t logdata.Tenant, o ScanOptions, visit func([]logdata.Row) error) error {
	type reader struct {
		output chan []logdata.Row
		err    error
		stats  ScanStats
	}
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	for group := range slices.Chunk(parts, min(8, o.Parallelism)) {
		readers := make([]reader, len(group))
		for i, a := range group {
			r := &readers[i]
			r.output = make(chan []logdata.Row)
			wg.Go(func() {
				defer close(r.output)
				local := o
				local.Stats = &r.stats
				if o.Stats != nil {
					local.Stats.details = o.Stats.details
				}
				r.err = a.scan(ctx, reads, false, t, local, func(batch []logdata.Row) error {
					select {
					case <-ctx.Done():
						return ctx.Err()
					case r.output <- batch:
						return nil
					}
				})
			})
		}
		for i := range readers {
			r := &readers[i]
			for batch := range r.output {
				if err := visit(batch); err != nil {
					return err
				}
			}
			if r.err != nil {
				return r.err
			}
			if o.Stats != nil {
				o.Stats.Add(r.stats)
			}
		}
	}
	return nil
}

// Parallel readers share a single budget, even while their private columns
// are waiting to be merged. Keep the first failure for callers of Add that
// receive statistics separately from the last row batch.
type detailBudget struct {
	mu      sync.Mutex
	charge  func(int64) error
	charged int
	err     error
}

// LimitDetails installs a per-scan reservation for physical column records.
// The callback is serialized across all readers and stays local to this scan.
func (s *ScanStats) LimitDetails(charge func(int64) error) {
	s.details = &detailBudget{charge: charge}
}

func (b *detailBudget) reserve(n int, bytes int64) error {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.reserveLocked(n, bytes)
}

func (b *detailBudget) reserveLocked(n int, bytes int64) error {
	if b.err == nil && bytes > 0 {
		b.err = b.charge(bytes)
		if b.err == nil {
			b.charged += n
		}
	}
	return b.err
}

// CheckDetails reports merge failures and accounts for sources that fill
// Columns directly. Parallel readers may have prepaid more than is visible.
func (s *ScanStats) CheckDetails() error {
	b := s.details
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.charged >= len(s.Columns) {
		return b.err
	}
	cols := s.Columns[b.charged:]
	return b.reserveLocked(len(cols), columnBytes(cols))
}

func columnBytes(cols []ColumnStats) int64 {
	var n int64
	for _, c := range cols {
		n += c.RetainedBytes()
	}
	return n
}

func (s *ScanStats) Add(other ScanStats) {
	s.buildingMasks = s.buildingMasks || other.buildingMasks
	s.BlocksRead += other.BlocksRead
	s.BlocksSkipped += other.BlocksSkipped
	s.BytesRead += other.BytesRead
	s.RowsRead += other.RowsRead
	s.ValuesRead += other.ValuesRead
	s.TimestampBytes += other.TimestampBytes
	s.RawBytes += other.RawBytes
	s.Partial = s.Partial || other.Partial
	// Shard completions arrive without a local reservation. Reader-local
	// columns from this scan were already charged before append.
	if s.details != nil && s.details != other.details && s.details.reserve(len(other.Columns), columnBytes(other.Columns)) != nil {
		return
	}
	s.Columns = append(s.Columns, other.Columns...)
}

// Subscription gives local and remote readers the same history/live boundary.
// History is invoked once, before receiving updates. Close releases all
// retained parts even when the caller cancels before reading the first batch.
type Subscription interface {
	History(context.Context, ScanOptions, func([]logdata.Row) error) error
	Updates() <-chan []logdata.Row
	Err() error
	Close()
}

func (db *DB) Subscribe(ctx context.Context, t logdata.Tenant) (Subscription, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return db.OpenTail(t)
}

// hotDetails reports the actual, uncompressed fields of a pending batch.
// A missing field on one row disqualifies a constant even if every present
// value is identical. No synthetic dictionary or filter cost is charged.
func hotDetails(rows []logdata.Row, o ScanOptions) error {
	if len(rows) == 0 {
		return nil
	}
	type entry struct {
		first        string
		count, bytes int
		varied       bool
	}
	fields := map[string]entry{}
	stream := ""
	if o.needs("_stream") {
		stream = rows[0].Fields["_stream"]
	}
	for _, row := range rows {
		if row.Fields["_stream"] != stream {
			stream = ""
		}
		for k, v := range row.Fields {
			if !o.needs(k) {
				continue
			}
			f := fields[k]
			if f.count == 0 {
				if err := o.Stats.details.reserve(1, ColumnStats{Name: k}.RetainedBytes()); err != nil {
					return err
				}
				f.first = v
			}
			f.count++
			f.varied = f.varied || v != f.first
			f.bytes += len(v)
			fields[k] = f
		}
	}
	for _, key := range slices.Sorted(maps.Keys(fields)) {
		f := fields[key]
		c := ColumnStats{Name: key, Part: "inmemory", Kind: "inmemory", Stream: stream, Rows: len(rows), Bytes: f.bytes}
		if !f.varied && f.count == len(rows) {
			c.Kind = "const"
			c.Bytes = len(f.first)
		}
		if err := o.Stats.details.reserve(0, int64(len(c.Kind))+int64(len(c.Part))+int64(len(c.Stream))); err != nil {
			return err
		}
		o.Stats.Columns = append(o.Stats.Columns, c)
	}
	return nil
}
