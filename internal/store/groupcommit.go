package store

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// Concurrent writers preparing records for one UTC day can share a sync.
// After observing overlapping transactions on a slow disk, briefly let a
// group fill up again. No wait on the first write, on a serial workload,
// after a pause, or if the last disk commit was fast.
type commitQueue struct {
	saving         <-chan struct{}
	mu             sync.Mutex
	open           *commitGroup
	active, target int
	last           time.Time
	day            string
	delay          time.Duration
}
type commitGroup struct {
	busy   bool
	day    string
	size   int
	txns   []*transaction
	done   chan struct{}
	ready  chan struct{}
	target int
	err    error
}
type transaction struct {
	ctx      context.Context
	batch    batch
	frame    []byte
	canceled error
}

func (db *DB) writeDays(ctx context.Context, tenant logdata.Tenant, days map[string][]logdata.Row) error {
	// A multi-day request retains its original exclusion from administrative
	// changes across all its days, with a detached-day preflight check.
	exclusive := len(days) != 1
	if exclusive {
		db.writer.Lock()
		defer db.writer.Unlock()
		if err := db.canWrite(ctx); err != nil {
			return err
		}
		for day := range days {
			if db.detached[day] {
				return ErrDetached
			}
		}
	}
	for _, day := range slices.Sorted(maps.Keys(days)) {
		if err := db.writeDay(ctx, tenant, day, days[day], exclusive); err != nil {
			return err
		}
	}
	return nil
}

func (db *DB) writeDay(ctx context.Context, tenant logdata.Tenant, day string, rows []logdata.Row, exclusive bool) error {
	for len(rows) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, size := 0, 0
		b := batch{tenant: tenant}
		for n < len(rows) && n < 4096 && size < 4<<20 {
			b.extend(n, rows[n].Time)
			next := rows[n].Size()
			if next > 2<<20 {
				return errors.New("row exceeds 2 MiB")
			}
			n++
			size += next
		}
		b.rows, b.size = rows[:n:n], size
		if err := db.prepareWrite(ctx, day, b, exclusive); err != nil {
			return err
		}
		rows = rows[n:]
	}
	return nil
}

func (db *DB) prepareWrite(ctx context.Context, day string, b batch, exclusive bool) error {
	if db.Buffered() {
		// The WAL encoder normally verifies these invariants. Buffered
		// writes must be just as safe to seal as replayed rows.
		for _, r := range b.rows {
			if r.Fields["_stream"] == "" || r.Fields["_msg"] == "" {
				return errors.New("row missing stream or message")
			}
			for k := range r.Fields {
				if len(k) > 128 {
					return errors.New("field name exceeds storage limit of 128 bytes")
				}
			}
		}
		if !exclusive {
			db.writer.Lock()
			defer db.writer.Unlock()
		}
		return db.commit(day, []*transaction{{ctx: ctx, batch: b}})
	}
	buf := walBuffers.Get().(*walBuffer)
	defer buf.release()
	frame, err := buf.marshal(b)
	if err != nil {
		return err
	}
	txn := &transaction{ctx: ctx, batch: b, frame: frame}
	if exclusive {
		return db.commit(day, []*transaction{txn})
	}
	q := &db.queue
	group, lead, previous := q.join(day, txn)
	if lead {
		if previous != nil {
			<-previous
		}
		if ready, delay := q.wait(group, previous != nil, time.Now()); delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-ready:
			case <-ctx.Done():
			case <-timer.C:
			}
			timer.Stop()
		}
		db.writer.Lock()
		q.mu.Lock()
		q.saving = group.done
		if q.open == group {
			q.open = nil
		}
		q.mu.Unlock()
		start := time.Now()
		group.err = db.commit(day, group.txns)
		q.leave(group, start, time.Now())
		close(group.done)
		db.writer.Unlock()
	} else {
		<-group.done
	}
	if txn.canceled != nil {
		return txn.canceled
	}
	return group.err
}

const (
	maxGroupBytes    = 4 << 20
	busyGroupBytes   = 12 << 20
	busyWriters      = 8
	maxGroupRequests = 128
	maxGroupDelay    = 600 * time.Microsecond
	groupIdle        = 4 * time.Millisecond
)

// join returns the previous commit to await only to a leader. It never waits while
// holding writer or the queue mutex. The writer lock still orders all WAL
// appends, publication and administrative operations.
func (q *commitQueue) join(day string, txn *transaction) (*commitGroup, bool, <-chan struct{}) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.active++
	group := q.open
	// Only extend a group under observed pressure. All transactions
	// already own their frames. Combining more of them changes neither
	// the individual frame size nor the acknowledgement point.
	busy := q.busy(day, time.Now())
	if group != nil && group.day == day && busy {
		group.busy = true
	}
	lead := group == nil || group.day != day || group.size+txn.batch.size > group.byteLimit() || len(group.txns) >= maxGroupRequests
	if lead {
		if group != nil {
			group.wake()
		}
		group = &commitGroup{day: day, busy: busy, done: make(chan struct{})}
		q.open = group
	}
	group.txns = append(group.txns, txn)
	group.size += txn.batch.size
	if group.ready != nil && !group.canGrow(group.target) {
		group.wake()
	}
	return group, lead, q.saving
}

// A leader may return from the previous sync just ahead of its
// followers. Reuse the observed overlap only for the same day and
// only during the existing coalescing window.
func (q *commitQueue) busy(day string, now time.Time) bool {
	return q.active > busyWriters || q.target > busyWriters && q.day == day && now.Sub(q.last) < groupIdle
}

func (g *commitGroup) byteLimit() int {
	if g.busy {
		return busyGroupBytes
	}
	return maxGroupBytes
}

// Wait only when the rest of the observed concurrent requests would
// fit in one commit at the current mean request size. A new large request
// can make the group ineligible and release the leader immediately.
func (g *commitGroup) canGrow(target int) bool {
	return target > len(g.txns) && g.size*target <= g.byteLimit()*len(g.txns)
}

// A group queued during a previous sync cannot meet its concurrency target
// until those clients receive their responses and prepare the next batch.
// Give it up to part of a sync to converge. Once clients are synchronized
// the shorter window only has to cover the spread in their arrival times.
func (q *commitQueue) wait(group *commitGroup, queued bool, now time.Time) (<-chan struct{}, time.Duration) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.open != group || q.day != group.day || q.delay == 0 || !group.canGrow(q.target) || now.Sub(q.last) >= groupIdle {
		return nil, 0
	}
	group.ready = make(chan struct{})
	group.target = q.target
	delay := q.delay
	// Small requests on slow disks can arrive a scheduler tick apart.
	// Give them the same bounded window as a queued group. Reaching
	// the observed target still wakes the leader immediately.
	if queued || (delay == maxGroupDelay && group.size <= 16<<10) {
		delay *= 2
	}
	return group.ready, delay
}

// Called with q.mu held. An incompatible day or a full group should never
// leave the previous leader waiting for a writer that can no longer join.
func (g *commitGroup) wake() {
	if g.ready != nil {
		close(g.ready)
		g.ready = nil
	}
}

func (q *commitQueue) leave(g *commitGroup, start, end time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.saving = nil
	q.target = min(q.active, maxGroupRequests)
	q.active -= len(g.txns)
	q.day = g.day
	q.last = end
	q.delay = min(maxGroupDelay, end.Sub(start)/5)
	if g.err != nil || q.delay < 100*time.Microsecond {
		q.delay = 0
	}
}

func (db *DB) canWrite(ctx context.Context) error {
	if db.closed {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	free, _, err := db.space()
	if err != nil {
		return err
	}
	if free < db.opts.MinFreeBytes {
		return ErrLowSpace
	}
	return nil
}

// commit must hold writer. Do not let a canceled client cancel a different
// tenant's transaction. In the default mode sync before publishing.
func (db *DB) commit(day string, txns []*transaction) error {
	active := txns[:0]
	for _, tx := range txns {
		if tx.canceled = tx.ctx.Err(); tx.canceled == nil {
			active = append(active, tx)
		}
	}
	if len(active) == 0 {
		return txns[0].canceled
	}
	if err := db.canWrite(context.Background()); err != nil {
		return err
	}
	if db.detached[day] {
		return ErrDetached
	}
	p := db.days[day]
	if p == nil {
		var err error
		p, err = db.loadPartition(day, true)
		if err != nil {
			return err
		}
		db.mu.Lock()
		db.days[day] = p
		db.mu.Unlock()
	}
	if p.poisoned != nil {
		return p.poisoned
	}
	// A failed compression job has to make progress before we accept another
	// batch. This bounds pending data even if disk space is exhausted.
	if p.retrySeal {
		if err := db.flushDay(p); err != nil {
			return err
		}
	}
	if db.Buffered() {
		// Sequence numbers are committed with the manifest at seal time.
		// A previously synced WAL remains intact until that checkpoint.
		p.seq += uint64(len(active))
	} else {
		if err := p.appendWAL(active); err != nil {
			return err
		}
		db.syncs.Add(1)
		db.transactions.Add(uint64(len(active)))
	}
	db.mu.Lock()
	for _, tx := range active {
		b := tx.batch
		if b.packed != nil && db.cache != nil {
			b.generation = lastPartID.Add(1)
		}
		p.hot = append(p.hot, b)
		p.hotSize += b.size
		db.stored.Add(uint64(b.count()))
		db.publishLocked(b)
	}
	db.mu.Unlock()
	if p.hotSize >= db.opts.HotBytes {
		if err := db.maybeSeal(p); err != nil {
			db.recordFailure(err)
			return err
		}
	}
	return nil
}
