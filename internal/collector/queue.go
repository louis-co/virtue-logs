package collector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"sync"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/klauspost/compress/zstd"
	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

var ErrFull = errors.New("log forwarding queue full")
var ErrClosed = errors.New("log forwarding queue closed")

type Config struct {
	Dir                 string
	Destinations        []Destination
	Shard               bool
	MaxBlockBytes       int
	MaxJSONLineBytes    int
	FileQuarantineBytes int64
	Queues              int
	FlushInterval       time.Duration
}

// Queue owns an exclusive on-disk spool. One worker per destination preserves
// FIFO delivery. More workers can drain independent packets in parallel.
type Queue struct {
	dir           string
	shard         bool
	blockSize     int
	jsonLineSize  int
	queues        int
	targets       []*target
	encoder       *zstd.Encoder
	decoder       *zstd.Decoder
	flushInterval time.Duration
	lock          *os.File
	cancel        context.CancelFunc
	workers       sync.WaitGroup
	closeOnce     sync.Once
	closeErr      error
	// writers serializes encoding, capacity checks, durable publication and
	// shutdown. Optional workers also hold writers during final removal,
	// never across a network request or a retry delay.
	writers        sync.Mutex
	sequence       uint64
	mu             sync.Mutex
	changed        chan struct{}
	closed         bool
	diskError      bool
	overflowErr    error
	removeOverflow func(packet) error
	refused        uint64
	hold           *deliveryHold
	mirrorDir      string
	uncertain      bool
	labelConflict  bool
	conflictStored bool
	held           quarantine
}

type target struct {
	*remote
	pending                                                   []packet
	pendingBytes                                              int64
	blocked                                                   bool
	claimed, readErrors                                       int
	nextSend                                                  time.Time
	sentRows, sentBytes, retries, droppedPackets, droppedRows uint64
	status                                                    int
	droppedBytes                                              uint64
	overflow, uncertainDrops                                  discarded
	delivery                                                  deliveryCounters
}

func Open(cfg Config) (*Queue, error) {
	return RelayOptions{}.Open(cfg, Auth{})
}

// Open validates the complete mirror configuration before taking ownership
// of any stored packet. Starting delivery workers is the final step.
func (o RelayOptions) Open(cfg Config, auth Auth) (*Queue, error) {
	if err := o.Validate(auth); err != nil {
		return nil, err
	}
	if len(cfg.Destinations) == 0 || len(cfg.Destinations) > 64 {
		return nil, errors.New("provide 1 to 64 remote write URLs")
	}
	if err := cfg.ValidateOverflow(); err != nil {
		return nil, err
	}
	if cfg.Dir == "" {
		return nil, errors.New("queue directory required")
	}
	if cfg.Queues == 0 {
		cfg.Queues = 1
	}
	if cfg.Queues < 1 || cfg.Queues > 32 || cfg.Queues*len(cfg.Destinations) > 128 {
		return nil, errors.New("remote write requires 1 to 32 workers per URL and at most 128 in total")
	}
	if cfg.MaxBlockBytes == 0 {
		cfg.MaxBlockBytes = 8 << 20
	}
	if cfg.MaxBlockBytes < 1 || cfg.MaxBlockBytes > 16<<20 {
		return nil, errors.New("remote write block limit must be 1 byte to 16 MiB")
	}
	if cfg.MaxJSONLineBytes == 0 {
		cfg.MaxJSONLineBytes = ingest.DefaultLineBytes
	}
	if cfg.MaxJSONLineBytes < 1 || cfg.MaxJSONLineBytes > 16<<20 {
		return nil, errors.New("remote write JSON line limit must be 1 byte to 16 MiB")
	}
	if cfg.FileQuarantineBytes < 0 || cfg.FileQuarantineBytes > 0 && o.MirrorKey.configured() {
		return nil, errors.New("file quarantine needs a nonnegative limit and cannot be combined with mirror control")
	}
	if cfg.FlushInterval < 0 || cfg.FlushInterval > time.Minute {
		return nil, errors.New("remote write flush interval must be between zero and one minute")
	}
	q := &Queue{dir: cfg.Dir, removeOverflow: removePacket, shard: cfg.Shard, blockSize: cfg.MaxBlockBytes, jsonLineSize: cfg.MaxJSONLineBytes, queues: cfg.Queues, changed: make(chan struct{}), flushInterval: cfg.FlushInterval}
	seen := map[string]bool{}
	for i, d := range cfg.Destinations {
		r, err := newRemote(d)
		if err != nil {
			return nil, fmt.Errorf("remote write destination %d: %w", i+1, err)
		}
		if seen[r.key] {
			return nil, errors.New("duplicate remote write destination and tenant")
		}
		seen[r.key] = true
		q.targets = append(q.targets, &target{remote: r})
	}
	if o.MirrorKey.configured() {
		if _, err := q.mirrorHandler(o, auth); err != nil {
			return nil, err
		}
	}
	lock, fresh, err := lockDir(cfg.Dir)
	if err != nil {
		return nil, err
	}
	q.lock = lock
	// Validate mirror ownership before creating or cleaning quarantine files.
	if err := q.openMirrorTracking(o.MirrorKey.configured(), fresh); err != nil {
		lock.Close()
		return nil, err
	}
	if err := q.held.open(cfg.Dir, cfg.FileQuarantineBytes); err != nil {
		lock.Close()
		return nil, err
	}
	if err := q.recover(syncDir); err != nil {
		lock.Close()
		return nil, err
	}
	q.encoder, err = zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(zstd.SpeedFastest))
	if err != nil {
		lock.Close()
		return nil, err
	}
	if q.flushInterval > 0 {
		q.decoder, err = zstd.NewReader(nil, zstd.WithDecoderConcurrency(2), zstd.WithDecoderMaxMemory(32<<20), zstd.WithDecodeAllCapLimit(true))
		if err != nil {
			q.encoder.Close()
			lock.Close()
			return nil, err
		}
	}
	var ctx context.Context
	ctx, q.cancel = context.WithCancel(context.Background())
	for _, t := range q.targets {
		for i := range cfg.Queues {
			q.workers.Go(func() { q.worker(ctx, t, i) })
		}
	}
	return q, nil
}

func (q *Queue) notify() {
	close(q.changed)
	q.changed = make(chan struct{})
}

// Rendezvous hashing keeps each tenant stream on one destination and avoids
// remapping unaffected streams when destination order changes.
func (q *Queue) shardFor(tenant logdata.Tenant, row logdata.Row) int {
	identity := tenant.String() + "\x00" + row.Fields["_stream"] + "\x00"
	best := 0
	var highest uint64
	for i, t := range q.targets {
		h := xxhash.Sum64String(identity + t.key)
		if h > highest {
			best, highest = i, h
		}
	}
	return best
}

func wireRecord(t logdata.Tenant, row logdata.Row, format string) ([]byte, error) {
	return encodeRecord(t, row, format, false)
}

func encodeRecord(t logdata.Tenant, row logdata.Row, format string, mirror bool) ([]byte, error) {
	f := maps.Clone(row.Fields)
	if f == nil {
		f = make(map[string]string)
	}
	delete(f, "_stream_id")
	if row.Time != 0 {
		f["_time"] = logdata.FormatTime(row.Time)
	}
	if stream := f["_stream"]; stream != "" && stream != "{}" {
		labels, err := logdata.ParseStream(stream)
		if err != nil {
			return nil, errors.New("invalid stream labels")
		}
		// OTLP attributes can shadow resource labels. Native v1 reads
		// label values from the fields, and JSONL validates them against
		// _stream, so preserve both values explicitly.
		for k, v := range labels {
			if mirror && v != "" && f[k] != v {
				return nil, ingest.ErrStreamConflict
			}
			if original := f[k]; original != "" && original != v {
				alias := "record." + k
				for f[alias] != "" || labels[alias] != "" {
					alias = "record." + alias
				}
				if len(alias) > 128 {
					return nil, errors.New("shadowed stream attribute name too long")
				}
				f[alias] = original
			}
			f[k] = v
		}
	}
	if format == "native" {
		return ingest.AppendNativeV1(nil, t, logdata.Row{Time: row.Time, Fields: f})
	}
	encoded, err := json.Marshal(f)
	if err != nil {
		return nil, err
	}
	return append(encoded, '\n'), nil
}

func (q *Queue) encode(ctx context.Context, t logdata.Tenant, rows []logdata.Row) ([]block, error) {
	type group struct {
		format  string
		targets []int
		rows    []logdata.Row
	}
	var groups []group
	if q.shard {
		for i, d := range q.targets {
			groups = append(groups, group{format: d.cfg.Format, targets: []int{i}})
		}
		for _, row := range rows {
			i := q.shardFor(t, row)
			groups[i].rows = append(groups[i].rows, row)
		}
	} else {
		// Replicas using one format share a compressed payload. Their
		// durable packets and acknowledgements remain independent.
		index := map[string]int{}
		for i, d := range q.targets {
			format := d.cfg.Format
			j, ok := index[format]
			if !ok {
				j = len(groups)
				index[format] = j
				groups = append(groups, group{format: format, rows: rows})
			}
			groups[j].targets = append(groups[j].targets, i)
		}
	}
	var out []block
	for _, group := range groups {
		var buf []byte
		count := 0
		flush := func() {
			if count == 0 {
				return
			}
			b := q.encoder.EncodeAll(buf, nil)
			for _, j := range group.targets {
				out = append(out, block{index: j, rows: count, data: b, rawSize: len(buf)})
			}
			buf = buf[:0]
			count = 0
		}
		for _, row := range group.rows {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			line, err := encodeRecord(t, row, group.format, q.mirrorDir != "")
			if err != nil {
				return nil, err
			}
			if reason := q.lineLimit(group.format, len(line)); reason != nil {
				return nil, reason
			}
			if len(buf)+len(line) > q.blockSize {
				flush()
			}
			buf = append(buf, line...)
			count++
		}
		flush()
	}
	return out, nil
}

// Write implements ingest.Sink. Required destinations admit a batch together.
// Optional replicas can retire old packets only after durable publication.
func (q *Queue) Write(ctx context.Context, tenant logdata.Tenant, rows []logdata.Row) error {
	if len(rows) == 0 {
		return nil
	}
	q.writers.Lock()
	defer q.writers.Unlock()
	if q.closed {
		return ErrClosed
	}
	if q.overflowErr != nil {
		return q.overflowErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	blocks, err := q.encode(ctx, tenant, rows)
	if err != nil {
		if err == ingest.ErrStreamConflict {
			q.rejectConflictLocked(len(rows))
		}
		return err
	}
	blocks, plans := q.planBlocks(blocks)
	q.mu.Lock()
	for i, t := range q.targets {
		p := &plans[i]
		if t.cfg.optional() {
			p.selectVictims(t)
			continue
		}
		if p.count == 0 {
			continue
		}
		if t.cfg.exceeds(t.pendingBytes+p.bytes) || p.count > maxPackets-len(t.pending) {
			t.blocked = true
			q.refused += uint64(len(rows))
			q.releaseLocked()
			q.notify()
			q.mu.Unlock()
			return ErrFull
		}
	}
	q.mu.Unlock()
	for i := range plans {
		if err := plans[i].verify(); err != nil {
			q.mu.Lock()
			q.diskError = true
			q.mu.Unlock()
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	packets, err := q.publish(tenant, blocks, plans)
	q.mu.Lock()
	q.diskError = err != nil
	if err == nil {
		for i := range plans {
			plans[i].retire(q.targets[i])
		}
	} else if len(packets) > 0 {
		// A failed parent sync leaves the publication uncertain. No
		// additional generation until recovery reconciles the spool.
		for _, t := range q.targets {
			if t.cfg.optional() {
				q.overflowErr = err
				break
			}
		}
	}
	if h := q.hold; h != nil {
		if err != nil {
			q.releaseLocked()
		} else {
			h.buffered += uint64(len(rows))
		}
	}
	readyAt := time.Now().Add(q.flushInterval)
	for i, p := range packets {
		t := q.targets[blocks[i].index]
		p.readyAt = readyAt
		t.pending = append(t.pending, p)
		t.pendingBytes += p.size
		t.blocked = false
	}
	if q.hold != nil && !q.ready() {
		q.releaseLocked()
	}
	q.notify()
	q.mu.Unlock()
	if err == nil {
		// Each eviction has a replacement whose finish also takes writers.
		// It stays pending until cleanup succeeds or overflowErr is visible.
		if err = cleanupOverflow(plans, q.removeOverflow); err != nil {
			q.mu.Lock()
			q.overflowErr = err
			q.diskError = true
			q.notify()
			q.mu.Unlock()
		}
	}
	return err
}

func sleepFor(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// Required workers reserve slots in order. A revocable claim must wait
// without reserving bandwidth and compete again on wakeup. Charge it and
// mark it attempted atomically with respect to eviction and other senders.
func (q *Queue) startSend(ctx context.Context, t *target, claim *optionalClaim, size int) bool {
	rate := t.cfg.RateLimit
	if rate == 0 && claim == nil {
		return ctx.Err() == nil
	}
	throttled := false
	for {
		q.mu.Lock()
		if ctx.Err() != nil {
			q.mu.Unlock()
			return false
		}
		if rate > 0 {
			now := time.Now()
			start := t.nextSend
			if start.Before(now) {
				start = now
			}
			// Optional workers may lose the same slot several times.
			if !throttled && start.After(now) {
				t.delivery.rateLimited++
				throttled = true
			}
			if claim != nil && start.After(now) {
				q.mu.Unlock()
				if !sleepFor(ctx, time.Until(start)) {
					return false
				}
				continue
			}
			t.nextSend = start.Add(time.Duration(size) * time.Second / time.Duration(rate))
			if claim == nil {
				q.mu.Unlock()
				return sleepFor(ctx, time.Until(start))
			}
		}
		claim.attempted = true
		q.mu.Unlock()
		return true
	}
}

func (q *Queue) worker(ctx context.Context, t *target, index int) {
	var marker string
	if q.mirrorDir != "" {
		marker = fmt.Sprintf("%s/%s-%d", q.mirrorDir, t.key, index)
	}
	backoff := t.cfg.RetryMin
	var batch []packet
	var firstRequest time.Time
	fault := false
	setFault := func(value bool) {
		if value != fault {
			if value {
				t.readErrors++
				q.releaseLocked()
			} else {
				t.readErrors--
			}
			fault = value
		}
	}
	for ctx.Err() == nil {
		if len(batch) == 0 {
			if fault {
				q.mu.Lock()
				setFault(false)
				q.mu.Unlock()
			}
			batch = q.claim(ctx, t)
			firstRequest = time.Time{}
			if len(batch) == 0 {
				return
			}
		}
		delivery := ctx
		claim := batch[0].claim
		if claim != nil {
			delivery = claim.ctx
			if delivery.Err() != nil {
				batch = nil
				continue
			}
		}
		tenant, rows, data, err := q.loadBatch(batch)
		var reply response
		if err == nil {
			if !q.startSend(delivery, t, claim, len(data)) {
				batch = nil
				continue
			}
			// The retry begins only after backoff and rate limiting.
			// An evicted claim may never get here.
			if !firstRequest.IsZero() {
				q.mu.Lock()
				t.delivery.retries++
				q.mu.Unlock()
			}
			if marker == "" {
				reply = t.send(delivery, tenant, data)
			} else {
				reply, err = q.sendTracked(ctx, t, tenant, data, marker)
			}
		}
		if ctx.Err() != nil {
			return
		}
		q.mu.Lock()
		if delivery.Err() != nil {
			setFault(false)
			q.mu.Unlock()
			batch = nil
			continue
		}
		success := reply.status >= 200 && reply.status < 300
		drop := t.cfg.DropInvalid && (reply.status == 400 || reply.status == 404)
		retry := !success && !drop
		t.status = reply.status
		if firstRequest.IsZero() {
			firstRequest = reply.started
		}
		t.delivery.record(reply, firstRequest, success, drop)
		setFault(err != nil)
		if retry {
			t.retries++
		}
		q.mu.Unlock()
		if retry {
			pause := min(backoff+rand.N(backoff/4+1), t.cfg.RetryMax)
			if !sleepFor(ctx, max(reply.retryAfter, pause)) {
				return
			}
			backoff = min(2*backoff, t.cfg.RetryMax)
			continue
		}
		// Retry failed disk removal without another network send.
		for !q.finish(t, batch, rows, len(data), reply, drop, setFault) {
			if !sleepFor(ctx, backoff) {
				return
			}
			backoff = min(2*backoff, t.cfg.RetryMax)
		}
		backoff = t.cfg.RetryMin
		batch = nil
	}
}

func (q *Queue) finish(t *target, batch []packet, rows uint64, size int, reply response, drop bool, setFault func(bool)) bool {
	claim := batch[0].claim
	if claim != nil {
		q.writers.Lock()
		defer q.writers.Unlock()
		if claim.ctx.Err() != nil {
			// A concurrent eviction won. Ignore every stale completion.
			q.mu.Lock()
			setFault(false)
			q.mu.Unlock()
			return true
		}
	}
	for _, p := range batch {
		if removePacket(p) != nil {
			q.mu.Lock()
			setFault(true)
			q.mu.Unlock()
			return false
		}
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if claim != nil {
		claim.cancel()
	}
	// Keep optional claims ordered so the oldest packet is always
	// first, including when parallel workers complete out of order.
	for _, p := range batch {
		for i := range t.claimed {
			if t.pending[i].name == p.name {
				if claim != nil {
					copy(t.pending[1:i+1], t.pending[:i])
				} else {
					t.pending[i] = t.pending[0]
				}
				break
			}
		}
		t.pending[0] = packet{}
		t.pending = t.pending[1:]
		t.claimed--
		t.pendingBytes -= p.size
		if drop {
			t.droppedBytes += uint64(p.size)
		}
	}
	if h := q.hold; h != nil {
		h.through[t] -= len(batch)
	}
	t.blocked = false
	setFault(false)
	if drop {
		t.droppedPackets += uint64(len(batch))
		t.droppedRows += rows
	} else {
		t.delivery.blocksSent++
		t.sentRows += rows - min(rows, reply.skipped)
		t.droppedRows += min(rows, reply.skipped)
		t.sentBytes += uint64(size)
	}
	q.notify()
	return true
}

func (q *Queue) ready() bool {
	if q.closed || q.diskError || q.held.rows > 0 || q.labelConflict {
		return false
	}
	for _, t := range q.targets {
		if t.blocked || t.readErrors > 0 || !t.cfg.optional() && (len(t.pending) >= maxPackets || t.cfg.exceeds(t.pendingBytes+1)) {
			return false
		}
	}
	return true
}

func (q *Queue) Ready() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.ready()
}

func (q *Queue) WaitEmpty(ctx context.Context) error {
	for {
		q.mu.Lock()
		changed := q.changed
		err := q.overflowErr
		if q.labelConflict && !q.conflictStored {
			err = errors.Join(err, errors.New("mirror label conflict marker not confirmed on disk"))
		}
		if q.held.rows > 0 {
			err = errors.Join(err, ErrQuarantinePending)
		}
		n := 0
		for _, t := range q.targets {
			n += len(t.pending)
		}
		q.mu.Unlock()
		if n == 0 {
			return err
		}
		select {
		case <-ctx.Done():
			if err != nil {
				return errors.Join(err, ctx.Err())
			}
			return ctx.Err()
		case <-changed:
		}
	}
}

// Shutdown stops admission, drains until the deadline and preserves any
// unacknowledged files for the next Open. It always joins the sender workers.
// A drain timeout alone returns context.DeadlineExceeded directly. A joined
// error also contains a storage or cleanup failure that must be reported.
func (q *Queue) Shutdown(ctx context.Context) error {
	q.closeOnce.Do(func() {
		q.writers.Lock()
		q.mu.Lock()
		q.closed = true
		q.releaseLocked()
		q.notify()
		q.mu.Unlock()
		q.writers.Unlock()
		err := q.WaitEmpty(ctx)
		q.cancel()
		q.workers.Wait()
		for _, t := range q.targets {
			t.close()
		}
		if q.decoder != nil {
			q.decoder.Close()
		}
		if cleanup := errors.Join(q.encoder.Close(), q.lock.Close()); cleanup != nil {
			err = errors.Join(err, cleanup)
		}
		q.closeErr = err
	})
	return q.closeErr
}
