// Package store implements a disk-backed, partitioned log store. Writes
// default to a synced WAL. Buffered writes explicitly trade crash durability
// for throughput. Reads see pending batches immediately in both modes.
package store

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"golang.org/x/sys/unix"
)

const dayLength = 24 * time.Hour

type Options struct {
	Durability                        string // "sync" (default) or "buffered"
	Reads                             *ReadOptions
	CacheBytes                        int64
	CacheMisses                       int
	CacheSmallDictionaries            bool // admit low-cardinality columns on the first read
	Retention, Future, MaxBackfillAge time.Duration
	FlushInterval                     time.Duration
	HotBytes                          int
	CompressedBufferBytes             int64
	MaxBytes, MinFreeBytes            int64
	MaxPercent                        float64
	SnapshotsMaxAge                   time.Duration
	SnapshotsMaxAgeSet                bool // explicit zero disables expiry, unset zero defaults to three days
	Now                               func() time.Time
	DisableBackground                 bool
}

type DB struct {
	merges, mergedRows, mergedBytes, mergeNanos atomic.Uint64
	activeMerges, activeForceMerges             atomic.Int64
	queue                                       commitQueue
	syncs, transactions                         atomic.Uint64
	cache                                       *columnCache
	reads                                       *partReads
	root                                        string
	space                                       func() (free, total int64, err error)
	opts                                        Options
	lock                                        *os.File
	// maintenance excludes retirement of a partition or committed part
	// during compaction. Acquire it before writer. Ordinary writes and
	// checkpoint installation only append parts and never need it.
	maintenance sync.Mutex
	// writer serializes WAL and manifest updates. mu only protects published
	// snapshots and subscribers, never network callbacks or disk compression.
	writer                                 sync.Mutex
	sealing                                *seal
	stagedBytes                            int64 // aggregate cost of compressed batches awaiting a checkpoint
	mu                                     sync.RWMutex
	days                                   map[string]*partition
	detached                               map[string]bool
	closed                                 bool
	done                                   chan struct{}
	wg                                     sync.WaitGroup
	watchers                               map[*subscription]struct{}
	stored, expired, future, failedFlushes atomic.Uint64
	lastError                              atomic.Pointer[string]
}

type partition struct {
	readers     sync.WaitGroup
	day, dir    string
	parts       []*part
	staged      []*part // immutable and visible, not yet in the manifest
	hot         []batch
	hotSize     int
	wal         *os.File
	walSize     int64
	seq, sealed uint64
	poisoned    error
	retrySeal   bool
}

type manifest struct {
	Format int
	Sealed uint64
	Parts  []string
}

var dayRE = regexp.MustCompile("^[0-9]{8}$")
var partRE = regexp.MustCompile("^part-[0-9]+[.]ovl$")
var ErrClosed = errors.New("store closed")
var ErrLowSpace = errors.New("below minimum free disk space")
var ErrDetached = errors.New("partition detached")

func Open(root string, opts Options) (*DB, error) {
	if opts.Durability == "" {
		opts.Durability = "sync"
	}
	if opts.Durability != "sync" && opts.Durability != "buffered" {
		return nil, errors.New("storage durability must be sync or buffered")
	}
	reads, err := newPartReads(opts.Reads)
	if err != nil {
		return nil, err
	}
	if opts.Retention == 0 {
		opts.Retention = 7 * dayLength
	}
	if opts.Future == 0 {
		opts.Future = 2 * dayLength
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.FlushInterval == 0 {
		opts.FlushInterval = 5 * time.Second
	}
	if opts.CacheBytes == 0 {
		opts.CacheBytes = 64 << 20
	}
	if opts.CacheMisses == 0 {
		opts.CacheMisses = 2
	}
	if opts.HotBytes == 0 {
		opts.HotBytes = 16 << 20
	}
	if opts.MinFreeBytes == 0 {
		opts.MinFreeBytes = 10_000_000
	}
	if opts.SnapshotsMaxAge == 0 && !opts.SnapshotsMaxAgeSet {
		opts.SnapshotsMaxAge = 3 * dayLength
	}
	if opts.Retention < dayLength || opts.Retention > 36525*dayLength || opts.Future < 0 || opts.MaxBackfillAge < 0 || opts.FlushInterval < time.Millisecond || opts.HotBytes < 1 || opts.CompressedBufferBytes < 0 || opts.MaxBytes < 0 || math.IsNaN(opts.MaxPercent) || opts.MaxPercent < 0 || opts.MaxPercent > 100 || opts.MinFreeBytes < 0 || opts.SnapshotsMaxAge < 0 {
		return nil, errors.New("invalid store limits")
	}
	if opts.MaxBytes > 0 && opts.MaxPercent > 0 {
		return nil, errors.New("choose a byte or percentage disk limit")
	}
	if root == "" {
		return nil, errors.New("missing storage path")
	}
	root, err = filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	dir := filepath.Join(root, "partitions")
	if err = os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(root, ".lock"), os.O_RDWR|os.O_CREATE|unix.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	if err = unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = lock.Close()
		return nil, fmt.Errorf("storage path is in use: %w", err)
	}
	db := &DB{cache: newColumnCache(opts.CacheBytes, opts.CacheMisses), root: root, opts: opts, lock: lock, days: map[string]*partition{}, detached: map[string]bool{}, done: make(chan struct{}), watchers: map[*subscription]struct{}{}}
	db.reads = reads
	db.space = db.filesystemSpace
	ok := false
	defer func() {
		if !ok {
			db.release()
		}
	}()
	if info, err := os.Lstat(dir); err != nil || !info.IsDir() {
		return nil, errors.New("partitions must be a real directory")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if !dayRE.MatchString(entry.Name()) {
			continue
		}
		p, err := db.loadPartition(entry.Name(), false)
		if err != nil {
			return nil, fmt.Errorf("open partition %s: %w", entry.Name(), err)
		}
		db.days[p.day] = p
	}
	// Only the lock owner can distinguish abandoned work from a publication
	// in progress. Wait for every active day to open before reclaiming links.
	db.recoverOrphans(entries)
	if !opts.DisableBackground {
		db.wg.Add(1)
		go db.maintain()
	}
	ok = true
	return db, nil
}

func (db *DB) loadPartition(day string, create bool) (*partition, error) {
	if !dayRE.MatchString(day) {
		return nil, errors.New("invalid partition name")
	}
	if _, err := time.Parse("20060102", day); err != nil {
		return nil, err
	}
	p := &partition{dir: filepath.Join(db.root, "partitions", day), day: day}
	if create {
		if err := os.Mkdir(p.dir, 0700); err != nil && !os.IsExist(err) {
			return nil, err
		}
		if err := syncDir(filepath.Dir(p.dir)); err != nil {
			return nil, err
		}
	}
	fi, err := os.Lstat(p.dir)
	if err != nil {
		return nil, err
	}
	if !fi.IsDir() {
		return nil, errors.New("partition must be a real directory")
	}
	manPath := filepath.Join(p.dir, "manifest.json")
	data, err := os.ReadFile(manPath)
	if os.IsNotExist(err) {
		// An interrupted first open may have left an empty directory. Never
		// initialize a foreign or damaged data directory as an empty store.
		entries, e := os.ReadDir(p.dir)
		if e != nil {
			return nil, e
		}
		for _, d := range entries {
			if !strings.HasPrefix(d.Name(), ".writing-") {
				return nil, errors.New("partition has files but no manifest")
			}
		}
		if err = p.setManifest(nil, 0); err != nil {
			return nil, err
		}
	} else {
		if err != nil {
			return nil, err
		}
		var m manifest
		if err = json.Unmarshal(data, &m); err != nil {
			return nil, err
		}
		if m.Format != 1 {
			return nil, errors.New("unsupported storage version")
		}
		p.seq = m.Sealed
		p.sealed = m.Sealed
		seen := map[string]bool{}
		for _, file := range m.Parts {
			if !partRE.MatchString(file) || seen[file] {
				return nil, errors.New("invalid part name in manifest")
			}
			seen[file] = true
			a, err := db.reads.openPart(filepath.Join(p.dir, file))
			if err != nil {
				return nil, err
			}
			p.parts = append(p.parts, a)
		}
		entries, err := os.ReadDir(p.dir)
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			name := e.Name()
			if (partRE.MatchString(name) && !seen[name]) || strings.HasPrefix(name, ".writing-") || strings.HasPrefix(name, ".building-") {
				if err = os.Remove(filepath.Join(p.dir, name)); err != nil {
					return nil, err
				}
			}
		}
	}
	if err = p.recoverWAL(); err != nil {
		if p.wal != nil {
			_ = p.wal.Close()
		}
		return nil, err
	}
	return p, nil
}

func (p *partition) setManifest(parts []*part, seq uint64) error {
	m := manifest{Format: 1, Sealed: seq, Parts: make([]string, 0, len(parts))}
	for _, a := range parts {
		m.Parts = append(m.Parts, filepath.Base(a.path))
	}
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return atomicWrite(filepath.Join(p.dir, "manifest.json"), data)
}

func (db *DB) maintain() {
	defer db.wg.Done()
	ticker := time.NewTicker(db.opts.FlushInterval)
	defer ticker.Stop()
	nextCleanup := time.Time{}
	for {
		select {
		case <-db.done:
			return
		case <-ticker.C:
			err := db.Flush()
			if err == nil && !db.opts.Now().Before(nextCleanup) {
				nextCleanup = db.opts.Now().Add(time.Minute)
				err = db.Cleanup()
			}
			if err != nil && !errors.Is(err, ErrClosed) {
				db.recordFailure(err)
			}
		}
	}
}

func (db *DB) recordFailure(err error) {
	db.failedFlushes.Add(1)
	s := err.Error()
	db.lastError.Store(&s)
}
func (db *DB) release() error {
	var err error
	for _, p := range db.days {
		if p.wal != nil {
			err = errors.Join(err, p.wal.Close())
		}
	}
	return errors.Join(err, db.lock.Close())
}

func (db *DB) Close() error {
	db.maintenance.Lock()
	db.writer.Lock()
	if db.closed {
		db.writer.Unlock()
		db.maintenance.Unlock()
		return nil
	}
	db.mu.Lock()
	db.closed = true
	close(db.done)
	for sub := range db.watchers {
		close(sub.ch)
		delete(db.watchers, sub)
	}
	db.mu.Unlock()
	var result error
	for _, p := range db.days {
		result = errors.Join(result, db.flushDay(p))
	}
	result = errors.Join(result, db.release())
	db.writer.Unlock()
	// A timer tick already in progress may still need the maintenance gate
	// to observe closed and exit.
	db.maintenance.Unlock()
	db.wg.Wait()
	return result
}

func (db *DB) filesystemSpace() (int64, int64, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(db.root, &st); err != nil {
		return 0, 0, err
	}
	free, total, size := filesystemBlocks(&st)
	return max(free, 0) * size, total * size, nil
}

// IngestBounds returns the inclusive local timestamp window in Unix nanoseconds.
// The clock advances between a preview and a subsequent write.
func (db *DB) IngestBounds() (int64, int64) {
	now := db.opts.Now()
	age := db.opts.Retention
	if db.opts.MaxBackfillAge > 0 {
		age = min(age, db.opts.MaxBackfillAge)
	}
	return now.Add(-age).UnixNano(), now.Add(db.opts.Future).UnixNano()
}

// Buffered indicates that recent writes are visible before persistence.
func (db *DB) Buffered() bool { return db.opts.Durability == "buffered" }

// Write publishes each affected UTC day. A cross-day failure can
// leave earlier days committed, so callers must support at-least-once delivery.
func (db *DB) Write(ctx context.Context, t logdata.Tenant, rows []logdata.Row) error {
	return db.write(ctx, t, rows, false)
}

// WriteStrict rejects the entire supplied batch if retention would silently
// drop any row. The usual at-least-once semantics apply to disk errors or
// failures in subsequent batches of the same request.
func (db *DB) WriteStrict(ctx context.Context, t logdata.Tenant, rows []logdata.Row) error {
	if db.Buffered() {
		return errors.New("strict acknowledgments require synced storage")
	}
	if len(rows) == 0 {
		// Capability probes must also fail on closed or read-only storage.
		db.writer.Lock()
		defer db.writer.Unlock()
		return db.canWrite(ctx)
	}
	return db.write(ctx, t, rows, true)
}

func (db *DB) write(ctx context.Context, t logdata.Tenant, rows []logdata.Row, strict bool) error {
	if len(rows) == 0 {
		return nil
	}
	minTS, maxTS := db.IngestBounds()
	// A single in-window row needs no partition map or sorted key list.
	// Keep our own row slice, just as in the grouping path below.
	if len(rows) == 1 && rows[0].Time >= minTS && rows[0].Time <= maxTS {
		day := time.Unix(0, rows[0].Time).UTC().Format("20060102")
		return db.writeDay(ctx, t, day, []logdata.Row{rows[0]}, false)
	}
	groups := make(map[string][]logdata.Row)
	dropped := 0
	var last int64 = -1
	var day string
	for _, r := range rows {
		if r.Time < minTS {
			db.expired.Add(1)
			dropped++
			if strict {
				return errors.New("event timestamp before local retention window")
			}
			continue
		}
		if r.Time > maxTS {
			db.future.Add(1)
			dropped++
			if strict {
				return errors.New("event timestamp after local ingestion window")
			}
			continue
		}
		key := r.Time / int64(dayLength)
		if r.Time < 0 {
			// Go truncates toward zero, while UTC partitions require floor.
			key = (r.Time+1)/int64(dayLength) - 1
		}
		if key != last || day == "" {
			day = time.Unix(0, r.Time).UTC().Format("20060102")
			last = key
		}
		if len(groups) == 0 {
			groups[day] = make([]logdata.Row, 0, min(len(rows), 4096))
		}
		groups[day] = append(groups[day], r)
	}
	err := db.writeDays(ctx, t, groups)
	if err == nil && dropped != 0 {
		logdata.RecordTimeDrops(ctx, dropped)
	}
	return err
}

func (db *DB) Flush() error {
	db.maintenance.Lock()
	defer db.maintenance.Unlock()
	busy, err := db.checkpointDays()
	if err != nil {
		return err
	}
	for _, p := range busy {
		if err := db.compactSmall(p); err != nil {
			return err
		}
	}
	return nil
}

// End the write barrier once the requested checkpoints are durable.
// Copying already committed data into a larger file may take much longer.
func (db *DB) checkpointDays() ([]*partition, error) {
	db.writer.Lock()
	defer db.writer.Unlock()
	if db.closed {
		return nil, ErrClosed
	}
	var busy []*partition
	for _, p := range db.days {
		if err := db.flushDay(p); err != nil {
			return nil, err
		}
		if len(p.parts) > 12 {
			busy = append(busy, p)
		}
	}
	return busy, nil
}

func compareTenants(a, b logdata.Tenant) int {
	if x := cmp.Compare(a.Account, b.Account); x != 0 {
		return x
	}
	return cmp.Compare(a.Project, b.Project)
}

// ReadOnly checks the same low-water mark as Write without traversing parts.
func (db *DB) ReadOnly() bool {
	free, _, err := db.space()
	return err != nil || free < db.opts.MinFreeBytes
}
