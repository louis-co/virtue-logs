package store

import (
	"errors"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// A seal owns an immutable prefix of the current day's hot batches. Only
// the compression and creation of an unreferenced part run outside writer.
// Until publication, readers see the original batches, and active.wal
// remains the complete recovery source. One worker per database bounds
// memory and file handles under continuous or multi-day writes.
type seal struct {
	limit  int64 // zero forces a durable checkpoint
	prior  []*part
	day    *partition
	prefix []batch
	bytes  int
	seq    uint64
	offset int64
	ready  chan struct{}
	result *part
	err    error
}

func pendingSeal(p *partition) *seal {
	return &seal{day: p, prior: p.staged, prefix: p.hot[:len(p.hot):len(p.hot)], bytes: p.hotSize, seq: p.seq, offset: p.walSize, ready: make(chan struct{})}
}

func (s *seal) build() {
	s.result, s.err = s.encode()
	close(s.ready)
}

func (w *partWriter) writeBatches(batches []batch) error {
	if len(batches) == 0 {
		return nil
	}
	tenants := make(map[logdata.Tenant][]batch)
	for _, b := range batches {
		tenants[b.tenant] = append(tenants[b.tenant], b)
	}
	for _, t := range slices.SortedFunc(maps.Keys(tenants), compareTenants) {
		if err := w.appendBatches(t, tenants[t]); err != nil {
			return err
		}
	}
	return nil
}

// All DB methods below require writer. The worker signals readiness before
// acquiring writer so a concurrent Close, Delete or Snapshot can finish it.
func (db *DB) maybeSeal(p *partition) error {
	if db.opts.DisableBackground {
		return db.flushDay(p)
	}
	if busy := db.sealing; busy != nil {
		if busy.day == p && p.hotSize-busy.bytes < db.opts.HotBytes {
			return nil
		}
		// Apply backpressure after another full segment, never drop a row.
		if err := db.finishSeal(); err != nil {
			return err
		}
	}
	if p.hotSize < db.opts.HotBytes {
		return nil
	}
	job := pendingSeal(p)
	job.limit = db.stagingBudget(p)
	db.sealing = job
	db.wg.Go(func() {
		job.build()
		db.writer.Lock()
		defer db.writer.Unlock()
		if db.sealing == job {
			if err := db.finishSeal(); err != nil {
				db.recordFailure(err)
			}
		}
	})
	return nil
}

func (db *DB) finishSeal() error {
	job := db.sealing
	<-job.ready
	db.sealing = nil
	return db.install(job)
}

func (db *DB) flushDay(p *partition) error {
	if db.sealing != nil && db.sealing.day == p {
		if err := db.finishSeal(); err != nil {
			return err
		}
	}
	if p.poisoned != nil {
		return p.poisoned
	}
	if len(p.hot) == 0 && len(p.staged) == 0 {
		return nil
	}
	s := pendingSeal(p)
	s.build()
	return db.install(s)
}

func (db *DB) install(s *seal) error {
	p := s.day
	if s.err != nil {
		p.retrySeal = true
		return s.err
	}
	if p.poisoned != nil {
		return p.poisoned
	}
	if s.result == nil || len(s.prior) != len(p.staged) || len(s.prefix) == 0 && len(s.prior) == 0 || len(p.hot) < len(s.prefix) || p.sealed >= s.seq || s.seq > p.seq || s.offset > p.walSize {
		return errors.New("invalid checkpoint sequence")
	}
	var parts []*part
	resident := s.result.resident != nil
	if !resident {
		parts = append(slices.Clone(p.parts), s.result)
		if err := p.setManifest(parts, s.seq); err != nil {
			p.poisoned = err
			return err
		}
	}
	db.mu.Lock()
	p.retrySeal = false
	if resident {
		p.staged = append(p.staged, s.result)
		db.stagedBytes += s.result.charge
	} else {
		db.clearStaged(p)
		p.parts = parts
		p.sealed = s.seq
	}
	// The shared slice header in the seal never includes newer batches.
	// Published readers and subscribers have independent batch headers.
	clear(p.hot[:len(s.prefix)])
	p.hot = p.hot[len(s.prefix):]
	if len(p.hot) == 0 {
		p.hot = nil
	}
	p.hotSize -= s.bytes
	db.mu.Unlock()
	if resident || p.walSize == 0 {
		return nil
	}
	if err := db.discardPrefix(p, s.offset); err != nil {
		p.poisoned = err
		return err
	}
	return nil
}

// After the manifest is durable, replay safely skips all sequences <= sealed.
// If newer writes arrived during compaction, keep the short sealed prefix
// until idle. Limit leftover bytes under sustained load by atomically replacing
// the WAL with a synced copy of its outstanding suffix.
func (db *DB) discardPrefix(p *partition, offset int64) error {
	remaining := p.walSize - offset
	if remaining == 0 {
		if err := p.wal.Truncate(0); err != nil {
			return err
		}
		if _, err := p.wal.Seek(0, io.SeekStart); err != nil {
			return err
		}
		p.walSize = 0
		return nil
	}
	if offset < min(int64(db.opts.HotBytes), 16<<20)*2 {
		return nil
	}
	next, err := os.CreateTemp(p.dir, ".writing-wal-*")
	if err != nil {
		return err
	}
	keep := false
	defer func() {
		if !keep {
			_ = next.Close()
			_ = os.Remove(next.Name())
		}
	}()
	if _, err = io.CopyN(next, io.NewSectionReader(p.wal, offset, remaining), remaining); err != nil {
		return err
	}
	if err = next.Sync(); err != nil {
		return err
	}
	if err = os.Rename(next.Name(), filepath.Join(p.dir, "active.wal")); err != nil {
		return err
	}
	keep = true
	previous := p.wal
	db.mu.Lock()
	p.wal = next
	p.walSize = remaining
	db.mu.Unlock()
	return errors.Join(syncDir(p.dir), previous.Close())
}
