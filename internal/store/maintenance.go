package store

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

type Status struct {
	StagedBytes                                                   int64
	Buffered                                                      bool
	PartBytes, WALBytes, RawBytes, PendingBytes, UnknownBytesRows int64
	FirstTime, LastTime                                           int64
	Blocks                                                        int
	Merges, MergedRows, MergedBytes, MergeNanos                   uint64
	ActiveMerges, ActiveForceMerges                               int64
	WALSyncs, WALTransactions                                     uint64
	Stored, Expired, Future, FailedFlushes                        uint64
	Rows, Bytes                                                   int64
	Pending, Parts, Subscribers                                   int
	Partitions                                                    []string
	FreeBytes, DiskBytes                                          int64
	LastError                                                     string
	ReadOnly                                                      bool
}

func (db *DB) Status() Status {
	st := Status{Buffered: db.Buffered(), Stored: db.stored.Load(), Expired: db.expired.Load(), Future: db.future.Load(), FailedFlushes: db.failedFlushes.Load()}
	st.WALSyncs, st.WALTransactions = db.syncs.Load(), db.transactions.Load()
	st.Merges, st.MergedRows, st.MergedBytes, st.MergeNanos = db.merges.Load(), db.mergedRows.Load(), db.mergedBytes.Load(), db.mergeNanos.Load()
	st.ActiveMerges, st.ActiveForceMerges = db.activeMerges.Load(), db.activeForceMerges.Load()
	if ptr := db.lastError.Load(); ptr != nil {
		st.LastError = *ptr
	}
	st.FreeBytes, st.DiskBytes, _ = db.space()
	st.ReadOnly = st.FreeBytes < db.opts.MinFreeBytes
	db.mu.RLock()
	defer db.mu.RUnlock()
	st.StagedBytes = db.stagedBytes
	st.Subscribers = len(db.watchers)
	st.Partitions = slices.Sorted(maps.Keys(db.days))
	if st.Partitions == nil {
		st.Partitions = []string{}
	}
	for _, p := range db.days {
		st.Parts += len(p.parts)
		for _, a := range p.parts {
			st.Bytes += a.size
			st.PartBytes += a.size
			st.Blocks += len(a.blocks)
			for _, b := range a.blocks {
				if b.SourceBytes <= 0 {
					st.UnknownBytesRows += int64(b.Rows)
				} else {
					st.RawBytes += b.SourceBytes
				}
				st.extend(b.First, b.Last)
				st.Rows += int64(b.Rows)
			}
		}
		for _, a := range p.staged {
			for _, b := range a.blocks {
				st.PendingBytes += b.SourceBytes
				st.extend(b.First, b.Last)
				st.Pending += b.Rows
				st.Rows += int64(b.Rows)
			}
		}
		for _, b := range p.hot {
			st.PendingBytes += int64(b.size)
			st.extend(b.first, b.last)
			st.Pending += b.count()
			st.Rows += int64(b.count())
		}
		if info, err := p.wal.Stat(); err == nil {
			st.WALBytes += info.Size()
			st.Bytes += info.Size()
		}
	}
	return st
}

func (s *Status) extend(first, last int64) {
	if s.Rows == 0 || first < s.FirstTime {
		s.FirstTime = first
	}
	if s.Rows == 0 || last > s.LastTime {
		s.LastTime = last
	}
}

// SnapshotCount does not wait for a writer building an immutable part.
// Only atomically published snapshot directories match the final name.
func (db *DB) SnapshotCount() (int, error) {
	paths, err := db.snapshots()
	return len(paths), err
}

func validPrefix(s string) bool {
	switch len(s) {
	case 0:
		return true
	case 4:
		_, err := time.Parse("2006", s)
		return err == nil
	case 6:
		_, err := time.Parse("200601", s)
		return err == nil
	case 8:
		_, err := time.Parse("20060102", s)
		return err == nil
	default:
		return false
	}
}

func (db *DB) removeDay(p *partition, detach bool) error {
	if db.sealing != nil && db.sealing.day == p {
		if err := db.finishSeal(); err != nil {
			return err
		}
	}
	if detach {
		if err := db.flushDay(p); err != nil {
			return err
		}
	}
	db.mu.Lock()
	db.clearStaged(p)
	delete(db.days, p.day)
	if detach {
		db.detached[p.day] = true
	}
	db.mu.Unlock()
	p.readers.Wait()
	if err := p.wal.Close(); err != nil {
		return err
	}
	if detach {
		return nil
	}
	// Rename before deletion, so an interrupted cleanup never leaves a live
	// manifest pointing at a partially removed day.
	parent := filepath.Dir(p.dir)
	dest, err := os.MkdirTemp(parent, ".expired-")
	if err != nil {
		return err
	}
	if err = os.Rename(p.dir, filepath.Join(dest, p.day)); err != nil {
		return err
	}
	if err = syncDir(parent); err != nil {
		return err
	}
	return os.RemoveAll(dest)
}

func (db *DB) Detach(name string) error {
	db.maintenance.Lock()
	defer db.maintenance.Unlock()
	db.writer.Lock()
	defer db.writer.Unlock()
	if db.closed {
		return ErrClosed
	}
	p := db.days[name]
	if p == nil {
		return errors.New("partition is not active")
	}
	return db.removeDay(p, true)
}
func (db *DB) Attach(name string) error {
	db.writer.Lock()
	defer db.writer.Unlock()
	if db.closed {
		return ErrClosed
	}
	if db.days[name] != nil {
		return errors.New("partition already active")
	}
	p, err := db.loadPartition(name, false)
	if err != nil {
		return err
	}
	db.mu.Lock()
	db.days[name] = p
	delete(db.detached, name)
	db.mu.Unlock()
	return nil
}

// Cleanup enforces time-based retention and one optional soft disk cap.
// Preserve the newest two data days under capacity pressure.
func (db *DB) Cleanup() error {
	db.maintenance.Lock()
	defer db.maintenance.Unlock()
	db.writer.Lock()
	defer db.writer.Unlock()
	if db.closed {
		return ErrClosed
	}
	cutoff := db.retentionCutoff()
	days := slices.Sorted(maps.Keys(db.days))
	for len(days) > 0 && days[0] < cutoff {
		if err := db.removeDay(db.days[days[0]], false); err != nil {
			return err
		}
		days = days[1:]
	}
	drop, _, err := db.diskExpiry(days)
	if err != nil {
		return err
	}
	for _, day := range days[:drop] {
		if err := db.removeDay(db.days[day], false); err != nil {
			return err
		}
	}
	_, err = db.expireSnapshots(db.opts.SnapshotsMaxAge)
	return err
}

func (db *DB) retentionCutoff() string {
	return db.opts.Now().Add(-db.opts.Retention).UTC().Format("20060102")
}

// diskExpiry is shared by cleanup and the non-destructive restore check.
// It returns how many oldest UTC days to drop from a sorted list, retaining
// the newest two. A negative limit means that capacity is unknown. Only
// active parts and WALs count, free space is a separate admission check.
func (db *DB) diskExpiry(days []string) (drop int, limit int64, err error) {
	if len(days) <= 2 || db.opts.MaxBytes == 0 && db.opts.MaxPercent == 0 {
		return 0, 0, nil
	}
	limit = db.opts.MaxBytes
	if percent := db.opts.MaxPercent; percent > 0 {
		_, total, err := db.space()
		if err != nil {
			return 0, 0, err
		}
		if total <= 0 {
			return 0, -1, nil
		}
		limit = total
		if percent < 100 {
			limit = int64(float64(total) * percent / 100)
		}
	}
	var used int64
	for i := len(days) - 1; i >= 0; i-- {
		p := db.days[days[i]]
		used += p.walSize
		for _, a := range p.parts {
			used += a.size
		}
		if used > limit && i < len(days)-2 {
			return i + 1, limit, nil
		}
	}
	return 0, limit, nil
}

// Merge rewrites matching days through the same path as deletion. A small
// bounded buffer per output block avoids materializing a whole day.
func (db *DB) Merge(ctx context.Context, prefix string) error {
	if !validPrefix(prefix) {
		return errors.New("invalid partition prefix")
	}
	db.activeForceMerges.Add(1)
	defer db.activeForceMerges.Add(-1)
	db.maintenance.Lock()
	defer db.maintenance.Unlock()
	for _, name := range db.Status().Partitions {
		if !strings.HasPrefix(name, prefix) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		db.writer.Lock()
		if db.closed {
			db.writer.Unlock()
			return ErrClosed
		}
		p := db.days[name]
		var err error
		if p != nil {
			err = db.flushDay(p)
			if err == nil && len(p.parts) > 1 {
				_, err = db.rewrite(ctx, p, p.parts, nil, nil, false)
			}
		}
		db.writer.Unlock()
		if err != nil {
			return err
		}
	}
	return nil
}
func (db *DB) compactSmall(p *partition) error {
	db.writer.Lock()
	candidates := slices.Clone(p.parts)
	db.writer.Unlock()
	slices.SortStableFunc(candidates, func(a, b *part) int { return cmp.Compare(a.size, b.size) })
	if len(candidates) < 8 || candidates[7].size > 32<<20 {
		return nil
	}
	_, err := db.rewrite(context.Background(), p, candidates[:8], nil, nil, true)
	return err
}

func (db *DB) Delete(ctx context.Context, t logdata.Tenant, match func(logdata.Row) bool) (int64, error) {
	if match == nil {
		return 0, errors.New("deletion requires a filter")
	}
	db.maintenance.Lock()
	defer db.maintenance.Unlock()
	return db.deleteLocked(ctx, t, match, nil)
}

// maintenance serializes deletion against detach, close and other rewrites.
func (db *DB) deleteLocked(ctx context.Context, t logdata.Tenant, match func(logdata.Row) bool, window *DeleteTask) (int64, error) {
	var total int64
	db.mu.RLock()
	days := slices.Sorted(maps.Keys(db.days))
	db.mu.RUnlock()
	var first, last string
	if window != nil {
		first = time.Unix(0, window.Start).UTC().Format("20060102")
		last = time.Unix(0, window.End-1).UTC().Format("20060102")
	}
	for _, name := range days {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		if window != nil && (name < first || name > last) {
			continue
		}
		db.writer.Lock()
		if db.closed {
			db.writer.Unlock()
			return total, ErrClosed
		}
		p := db.days[name]
		var err error
		if p != nil {
			if err = db.flushDay(p); err == nil {
				var selected []*part
				for _, a := range p.parts {
					if slices.ContainsFunc(a.blocks, func(b block) bool {
						return b.Tenant == t && (window == nil || b.First < window.End && b.Last >= window.Start)
					}) {
						selected = append(selected, a)
					}
				}
				if len(selected) > 0 {
					var n int64
					n, err = db.rewrite(ctx, p, selected, &t, match, false)
					total += n
				}
			}
		}
		db.writer.Unlock()
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

// Publish replacements with one atomic manifest change. Old parts survive
// until the final reader that captured their version releases its pin.
// Called under maintenance. Manual rewrites also hold writer throughout.
// Automatic ones take writer only when publishing the replacement.
func (db *DB) rewrite(ctx context.Context, p *partition, selected []*part, tenant *logdata.Tenant, match func(logdata.Row) bool, automatic bool) (int64, error) {
	start := time.Now()
	db.activeMerges.Add(1)
	defer db.activeMerges.Add(-1)
	w, err := createPart(p.dir)
	if err != nil {
		return 0, err
	}
	defer w.abort()
	selectedSet := map[*part]bool{}
	for _, a := range selected {
		selectedSet[a] = true
	}
	var count int64
	if automatic && tenant == nil && denseParts(selected) {
		err = w.copyParts(ctx, db.reads, selected)
	} else {
		count, err = db.rewriteRows(ctx, w, selected, tenant, match)
	}
	if err != nil {
		return 0, err
	}
	if err = ctx.Err(); err != nil {
		return 0, err
	}
	if tenant != nil && count == 0 {
		return 0, nil
	}
	replacement, err := w.finish()
	if err != nil {
		return 0, err
	}
	if automatic {
		db.writer.Lock()
		defer db.writer.Unlock()
		if p.poisoned != nil {
			if replacement != nil {
				replacement.retire()
			}
			return 0, p.poisoned
		}
	}
	// A concurrent checkpoint may have appended parts. Keep those parts
	// and its sealed watermark. Any later transactions still need the WAL.
	var live []*part
	for _, a := range p.parts {
		if !selectedSet[a] {
			live = append(live, a)
		}
	}
	if replacement != nil {
		live = append(live, replacement)
	}
	// Finishing a large replacement or waiting for writer can take time.
	// Prefer keeping the current partition if the caller stopped meanwhile.
	if err = ctx.Err(); err != nil {
		if replacement != nil {
			replacement.retire()
		}
		return 0, err
	}
	if err = p.setManifest(live, p.sealed); err != nil {
		p.poisoned = fmt.Errorf("manifest update failed: %w", err)
		return 0, p.poisoned
	}
	db.mu.Lock()
	p.parts = live
	db.mu.Unlock()
	for _, a := range selected {
		db.mergedBytes.Add(uint64(a.size))
		for _, b := range a.blocks {
			db.mergedRows.Add(uint64(b.Rows))
		}
		a.retire()
	}
	db.merges.Add(1)
	db.mergeNanos.Add(uint64(time.Since(start)))
	return count, nil
}

func (db *DB) rewriteRows(ctx context.Context, w *partWriter, selected []*part, tenant *logdata.Tenant, match func(logdata.Row) bool) (int64, error) {
	tenants := map[logdata.Tenant]bool{}
	for _, a := range selected {
		for _, b := range a.blocks {
			tenants[b.Tenant] = true
		}
	}
	var count int64
	for _, t := range slices.SortedFunc(maps.Keys(tenants), compareTenants) {
		var buffer []logdata.Row
		size := 0
		flush := func() error {
			if len(buffer) == 0 {
				return nil
			}
			err := w.append(t, buffer)
			buffer = nil
			size = 0
			return err
		}
		for _, a := range selected {
			err := a.scan(ctx, db.reads, true, t, ScanOptions{}, func(rows []logdata.Row) error {
				for _, r := range rows {
					if tenant != nil && t == *tenant && match(r) {
						count++
						continue
					}
					buffer = append(buffer, r)
					size += r.Size()
					if len(buffer) >= maxBlockRows || size >= maxBlockSize {
						if err := flush(); err != nil {
							return err
						}
					}
				}
				return nil
			})
			if err != nil {
				return 0, err
			}
		}
		if err := flush(); err != nil {
			return 0, err
		}
	}
	return count, nil
}
