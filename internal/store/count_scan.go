package store

import (
	"context"
	"sync"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// CountBlocks is for scalar reductions only. Predicate callbacks must be
// safe to call concurrently. A single pinned snapshot covers all workers,
// including the caller's scan of pending batches.
func (db *DB) CountBlocks(ctx context.Context, t logdata.Tenant, o ScanOptions, tests []ColumnTest) (int64, error) {
	v, err := db.columnSnapshot(ctx)
	if err != nil {
		return 0, err
	}
	defer v.release()
	if cap(db.reads.countReaders) == 0 || len(v.parts) < 8 || o.Parallelism != 0 || o.Details || !exactCount(tests) {
		return db.countChunk(ctx, v, t, o, tests)
	}
	// Sample one part as part of the real count. Disk misses and the
	// first lookup on a cached dictionary benefit from extra readers.
	// Repeated counts with ready bitmaps need no worker coordination.
	last := len(v.parts) - 1
	pilot := snapshot{parts: v.parts[last:]}
	var stats ScanStats
	sample := o
	sample.Stats = &stats
	n, err := db.countChunk(ctx, pilot, t, sample, tests)
	if o.Stats != nil {
		o.Stats.Add(stats)
	}
	if err != nil {
		return 0, err
	}
	rest := v
	rest.parts = v.parts[:last]
	workers := 1
	if (stats.BytesRead != 0 || stats.buildingMasks) && smallCountColumns(rest.parts, t, o, tests) {
		workers += db.reads.claimCountReaders(len(rest.parts) - 1)
	}
	if workers == 1 {
		m, err := db.countChunk(ctx, rest, t, o, tests)
		if err != nil {
			return 0, err
		}
		return n + m, nil
	}
	type result struct {
		snapshot snapshot
		count    int64
		stats    ScanStats
		err      error
	}
	chunks := make([]result, workers)
	for i, p := range rest.parts {
		dst := &chunks[i%workers].snapshot
		dst.parts = append(dst.parts, p)
	}
	// Pending batches belong to the calling goroutine only. Other
	// workers see just their disjoint subsets of immutable parts.
	chunks[workers-1].snapshot.hot = v.hot
	var wg sync.WaitGroup
	for i := range chunks {
		c := &chunks[i]
		run := func() {
			scan := o
			if o.Stats != nil {
				scan.Stats = &c.stats
			}
			c.count, c.err = db.countChunk(ctx, c.snapshot, t, scan, tests)
		}
		if i == len(chunks)-1 {
			run()
		} else {
			wg.Go(func() {
				defer func() { <-db.reads.countReaders }()
				run()
			})
		}
	}
	wg.Wait()
	for i := range chunks {
		c := &chunks[i]
		if o.Stats != nil {
			o.Stats.Add(c.stats)
		}
		if c.err != nil && err == nil {
			err = c.err
		}
		n += c.count
	}
	if err != nil {
		return 0, err
	}
	return n, nil
}

func exactCount(tests []ColumnTest) bool {
	if len(tests) == 0 || len(tests) > 4 {
		return false
	}
	for _, t := range tests {
		if t.StringExact {
			continue
		}
		if t.Field != "_stream" || len(t.Labels) == 0 || len(t.Labels) > 4 {
			return false
		}
		for _, label := range t.Labels {
			if !label.StringExact {
				return false
			}
		}
	}
	return true
}

func (db *DB) countChunk(ctx context.Context, v snapshot, t logdata.Tenant, o ScanOptions, tests []ColumnTest) (int64, error) {
	var n int64
	err := db.scanBlocks(ctx, v, t, o, func(b *ColumnBlock) error {
		s, err := b.SelectTime(o.Start, o.End)
		if err != nil {
			return err
		}
		m, err := b.CountMatches(s, tests)
		n += int64(m)
		return err
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

func (r *partReads) claimCountReaders(limit int) int {
	for i := range limit {
		select {
		case r.countReaders <- struct{}{}:
		default:
			return i
		}
	}
	return limit
}

// Limit extra readers to inexpensive physical projections. A cold
// count over large messages or reconstructed streams can otherwise
// decompress several very wide blocks at once.
func smallCountColumns(parts []*part, t logdata.Tenant, o ScanOptions, tests []ColumnTest) bool {
	for _, p := range parts {
		for i := range p.blocks {
			b := &p.blocks[i]
			if b.Tenant != t || o.Start != 0 && b.Last < o.Start || o.End != 0 && b.First >= o.End {
				continue
			}
			for _, test := range tests {
				if test.Field == "_stream" && len(test.Labels) > 0 && len(b.labels) > 0 {
					for _, label := range test.Labels {
						if !b.narrowCountField(label.Field) {
							return false
						}
					}
					continue
				}
				if !b.narrowCountField(test.Field) {
					return false
				}
			}
		}
	}
	return true
}

func (b *block) narrowCountField(name string) bool {
	if name == "_stream_id" {
		return false
	}
	i, ok := b.columnIndex(name)
	if !ok {
		return true
	}
	c := &b.Columns[i]
	return c.codec == indexPlain && c.Raw <= 128<<10
}
