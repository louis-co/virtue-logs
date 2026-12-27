package search

import (
	"errors"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

const noMetadataMatch = `_msg:~"abcxyz$" | block_stats`

func TestMetadataMemoryNoMatches(t *testing.T) {
	f := setup(t)
	pool := ql.NewMemoryPool(1)
	f.srv.SharedMemory = pool
	f.write(t, customer, "pending", fixed.UnixNano())
	for i, bounds := range []url.Values{
		{"end": {fixed.Format(time.RFC3339Nano)}},   // persisted
		{"start": {fixed.Format(time.RFC3339Nano)}}, // pending
	} {
		bounds.Set("query", noMetadataMatch)
		w := f.request(t, "query", bounds)
		if w.Code != 422 || !strings.Contains(w.Body.String(), "shared query memory") ||
			pool.Used() != 0 || pool.Rejected() != int64(i+1) || f.srv.Totals.MemoryRejected.Load() != pool.Rejected() {
			t.Fatalf("bounds %v: HTTP %d %q, used %d, rejected %d", bounds, w.Code, w.Body, pool.Used(), pool.Rejected())
		}
	}

	// This interval intersects the persisted block but contains no rows.
	// The local cap must stop decoding before even the first column append.
	start := fixed.Add(-time.Minute - 10*time.Second).UnixNano()
	p, err := Compile(t.Context(), f.db, Request{Tenant: customer, Query: noMetadataMatch, Start: start, End: start + 1, MaxBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err = p.Run(discardMetadata); !errors.Is(err, ErrMemory) || len(p.Stats.Columns) != 0 {
		t.Fatalf("err %v, stored %d columns", err, len(p.Stats.Columns))
	}
}

func discardMetadata([]ql.Row) error { return nil }

func TestMetadataMemoryParallelSparseMatches(t *testing.T) {
	f := setup(t)
	for i := range 4 {
		f.write(t, customer, "unrelated", fixed.UnixNano()+int64(i))
		if err := f.db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	var stats store.ScanStats
	if err := f.db.Scan(t.Context(), customer, store.ScanOptions{Details: true, Stats: &stats}, discardMetadata); err != nil {
		t.Fatal(err)
	}
	if stats.BlocksRead < 5 {
		t.Fatalf("expected multiple blocks, got %d", stats.BlocksRead)
	}
	// Only the first block matches. All visited columns must be charged
	// exactly once, including those merged after the last match.
	const sparse = `options(parallel_readers=4) _msg:~"start order 81$" | block_stats`
	var cost int64
	for _, col := range stats.Columns {
		cost += col.RetainedBytes()
	}
	pool := ql.NewMemoryPool(cost)
	f.srv.SharedMemory = pool
	if rows := lines(f.query(t, sparse)); len(rows) != len(stats.Columns) || pool.Used() != 0 {
		t.Fatalf("got %d rows, want %d, used %d", len(rows), len(stats.Columns), pool.Used())
	}
	if body := f.query(t, noMetadataMatch); body != "" || pool.Used() != 0 {
		t.Fatalf("no matches: %q, used %d", body, pool.Used())
	}
	// A different query occupies one byte, leaving the scan one byte short.
	other := pool.Begin()
	defer other.Release()
	var held int64
	if err := other.Adjust(&held, cost, 1); err != nil {
		t.Fatal(err)
	}
	for i, query := range []string{sparse, "options(parallel_readers=4) " + noMetadataMatch} {
		w := f.request(t, "query", url.Values{"query": {query}})
		if w.Code != 422 || pool.Used() != 1 || pool.Rejected() != int64(i+1) {
			t.Fatalf("%s: HTTP %d %q, used %d, rejected %d", query, w.Code, w.Body, pool.Used(), pool.Rejected())
		}
	}
}

func TestMetadataMemoryDiscardedStage(t *testing.T) {
	f := setup(t)
	pool := ql.NewMemoryPool(1)
	f.srv.SharedMemory = pool
	scans := 0
	f.srv.Source = csvSource{scan: func(o store.ScanOptions, visit func([]ql.Row) error) error {
		scans++
		if o.Details {
			t.Fatal("requested physical metadata for a discarded or transformed stage")
		}
		return visit([]ql.Row{{Fields: map[string]string{"_msg": "other"}}})
	}}
	for _, api := range []string{"hits", "query"} {
		query := noMetadataMatch
		if api == "query" {
			query = "* | fields _msg | block_stats"
		}
		w := f.request(t, api, url.Values{"query": {query}, "step": {"1s"}})
		if w.Code != 200 || pool.Used() != 0 || pool.Rejected() != 0 {
			t.Fatalf("%s: HTTP %d %q", api, w.Code, w.Body)
		}
	}
	if scans != 2 {
		t.Fatalf("got %d scans", scans)
	}
}

func TestMetadataMemorySourceUpdates(t *testing.T) {
	for _, mode := range []string{"direct", "completion", "merge"} {
		t.Run(mode, func(t *testing.T) {
			pool := ql.NewMemoryPool(128)
			s := &Server{SharedMemory: pool, Source: csvSource{scan: func(o store.ScanOptions, visit func([]ql.Row) error) error {
				if !o.Details {
					t.Fatal("missing physical metadata request")
				}
				o.Stats.Columns = append(o.Stats.Columns, store.ColumnStats{})
				batch := []ql.Row{{Fields: map[string]string{"_msg": "other"}}}
				if err := visit(batch); err != nil {
					return err
				}
				if pool.Used() != 128 {
					t.Fatalf("unmatched batch held %d bytes", pool.Used())
				}
				if mode == "merge" {
					o.Stats.Add(store.ScanStats{Columns: []store.ColumnStats{{}}})
					if len(o.Stats.Columns) != 1 {
						t.Fatal("appended an over-budget shard completion")
					}
					return nil
				}
				o.Stats.Columns = append(o.Stats.Columns, store.ColumnStats{})
				if mode == "direct" {
					if err := visit(batch); err != nil {
						return err
					}
					t.Fatal("scan continued after over-budget batch")
				}
				return nil
			}}}
			w := memoryRequest(s, noMetadataMatch)
			if w.Code != 422 || pool.Used() != 0 || pool.Rejected() != 1 {
				t.Fatalf("HTTP %d %q, used %d, rejected %d", w.Code, w.Body, pool.Used(), pool.Rejected())
			}
		})
	}
}

func TestMetadataMemoryVariableLabels(t *testing.T) {
	// Remote string values are allocated separately for every column. A
	// sparse block may be reported even when it has no matching row.
	for _, merge := range []bool{false, true} {
		pool := ql.NewMemoryPool(2048)
		s := &Server{SharedMemory: pool, Source: csvSource{scan: func(o store.ScanOptions, _ func([]ql.Row) error) error {
			for range 2 {
				var shard store.ScanStats
				for range 4 {
					shard.Columns = append(shard.Columns, store.ColumnStats{Name: "x", Kind: "const", Part: "file", Stream: strings.Repeat("a", 64<<10)})
				}
				if merge {
					o.Stats.Add(shard)
					if len(o.Stats.Columns) != 0 {
						t.Fatal("admitted oversized label on merge")
					}
				} else {
					o.Stats.Columns = append(o.Stats.Columns, shard.Columns...)
				}
			}
			return nil
		}}}
		w := memoryRequest(s, noMetadataMatch)
		if w.Code != 422 || pool.Used() != 0 || pool.Rejected() != 1 {
			t.Fatalf("merge %v HTTP %d used %d rejected %d", merge, w.Code, pool.Used(), pool.Rejected())
		}
	}
}
