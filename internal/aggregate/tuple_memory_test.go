package aggregate

import (
	"errors"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/ql"
)

func TestAggregateTupleAtLimit(t *testing.T) {
	v := strings.Repeat("x", 128)
	const encoded = 2 + 128 + 1 + 1
	for _, tc := range []struct {
		query string
		limit int64
	}{
		{"stats count_uniq(a,b) n", 704 + 48 + encoded},
		{"stats count_uniq_hash(a,b) n", 704 + 40},
		{"stats by(a,b) count() n", 704 + 128 + 129 + encoded},
	} {
		t.Run(tc.query, func(t *testing.T) {
			pool := ql.NewMemoryPool(tc.limit)
			mem := pool.Begin()
			defer mem.Release()
			s := stage(t, tc.query, ql.Env{Memory: mem, MaxBytes: tc.limit})
			row := ql.Row{Fields: map[string]string{"a": v, "b": "y"}}
			for range 2 {
				row.Fields["a"] = strings.Clone(v)
				if _, err := s.Apply([]ql.Row{row}); err != nil {
					t.Fatal(err)
				}
			}
			if pool.Used() != tc.limit || pool.Rejected() != 0 {
				t.Fatal(pool.Used(), pool.Rejected())
			}
			row.Fields["b"] = "z"
			if _, err := s.Apply([]ql.Row{row}); !errors.Is(err, ql.ErrMemory) || pool.Used() != tc.limit || pool.Rejected() != 0 {
				t.Fatal(err, pool.Used(), pool.Rejected())
			}
		})
	}
}

func BenchmarkAggregateTuple(b *testing.B) {
	for _, query := range []string{"stats by(a,b) count() n", "stats count_uniq(a,b) n", "stats count_uniq_hash(a,b) n"} {
		b.Run(query, func(b *testing.B) {
			pool := ql.NewMemoryPool(1024)
			v := strings.Repeat("x", 1<<20)
			rows := []ql.Row{{Fields: map[string]string{"a": v, "b": v}}}
			b.ReportAllocs()
			for b.Loop() {
				mem := pool.Begin()
				s, err := Compile(query, ql.Env{Context: b.Context(), Memory: mem})
				if err != nil {
					b.Fatal(err)
				}
				_, err = s.Apply(rows)
				mem.Release()
				if strings.Contains(query, "_hash") && err != nil || !strings.Contains(query, "_hash") && !errors.Is(err, ql.ErrMemory) {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestAggregateTupleMergeAndDrain(t *testing.T) {
	// Enough retained bytes to trigger a non-final worker flush.
	v := strings.Repeat("x", ql.CountFlushBytes/2)
	pool := ql.NewMemoryPool(2 * ql.CountFlushBytes)
	mem := pool.Begin()
	defer mem.Release()
	s := stage(t, "stats by(a,b) count() n", ql.Env{Memory: mem})
	for range 2 {
		part := ql.CountGroup{Labels: []string{v, "y"}, Values: []uint64{2}}
		if err := s.Counts.MergeCounts([]ql.CountGroup{part}); err != nil {
			t.Fatal(err)
		}
		part.Labels[1] = "changed"
		if _, err := s.Apply([]ql.Row{{Fields: map[string]string{"a": v, "b": "y"}}}); err != nil {
			t.Fatal(err)
		}
		var got []ql.CountGroup
		if err := s.Counts.DrainCounts(false, func(batch []ql.CountGroup) error { got = append(got, batch...); return nil }); err != nil {
			t.Fatal(err)
		}
		if pool.Used() != 0 || len(got) != 1 || got[0].Values[0] != 3 || got[0].Labels[1] != "y" {
			t.Fatalf("used=%d groups=%d", pool.Used(), len(got))
		}
	}
}

func TestLargeDistinctTupleSharedLimit(t *testing.T) {
	v := strings.Repeat("x", 1<<20)
	for _, tc := range []struct {
		query          string
		used, rejected int64
	}{
		{"stats count_uniq(a,b) n", 704, 1},
		{"stats count_uniq_hash(a,b) n", 704 + 40, 0},
		{"stats by(a,b) count() n", 0, 1},
	} {
		t.Run(tc.query, func(t *testing.T) {
			pool := ql.NewMemoryPool(1024)
			mem := pool.Begin()
			defer mem.Release()
			s := stage(t, tc.query, ql.Env{Memory: mem})
			row := ql.Row{Fields: map[string]string{"a": v, "b": v}}
			_, err := s.Apply([]ql.Row{row, row})
			if tc.rejected == 0 && err != nil || tc.rejected > 0 && !errors.Is(err, ql.ErrMemory) || pool.Rejected() != tc.rejected || pool.Used() != tc.used {
				t.Fatal(err, pool.Used(), pool.Rejected())
			}
		})
	}
}
