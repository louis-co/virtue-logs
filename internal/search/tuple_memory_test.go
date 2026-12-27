package search

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ql"
)

func TestTupleMemoryRejection(t *testing.T) {
	for _, tc := range []struct{ local, shared, rejected int64 }{
		{128 << 10, 32 << 20, 0}, {32 << 20, 128 << 10, 1},
	} {
		for _, op := range []string{"join", "top", "uniq", "hits"} {
			t.Run(op, func(t *testing.T) {
				pool := ql.NewMemoryPool(tc.shared)
				mem := pool.Begin()
				defer mem.Release()
				held, err := applyLargeTuple(t, op, tc.local, mem)
				if !errors.Is(err, ql.ErrMemory) || pool.Used() != held || pool.Rejected() != tc.rejected {
					t.Fatalf("local=%d err=%v used=%d want=%d rejected=%d", tc.local, err, pool.Used(), held, pool.Rejected())
				}
				mem.Release()
				if pool.Used() != 0 {
					t.Fatal("leaked reservation")
				}
			})
		}
	}
}

// A log message can appear repeatedly in a field list. The join side row
// fits independently, but its expanded index key is several MiB.
func applyLargeTuple(t testing.TB, op string, local int64, mem *ql.Reservation) (int64, error) {
	t.Helper()
	p := Plan{env: ql.Env{Context: t.Context(), MaxBytes: local, Memory: mem}}
	value := strings.Repeat("x", 64<<10)
	list := "(" + strings.Repeat("_msg,", 95) + "_msg)"
	row := ql.Row{Fields: map[string]string{"_msg": value, "_time": "1"}}
	switch op {
	case "join":
		_, err := p.combineStage("join", "by "+list+" rows({_msg:"+value+"})")
		delete(row.Fields, "_time")
		return estimate(row), err
	case "hits":
		keys, err := names(list)
		if err != nil {
			t.Fatal(err)
		}
		h := histogram{fields: keys, series: map[string]*hitSeries{}, step: time.Second, maxBytes: local, memory: mem}
		return 0, h.rows([]ql.Row{row})
	default:
		s, err := p.distributionStage(op, []string{"by", list})
		if err != nil {
			t.Fatal(err)
		}
		_, err = s.Apply([]ql.Row{row})
		return 0, err
	}
}

func BenchmarkTupleRejection(b *testing.B) {
	for _, op := range []string{"join", "top", "hits"} {
		b.Run(op, func(b *testing.B) {
			pool := ql.NewMemoryPool(128 << 10)
			b.ReportAllocs()
			for b.Loop() {
				mem := pool.Begin()
				_, err := applyLargeTuple(b, op, 32<<20, mem)
				mem.Release()
				if !errors.Is(err, ql.ErrMemory) {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestDistributionTupleAtLimit(t *testing.T) {
	v := strings.Repeat("x", 128)
	row := ql.Row{Fields: map[string]string{"k": v}}
	limit := 192 + 2*(2+int64(len(v))) + estimate(row)
	pool := ql.NewMemoryPool(limit)
	p := Plan{env: ql.Env{Context: t.Context(), MaxBytes: limit, Memory: pool.Begin()}}
	defer p.env.Memory.Release()
	s, err := p.distributionStage("uniq", []string{"by", "(k,k)", "with", "hits", "limit", "1"})
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{v, strings.Clone(v)} {
		row.Fields["k"] = value
		if _, err := s.Apply([]ql.Row{row}); err != nil {
			t.Fatal(err)
		}
	}
	if pool.Used() != limit || pool.Rejected() != 0 {
		t.Fatal(pool.Used(), pool.Rejected())
	}
	row.Fields["k"] = strings.Repeat("y", 1<<20)
	if _, err := s.Apply([]ql.Row{row}); err != nil {
		t.Fatal(err)
	}
	out, err := s.Finish()
	if err != nil || len(out) != 1 || out[0].Fields["hits"] != "0" || out[0].Fields["k"] != v || pool.Rejected() != 0 {
		t.Fatal(out, err, pool.Rejected())
	}
}

func TestJoinTupleProbeAndFanout(t *testing.T) {
	p := Plan{env: ql.Env{Context: t.Context(), MaxBytes: 4096}}
	s, err := p.combineStage("join", "by (a,b) rows({a:ab,b:c,x:1},{a:a,b:bc,x:2},{a:ab,b:c,x:3})")
	if err != nil {
		t.Fatal(err)
	}
	rows := []ql.Row{{Fields: map[string]string{"a": "ab", "b": "c"}}, {Fields: map[string]string{"a": strings.Repeat("z", 1<<20)}}}
	out, err := s.Apply(rows)
	if err != nil || len(out) != 3 || out[0].Fields["x"] != "1" || out[1].Fields["x"] != "3" || out[2].Fields["a"] != rows[1].Fields["a"] {
		t.Fatalf("rows=%d err=%v", len(out), err)
	}
}

func TestHitTupleMergeAndDrain(t *testing.T) {
	v := strings.Repeat("a", 128)
	const limit = 48 + 384 + 2*48 + 2*(2+128+1+1)
	pool := ql.NewMemoryPool(limit)
	h := histogram{fields: []string{"a", "b"}, step: time.Second, series: map[string]*hitSeries{}, maxBytes: limit, memory: pool.Begin()}
	defer h.memory.Release()
	for range 2 {
		row := ql.Row{Fields: map[string]string{"_time": "1", "a": v, "b": "x"}}
		if err := h.rows([]ql.Row{row}); err != nil {
			t.Fatal(err)
		}
		row.Fields["b"] = "changed"
		if err := h.MergeCounts([]ql.CountGroup{{Labels: []string{strings.Clone(v), "x"}, Values: []uint64{2}}}); err != nil {
			t.Fatal(err)
		}
		if pool.Used() != limit || pool.Rejected() != 0 {
			t.Fatal(pool.Used(), pool.Rejected())
		}
		var got []ql.CountGroup
		if err := h.DrainCounts(true, func(batch []ql.CountGroup) error { got = append(got, batch...); return nil }); err != nil {
			t.Fatal(err)
		}
		if pool.Used() != 0 || len(got) != 1 || got[0].Values[0] != 3 || got[0].Labels[1] != "x" {
			t.Fatal(pool.Used(), got)
		}
	}
}

func TestTopTupleOrderAndHits(t *testing.T) {
	p := Plan{env: ql.Env{Context: t.Context(), MaxBytes: 4096}}
	s, err := p.distributionStage("top", []string{"by", "(a,b)", "rank"})
	if err != nil {
		t.Fatal(err)
	}
	var rows []ql.Row
	for _, pair := range [][2]string{{"ab", "c"}, {"z", "\x00"}, {"a", "bc"}, {"a", "bc"}} {
		rows = append(rows, ql.Row{Fields: map[string]string{"a": pair[0], "b": pair[1]}})
	}
	if _, err := s.Apply(rows); err != nil {
		t.Fatal(err)
	}
	out, err := s.Finish()
	if err != nil || len(out) != 3 || out[0].Fields["hits"] != "2" || out[0].Fields["a"] != "a" || out[1].Fields["a"] != "z" || out[2].Fields["a"] != "ab" {
		t.Fatal(out, err)
	}
}

func TestJoinTupleAtLimit(t *testing.T) {
	side := ql.Row{Fields: map[string]string{"a": "v", "b": "x"}}
	probe := ql.Row{Fields: map[string]string{"a": "v"}}
	// The same two keys occur on both side rows. Charge both rows and
	// reuse the largest output batch across successive lookups.
	const encoded = 4
	limit := 2 * (estimate(side) + 64 + encoded)
	pool := ql.NewMemoryPool(limit + 2*estimate(side))
	p := Plan{env: ql.Env{Context: t.Context(), MaxBytes: limit, Memory: pool.Begin()}}
	defer p.env.Memory.Release()
	s, err := p.combineStage("join", "by (a,a) rows({a:v,b:x},{a:v,b:y}) inner")
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		out, err := s.Apply([]ql.Row{probe})
		if err != nil || len(out) != 2 || out[0].Fields["b"] != "x" || out[1].Fields["b"] != "y" || pool.Used() != pool.Limit() || pool.Rejected() != 0 {
			t.Fatal(out, err, pool.Used(), pool.Rejected())
		}
	}
}
