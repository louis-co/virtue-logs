package search

import (
	"context"
	"errors"
	"maps"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

// Scan exposes the lookup table, while direct calls to b.add deliver the
// source stream. A change to the table need not append a source event.
type tailTable struct {
	Source
	t     *testing.T
	rows  []ql.Row
	reads int
	err   error
}

func (s *tailTable) Scan(ctx context.Context, tenant logdata.Tenant, _ store.ScanOptions, visit func([]ql.Row) error) error {
	if tenant != customer {
		s.t.Fatalf("unexpected lookup tenant %+v", tenant)
	}
	s.reads++
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.err != nil {
		return s.err
	}
	for _, row := range s.rows {
		row.Fields = maps.Clone(row.Fields)
		if err := visit([]ql.Row{row}); err != nil {
			return err
		}
	}
	return nil
}

func liveRow(msg, kind, id string, age time.Duration) ql.Row {
	r := clockRow(msg, age)
	r.Fields["kind"] = kind
	r.Fields["id"] = id
	return r
}

func TestTailRefreshesLookupsOncePerDelivery(t *testing.T) {
	const delay = 5 * time.Second
	for _, tc := range []struct{ name, query string }{
		{"selector", "kind:=source id:in(kind:=lookup | fields id)"},
		{"pipe", "kind:=source | filter id:in(kind:=lookup | fields id)"},
		{"global", "options(global_filter=(kind:=source or kind:=lookup)) kind:=source id:in(kind:=lookup | fields id)"},
		{"inner", "kind:=source | join by (id) (kind:=lookup | fields id,tag,secret) inner prefix detail."},
		{"contains", "kind:=source id:contains_any(kind:=lookup | fields id)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := ql.NewMemoryPool(512 << 10)
			s := &tailTable{t: t}
			mem := pool.Begin()
			defer mem.Release()
			req := Request{Tenant: customer, Now: fixed, Query: tc.query, filterTime: fixed.Add(-delay), liveClock: func() time.Time { return fixed }, Hidden: []string{"secret"}, Policy: []string{"not deny:=yes"}, memory: mem}
			p, err := Compile(t.Context(), s, req)
			if err != nil {
				t.Fatal(err)
			}
			b := &tailBuffer{plan: p}
			private := liveRow("denied", "source", "cart", 7*time.Second)
			private.Fields["deny"] = "yes"
			r1 := liveRow("one", "source", "cart", 4*time.Second)
			r2 := liveRow("two", "source", "cart", 4*time.Second)
			if err = b.add([]ql.Row{private, liveRow("wrong kind", "other", "cart", 7*time.Second), r1, r2}); err != nil {
				t.Fatal(err)
			}
			if len(b.queued) != 2 {
				t.Fatalf("failed to prune static conditions: %d rows", len(b.queued))
			}
			checkTick(t, b, 0, delay)
			if s.reads != 0 {
				t.Fatal("read storage before any eligible rows")
			}
			blocked := liveRow("denied", "lookup", "cart", time.Hour)
			blocked.Fields["deny"] = "yes"
			s.rows = []ql.Row{blocked}
			checkTick(t, b, 2*time.Second, delay)
			if s.reads != 1 || pool.Used() != b.used || b.used == 0 {
				t.Fatalf("first tick, reads %d, pool %d vs pending %d", s.reads, pool.Used(), b.used)
			}
			match := liveRow("active", "lookup", "cart", time.Hour)
			match.Fields["tag"] = "active"
			match.Fields["secret"] = "private"
			s.rows = append(s.rows, match)
			out := checkTick(t, b, 3*time.Second, delay, "one", "two")
			for _, r := range out {
				if r.Fields["detail.secret"] != "" || tc.name == "inner" && r.Fields["detail.tag"] != "active" {
					t.Fatalf("joined values: %v", r)
				}
			}
			if s.reads != 2 || pool.Used() != 0 || len(b.queued) != 0 {
				t.Fatalf("second tick, reads %d, pool %d", s.reads, pool.Used())
			}
			checkTick(t, b, 4*time.Second, delay)
			if s.reads != 2 {
				t.Fatal("idle tick executed lookup")
			}
			// A cached positive lookup must not leak into the next tick.
			s.rows = nil
			if err = b.add([]ql.Row{liveRow("expired", "source", "cart", 4*time.Second)}); err != nil {
				t.Fatal(err)
			}
			checkTick(t, b, 5*time.Second, delay)
			checkTick(t, b, 8*time.Second, delay)
			if pool.Used() != 0 || s.reads != 4 {
				t.Fatalf("expired inputs: pool %d, reads %d", pool.Used(), s.reads)
			}
		})
	}
}

func TestTailLookupFailures(t *testing.T) {
	fail := errors.New("source unavailable")
	for _, tc := range []struct {
		name      string
		err, want error
	}{
		{"backend", fail, fail}, {"memory", nil, ErrMemory},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &tailTable{t: t, err: tc.err, rows: []ql.Row{liveRow("lookup", "lookup", strings.Repeat("x", 8192), time.Second)}}
			pool := ql.NewMemoryPool(4096)
			mem := pool.Begin()
			defer mem.Release()
			req := Request{Tenant: customer, Now: fixed, Query: "not id:in(kind:=lookup | fields id)", memory: mem, liveClock: func() time.Time { return fixed }}
			p, err := Compile(t.Context(), s, req)
			if err != nil {
				t.Fatal(err)
			}
			b := &tailBuffer{plan: p}
			if err = b.add([]ql.Row{liveRow("one", "source", "cart", time.Second)}); err != nil {
				t.Fatal(err)
			}
			err = b.deliver(fixed, 0, math.MinInt64, func([]ql.Row) error { t.Fatal("failed lookup used as empty set"); return nil })
			if !errors.Is(err, tc.want) || pool.Used() != b.used {
				t.Fatalf("got %v, held %d vs %d", err, pool.Used(), b.used)
			}
			mem.Release()
			if pool.Used() != 0 {
				t.Fatal("reservation outlived request")
			}
		})
	}
}
