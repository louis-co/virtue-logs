package search

import (
	"errors"
	"maps"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

func TestNumericStreamProjection(t *testing.T) {
	f := setup(t)
	b := f.in.NewBatch(t.Context(), "check", customer, ingest.Options{StreamFields: []string{"app"}})
	for i, x := range []string{"Inf", "50", "Inf", "100"} {
		app := []string{"constant", "finite"}[i%2]
		if err := b.Add(ingest.Record{Timestamp: fixed.Add(-time.Duration(i+1) * time.Second).UnixNano(),
			Fields: map[string]string{"app": app, "_msg": "sample", "x": x, "keep": "yes"}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Flush(); err != nil {
		t.Fatal(err)
	}
	// The distinct count forces row evaluation. The conditional total still
	// needs stream identities even when the result has no grouping columns.
	req := Request{Tenant: customer, Now: fixed, Query: "_msg:=sample | stats sum(x) if (keep:=yes) s, count_uniq(app) n"}
	for _, state := range []string{"hot", "persisted"} {
		if state == "persisted" {
			if err := f.db.Flush(); err != nil {
				t.Fatal(err)
			}
		}
		for _, src := range []Source{f.db, originalRows{f.db}} {
			p, err := Compile(t.Context(), src, req)
			if err != nil {
				t.Fatal(err)
			}
			out, err := p.Collect()
			if err != nil {
				t.Fatal(err)
			}
			if len(out.Rows) != 1 || out.Rows[0].Fields["s"] != "150" || out.Rows[0].Fields["n"] != "2" {
				t.Errorf("%s %T: expected s=150 n=2, got %+v", state, src, out.Rows)
			}
		}
	}
}

func TestNumericSourceScope(t *testing.T) {
	f := setup(t)
	for _, tenant := range []logdata.Tenant{customer, {Account: customer.Account, Project: 10}} {
		b := f.in.NewBatch(t.Context(), "scope", tenant, ingest.Options{StreamFields: []string{"private"}})
		for i, x := range []string{"Inf", "10", "Inf", "100", "50"} {
			if tenant != customer && i != 1 {
				continue
			}
			private := "constant"
			if i > 2 {
				private = "finite"
			}
			allowed := "yes"
			if i == 1 && tenant == customer {
				allowed = "no"
			}
			if err := b.Add(ingest.Record{Timestamp: fixed.Add(-time.Duration(i+1) * time.Second).UnixNano(),
				Fields: map[string]string{"private": private, "allowed": allowed, "x": x, "_msg": "scope"}}); err != nil {
				t.Fatal(err)
			}
		}
		if err := b.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	for _, state := range []string{"hot", "persisted"} {
		if state == "persisted" {
			if err := f.db.Flush(); err != nil {
				t.Fatal(err)
			}
		}
		for _, src := range []Source{f.db, originalRows{f.db}} {
			check := func(req Request, want map[string]string) {
				t.Helper()
				req.Tenant, req.Now = customer, fixed
				p, err := Compile(t.Context(), src, req)
				if err != nil {
					t.Fatal(err)
				}
				out, err := p.Collect()
				if err != nil || len(out.Rows) != 1 || !maps.Equal(out.Rows[0].Fields, want) {
					t.Errorf("%s %T %s: want %v, got %v, err %v", state, src, req.Query, want, out.Rows, err)
				}
			}
			const base = "_msg:=scope | "
			const stats = "stats sum(x) s, avg(x) a"
			totals := map[string]string{"s": "150", "a": "75"}
			policy := []string{"allowed:=yes"}
			// Neither a denied row in this stream nor another tenant's
			// visible row can establish variation in the constant column.
			check(Request{Query: base + stats, Policy: policy}, totals)
			check(Request{Query: base + "fields x | " + stats, Policy: policy, Hidden: []string{"private", "_stream*", "allowed"}}, totals)
			check(Request{Query: base + "copy allowed as _stream | " + stats, Policy: policy}, totals)
			check(Request{Query: base + stats + ", count_uniq(_stream_id) ids, count_uniq(private) labels, any(_stream) stream",
				Policy: policy, Hidden: []string{"private"}}, map[string]string{"s": "150", "a": "75", "ids": "1", "labels": "0", "stream": "{}"})
			check(Request{Query: base + stats, Hidden: []string{"x"}}, map[string]string{"s": "NaN", "a": "NaN"})
			// User filters may supply spelling evidence, but only from
			// within the chosen time range and after policy enforcement.
			check(Request{Query: base + stats, Extra: []string{"allowed:=yes"}}, map[string]string{"s": "+Inf", "a": "+Inf"})
			check(Request{Query: base + stats, Extra: []string{"allowed:=yes"}, Policy: policy}, totals)
			check(Request{Query: "_msg:=scope allowed:=yes | " + stats, End: fixed.Add(-2 * time.Second).UnixNano()}, totals)
		}
	}
}

func TestNumericSourceBudget(t *testing.T) {
	src := csvSource{scan: func(_ store.ScanOptions, visit func([]ql.Row) error) error {
		rows := make([]ql.Row, 512)
		for i := range rows {
			rows[i].Fields = map[string]string{"x": "Inf", "_stream": "{}"}
		}
		rows[0].Fields["allow"] = "yes"
		return visit(rows)
	}}
	for _, policy := range [][]string{nil, {"allow:=yes"}} {
		pool := ql.NewMemoryPool(4096)
		mem := pool.Begin()
		p, err := Compile(t.Context(), src, Request{Tenant: customer, Query: "* | fields x | stats sum(x) s", Policy: policy, memory: mem})
		if err != nil {
			t.Fatal(err)
		}
		out, err := p.Collect()
		if policy == nil {
			if !errors.Is(err, ErrMemory) || pool.Used() != 0 {
				t.Fatalf("scratch reservation: %v, used %d", err, pool.Used())
			}
		} else if err != nil || len(out.Rows) != 1 || out.Rows[0].Fields["s"] != "NaN" {
			t.Fatalf("denied rows affected result: %v %v", out, err)
		}
		mem.Release()
	}
}
