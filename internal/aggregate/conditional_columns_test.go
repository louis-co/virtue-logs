package aggregate_test

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/aggregate"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/predicate"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/store"
)

const conditionalTotals = "* | stats count() n, count() if (level:=info) info, count() if (level:=warn) warn, count() if (level:=error) error"

func conditionalRows(base int64, n int) []ql.Row {
	rows := timeRows(base, n)
	for i, row := range rows {
		level := "info"
		if i%17 == 0 {
			level = "error"
		} else if i%9 == 0 {
			level = "warn"
		}
		row.Fields["level"] = level
	}
	return rows
}

func conditionalStage(t testing.TB, query string) ql.Stage {
	t.Helper()
	env := ql.Env{Context: t.Context()}
	env.Compile = func(text string) (ql.Filter, error) { return predicate.Compile(text, env) }
	stage, err := aggregate.Compile(query, env)
	if err != nil {
		t.Fatal(query, err)
	}
	return stage
}

func TestConditionalColumnsEligibility(t *testing.T) {
	for _, tc := range []struct {
		query string
		ok    bool
	}{
		{"stats count() if (app:=gateway)", true},
		{"by (app) rate() if (level:=error), count_empty(id) if (level:=info)", true},
		{"stats count(*) if (app:=gateway status:=error), count(id) if (*)", true},
		{"stats count() switch (case (app:=gateway) api, case (status:=error) err)", true},
		{"stats count() if (app:=gateway or status:=error)", false},
		{"stats count() if (app:=gateway _time:>=2024-02-29)", false},
		{"stats count() if (_time:<1970-01-01)", false},
		{"stats count() switch (case (status:=error) err, default ok)", false},
		{"stats count() if (app:=gateway), sum(id) if (status:=error)", false},
		{"by (app,status) count() if (level:=info)", false},
		{"stats count(app,status) if (level:=info)", false},
		{"stats count(foo*) if (level:=info)", false},
	} {
		if (conditionalStage(t, tc.query).ConsumeColumns != nil) != tc.ok {
			t.Errorf("unexpected column eligibility for %q", tc.query)
		}
	}
}

func TestConditionalColumnsMatchRows(t *testing.T) {
	now := time.Unix(0, 0).UTC()
	db := timeStore(t, now)
	const n = 4103
	if err := db.WriteStrict(t.Context(), timeTenant, conditionalRows(0, n)); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	_, plan := timeQuery(t, db, search.Request{Query: conditionalTotals})
	if plan.Stats.ValuesRead != n {
		t.Fatalf("expected only the level column, read %d cells", plan.Stats.ValuesRead)
	}
	// Packed and raw unsorted batches are visible alongside sealed columns.
	// Packed rows deliberately have no level. Labels differ from an ordinary
	// field on one live row, so stream tests must still use the stream value.
	if err := db.WritePacked(t.Context(), timeTenant, packTimeRows(timeRows(-1, 91))); err != nil {
		t.Fatal(err)
	}
	live := conditionalRows(-int64(time.Hour), 81)
	live[0].Fields["app"] = "other"
	if err := db.WriteStrict(t.Context(), timeTenant, live); err != nil {
		t.Fatal(err)
	}
	if err := db.WriteStrict(t.Context(), logdata.Tenant{Account: 8}, conditionalRows(0, 13)); err != nil {
		t.Fatal(err)
	}
	const grouped = "status:=success | by (app) count() if (level:=warn) w, count() if (level:=info) i, sum(event.id) total"
	for _, req := range []search.Request{
		{Query: conditionalTotals},
		{Query: "* | stats count() if (status:=error) failed"},
		{Query: "* | stats count() if (status:=absent) failed"},
		{Query: "* | stats count() if (status:=error) e, count() if (status:=error app:=alpha) a, count() if (*) n"},
		{Query: "* | stats by (app) count() if (app:=worker) workers"},
		{Query: "* | stats by (sparse) count() if (request) requests, count() if (_msg:17) numbered"},
		{Query: "* | by (slot) count_empty(sparse) if (level:=info) missing, count(sparse) if (level:=info) present"},
		{Query: "* | stats count_empty(*) if (*) empty, count(*) if (missing:=\"\") missing, count_empty(missing) if (app:=beta) absent"},
		{Query: "* | stats count() switch (case (app:=worker) workers, case (status:=error) failed), count() n"},
		{Query: "* | stats count() if ({app=\"alpha\"}) stream, count() if (app:=alpha) field"},
		{Query: "* | stats count() if (_time:<1970-01-01) earlier, count() if (_time:>=1970-01-01) later"},
		{Query: "level:=warn | by (event.id) count() if (app:=beta) beta, count() if (status:=error) errors"},
		{Query: "* | by (event.id) count() if (status:=error) errors", Start: int64(2 * time.Hour), End: int64(3 * time.Hour)},
		{Query: "status:=success | by (app) rate() if (level:=info) rate, count() n", Start: 1, End: int64(time.Hour)},
		{Query: "app:=nope | stats count() if (*) n"},
		{Query: grouped},
		{Query: grouped, Start: int64(time.Minute), End: int64(time.Hour)},
		{Query: grouped, Policy: []string{"app:=worker"}, Hidden: []string{"level"}},
		{Query: grouped, Extra: []string{"app:=worker"}},
		{Query: grouped, DefaultParallelReaders: 2},
		{Query: grouped, Step: 30 * time.Minute},
	} {
		req.Now = now
		assertTimeQuery(t, db, req)
	}
}

func TestConditionalColumnsSelections(t *testing.T) {
	db := timeStore(t, time.Unix(0, 0))
	if err := db.WriteStrict(t.Context(), timeTenant, conditionalRows(int64(time.Hour), 179)); err != nil {
		t.Fatal(err)
	}
	tested := false
	err := db.ScanBlocks(t.Context(), timeTenant, store.ScanOptions{}, func(b *store.ColumnBlock) error {
		all, err := b.SelectTime(0, 0)
		if err != nil || all.Len() < 64 {
			return err
		}
		tested = true
		dense := all.Slice(13, all.Len()-11)
		sparse := dense.Filter(func(i int) bool { return i%3 != 0 })
		indices := func(s store.Selection) []int {
			out := make([]int, s.Len())
			for i := range out {
				out[i] = s.At(i)
			}
			return out
		}
		for _, s := range []store.Selection{dense, sparse, sparse.Slice(7, sparse.Len()-5)} {
			before := indices(s)
			clone := s.Clone()
			_, _, denseInput := s.Range()
			if _, _, ok := clone.Range(); ok != denseInput || !slices.Equal(indices(clone), before) {
				t.Fatal("clone changed the selection")
			}
			clone.Filter(func(i int) bool { return i%2 == 0 })
			const query = "by (event.id) count() if (status:=error) errs, count() if (level:=info) info, count() n"
			col, row := conditionalStage(t, query), conditionalStage(t, query)
			if err := col.ConsumeColumns(b, s); err != nil {
				return err
			}
			if !slices.Equal(indices(s), before) {
				t.Fatal("one predicate rewrote the source selection")
			}
			rows, err := b.Rows(s, row.Needs, false)
			if err != nil {
				return err
			}
			if _, err := row.Apply(rows); err != nil {
				return err
			}
			got, err := col.Finish()
			if err != nil {
				return err
			}
			want, err := row.Finish()
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("different conditional counts on a partial selection: %v", err)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !tested {
		t.Fatal("no block large enough for the partial-selection checks")
	}
}

func TestConditionalColumnsLimits(t *testing.T) {
	db := timeStore(t, time.Unix(0, 0))
	if err := db.WriteStrict(t.Context(), timeTenant, conditionalRows(0, 300)); err != nil {
		t.Fatal(err)
	}
	for _, src := range []search.Source{timeRowsOnly{db}, db} {
		// Even if no metric matches, every group must still be accounted for.
		req := search.Request{Tenant: timeTenant, Query: "* | by (event.id) count() if (app:=missing) n", MaxBytes: 2048}
		p, err := search.Compile(t.Context(), src, req)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p.Collect(); err == nil || !strings.Contains(err.Error(), "budget") {
			t.Fatalf("expected memory budget error, got %v", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		p, err = search.Compile(ctx, src, req)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p.Collect(); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected cancellation, got %v", err)
		}
	}
}

func BenchmarkConditionalColumns(b *testing.B) {
	const n = 4096
	now := time.Unix(0, 0).UTC()
	db := timeStore(b, now)
	if err := db.WriteStrict(b.Context(), timeTenant, conditionalRows(int64(time.Hour), n)); err != nil {
		b.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		b.Fatal(err)
	}
	for _, tc := range []struct{ name, query string }{
		{"totals", conditionalTotals},
		{"single", "* | stats count() if (level:=error) errors"},
		{"grouped", "* | by (app) count() if (level:=error) errors, count() if (level:=warn status:=success) w"},
		{"sparse", "status:=success | by (app) count() if (level:=warn) warns, count() if (level:=info) info"},
	} {
		req := search.Request{Query: tc.query, Now: now}
		want := assertTimeQuery(b, db, req)
		for _, mode := range []struct {
			name string
			src  search.Source
		}{{"rows", timeRowsOnly{db}}, {"columns", db}} {
			b.Run(tc.name+"/"+mode.name, func(b *testing.B) {
				b.ReportAllocs()
				var got ql.Result
				for b.Loop() {
					got, _ = timeQuery(b, mode.src, req)
				}
				if !reflect.DeepEqual(got, want) {
					b.Fatal("different conditional counts")
				}
				b.ReportMetric(n, "input-rows/op")
			})
		}
	}
}
