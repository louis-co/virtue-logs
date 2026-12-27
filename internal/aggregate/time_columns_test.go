package aggregate_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/aggregate"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/store"
	"github.com/louis-co/open-vlogs/internal/transform"
)

// Hide the optional block reader, keeping the same source, tenant,
// selection order and table for the independent row pipeline.
type timeRowsOnly struct{ search.Source }

var timeTenant = logdata.Tenant{Account: 3, Project: 9}

func timeStore(t testing.TB, now time.Time) *store.DB {
	t.Helper()
	db, err := store.Open(t.TempDir(), store.Options{
		Now: func() time.Time { return now }, Retention: 100 * 24 * time.Hour, Future: 100 * 24 * time.Hour,
		DisableBackground: true, CacheMisses: 1, CacheBytes: 2 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return db
}

func timeRows(base int64, n int) []ql.Row {
	rows := make([]ql.Row, n)
	for i := range rows {
		// Deliberately unsorted and repeated, including exact boundaries.
		ns := base + int64((i*137)%360)*int64(time.Minute) + int64(i%3) - 1
		app := []string{"alpha", "beta", "gateway", "worker"}[i%4]
		stream := `{app="` + app + `"}`
		f := map[string]string{
			"_msg": fmt.Sprintf("request %d", i), "_time": logdata.FormatTime(ns),
			"_stream": stream, "_stream_id": logdata.StreamID(timeTenant, stream),
			"app": app, "event.id": strconv.Itoa(i), "slot": "shadowed",
			"status": []string{"success", "success", "error"}[i%3],
		}
		if i%4 != 0 {
			f["sparse"] = []string{"abc", "ab\x00c", "a\x00bc"}[i%3]
		}
		rows[i] = ql.Row{Time: ns, Fields: f}
	}
	return rows
}

func packTimeRows(rows []ql.Row) *logdata.PackedRows {
	p := &logdata.PackedRows{Names: []string{"_msg", "_stream", "app", "event.id", "slot", "status", "sparse"}}
	for _, r := range rows {
		for i, name := range p.Names {
			if v := r.Fields[name]; v != "" {
				p.Data = append(p.Data, v...)
				p.Fields = append(p.Fields, logdata.PackedField{Name: uint32(i), End: uint32(len(p.Data))})
			}
		}
		p.Rows = append(p.Rows, logdata.PackedRow{Time: r.Time, End: uint32(len(p.Fields)), Size: uint32(r.Size())})
	}
	return p
}

func timeQuery(t testing.TB, db search.Source, req search.Request) (ql.Result, *search.Plan) {
	t.Helper()
	req.Tenant = timeTenant
	p, err := search.Compile(t.Context(), db, req)
	if err != nil {
		t.Fatalf("%s: %v", req.Query, err)
	}
	result, err := p.Collect()
	if err != nil {
		t.Fatalf("%s: %v", req.Query, err)
	}
	return result, p
}

func assertTimeQuery(t testing.TB, db *store.DB, req search.Request) ql.Result {
	t.Helper()
	want, ordinary := timeQuery(t, timeRowsOnly{db}, req)
	got, fast := timeQuery(t, db, req)
	if !reflect.DeepEqual(got, want) || fast.Found != ordinary.Found {
		t.Fatalf("%s: different row order, values or counts (%d vs %d): %.650v vs %.650v", req.Query, fast.Found, ordinary.Found, got, want)
	}
	return got
}

func TestTimeColumnsMatchRows(t *testing.T) {
	now := time.Unix(0, 0).UTC()
	db := timeStore(t, now)
	for _, base := range []int64{-int64(6 * time.Hour), 0, int64(time.Minute)} {
		if err := db.WriteStrict(t.Context(), timeTenant, timeRows(base, 571)); err != nil {
			t.Fatal(err)
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	// An unsorted packed batch and raw WAL maps share the same query.
	if err := db.WritePacked(t.Context(), timeTenant, packTimeRows(timeRows(int64(time.Hour), 67))); err != nil {
		t.Fatal(err)
	}
	raw := timeRows(0, 37)
	delete(raw[0].Fields, "_time")
	raw[1].Fields["_time"] = "not-a-timestamp"
	if err := db.WriteStrict(t.Context(), timeTenant, raw); err != nil {
		t.Fatal(err)
	}
	if err := db.WriteStrict(t.Context(), logdata.Tenant{Account: 8}, timeRows(0, 11)); err != nil {
		t.Fatal(err)
	}

	const hourly = "* | math floor(_time/1h)%24 as slot | stats by (app,slot) count() n"
	for _, req := range []search.Request{
		{Query: hourly},
		{Query: hourly + " | sort (slot,app)"},
		{Query: hourly, Limit: 4, Offset: 2},
		{Query: "slot:=shadowed | math ceil(_time/5m) slot | by (slot, app) count()"},
		{Query: "{app=~\"alpha|beta\"} status:=error | eval floor(_time/47m)%7 slot | by (slot,app) count(*) n, rate() r, count_empty(*) e"},
		{Query: "status:=success | math (_time % 90s) / 1s slot | by (slot,sparse) count() n"},
		{Query: "* | math 1/(_time-_time) slot | by (slot) count() n"},
		{Query: "* | math _time*0 slot | by (slot) count() n"},
		{Query: "* | math round(_time,1h) tick | stats by (tick,missing) count() n"},
		{Query: "* | math floor(_time/30m) slot | by (event.id, slot) count()"},
		{Query: "* | math _time/1s slot | by (slot) count() n", Start: -123, End: 123},
		{Query: "* | by (_time:7m offset -75s,app) count() n,rate() r"},
		{Query: "app:=alpha | by (sparse,_time:1h offset 7m) count() n"},
		{Query: "* | by (_time:month offset 2h) count() n"},
		{Query: "* | by (_time:year,missing) count(*) n"},
		{Query: "* | by (_time:week, _stream_id) count(*) n"},
		{Query: "* | by (_time,event.id) count() n"},
		{Query: "* | stats by (app) count(),rate()", Step: 12 * time.Minute, BucketOffset: -5 * time.Minute},
		{Query: "* | by (_time:90s) rate()", Start: -int64(time.Hour), End: int64(30 * time.Minute)},
		{Query: "app:=absent | by (_time:minute) count()"},
		// Preserve the planner's policy and request gates.
		{Query: hourly, Policy: []string{"status:=error"}, Hidden: []string{"app"}},
		{Query: hourly, Extra: []string{"status:=error"}},
		{Query: hourly, ExtraStream: []string{`{"app":"alpha"}`}},
		{Query: hourly, Hidden: []string{"app", "_time"}},
		{Query: hourly, DefaultParallelReaders: 2},
		{Query: "options(time_offset=12m) " + hourly},
		{Query: hourly, MaxBytes: 4 << 20},
		{Query: hourly, Step: 15 * time.Minute},
	} {
		req.Now = now
		assertTimeQuery(t, db, req)
	}
}

func TestTimeColumnsEligibility(t *testing.T) {
	env := ql.Env{Compile: func(string) (ql.Filter, error) {
		return ql.Filter{Match: func(ql.Row) bool { return true }}, nil
	}}
	first, err := transform.Compile("math floor(_time/15m) slot", env)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		query           string
		direct, derived bool
	}{
		{"by (_time:19m) count()", true, false},
		{"by (app, _time:hour) rate()", true, false},
		{"by (_time:1m, app) count(), count_empty(*)", true, false},
		{"by (_time:5s, app:3) count()", false, false},
		{"by (_time:1m) count(app)", false, false},
		{"by (_time:1m) count(event*)", false, false},
		{"by (_time:1m) count() if (app:=error)", false, false},
		{"by (_time:1m) count_uniq(app)", false, false},
		{"by (_time:1m) sum(app)", false, false},
		{"by (slot,app) count()", false, true},
		{"by (slot,app) count_empty(*),rate()", false, true},
		{"by (slot,app) count(app)", false, false},
		{"by (slot:5,app) count()", false, false},
		{"by (slot,app:5) count()", false, false},
		{"by (slot,app) count() if (app:=error)", false, false},
		{"by (slot,app,region) count()", false, false},
		{"by (region,app) count()", false, false},
		{"running_stats by (slot) count()", false, false},
	} {
		next, err := aggregate.Compile(tc.query, env)
		if err != nil {
			t.Fatal(tc.query, err)
		}
		if (next.ConsumeColumns != nil) != tc.direct {
			t.Errorf("unexpected minute reduction for %q", tc.query)
		}
		stage := first
		aggregate.BindTimeColumns(&stage, next)
		if (stage.ConsumeColumns != nil) != tc.derived || stage.Counts != nil || stage.Needs != nil {
			t.Errorf("unexpected derived reduction for %q", tc.query)
		}
	}
}

func TestTimeColumnLimits(t *testing.T) {
	db := timeStore(t, time.Unix(0, 0))
	if err := db.WriteStrict(t.Context(), timeTenant, timeRows(1, 200)); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ query, part string }{
		{"* | stats by (_time:minute) count()", "budget"},
		{"* | math floor(_time/1m) slot | by (slot) count()", "output size limit"},
	} {
		for _, src := range []search.Source{db, timeRowsOnly{db}} {
			req := search.Request{Tenant: timeTenant, Query: tc.query, MaxBytes: 2048}
			p, err := search.Compile(t.Context(), src, req)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := p.Collect(); err == nil || !strings.Contains(err.Error(), tc.part) {
				t.Fatalf("%s ignored budget: %v", tc.query, err)
			}
			req.MaxBytes = 0
			ctx, cancel := context.WithCancel(t.Context())
			p, err = search.Compile(ctx, src, req)
			cancel()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := p.Collect(); !errors.Is(err, context.Canceled) {
				t.Fatalf("ignored cancellation: %v", err)
			}
		}
	}
	rows := timeRows(1, 1)
	for len(rows[0].Fields) < 4096 {
		rows[0].Fields[fmt.Sprintf("optional%d", len(rows[0].Fields))] = "x"
	}
	if err := db.WriteStrict(t.Context(), timeTenant, rows); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		p, err := search.Compile(t.Context(), db, search.Request{Tenant: timeTenant, Query: "* | math floor(_time/5m) fresh | by (fresh) count()"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = p.Collect(); err == nil || !strings.Contains(err.Error(), "output size limit") {
			t.Fatalf("ignored field limit: %v", err)
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestTimeColumnProjection(t *testing.T) {
	const n = 1024
	base := time.Date(2024, 2, 29, 1, 0, 0, 0, time.UTC)
	db := timeStore(t, base)
	if err := db.WriteStrict(t.Context(), timeTenant, timeRows(base.UnixNano(), n)); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		query   string
		columns uint64
	}{
		{"* | stats by (_time:10m) rate()", 1},
		{"* | math floor(_time/1h)%24 hour | by (app,hour) count()", 2},
		{"status:=error | eval floor(_time/90s) bin | by (app,bin) count()", 3},
	} {
		req := search.Request{Query: tc.query, MaxBytes: 32 << 20}
		assertTimeQuery(t, db, req)
		_, p := timeQuery(t, db, req)
		if p.Stats.ValuesRead == 0 || p.Stats.ValuesRead > tc.columns*n {
			t.Fatalf("%q read %d cells, expected at most %d", tc.query, p.Stats.ValuesRead, tc.columns*n)
		}
	}
}

func BenchmarkTimeColumns(b *testing.B) {
	const n = 4096
	base := time.Date(2024, 2, 29, 1, 0, 0, 0, time.UTC)
	db := timeStore(b, base)
	if err := db.WriteStrict(b.Context(), timeTenant, timeRows(base.UnixNano(), n)); err != nil {
		b.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		b.Fatal(err)
	}
	for _, tc := range []struct{ name, query string }{
		{"math", "status:=success | math floor(_time/30m)%48 tick | stats by (app,tick) count() hits | sort (tick,app)"},
		{"minute", "* | stats by (_time:1m) count() hits"},
		{"rate", "* | stats by (_time:15m offset -5m,app) rate() r"},
	} {
		req := search.Request{Query: tc.query}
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
					b.Fatal("different results")
				}
				b.ReportMetric(n, "input-rows/op")
			})
		}
	}
}

func TestOrderedCountsBoundaries(t *testing.T) {
	db := timeStore(t, time.Unix(0, 0).UTC())
	const minute = int64(time.Minute)
	for j, n := range []int{4101, 515} {
		rows := timeRows(0, n)
		for i := range rows {
			// Cover ties on both sides of the epoch, one-nanosecond
			// boundary crossings, partial selections and short final runs.
			ns := int64((i*191+j*37)%41-20)*minute + int64(i%3-1)
			if i%9 == 0 {
				ns = minute + 1
			}
			rows[i].Time = ns
			rows[i].Fields["_time"] = logdata.FormatTime(ns)
		}
		if err := db.WriteStrict(t.Context(), timeTenant, rows); err != nil {
			t.Fatal(err)
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	for _, key := range []string{"1m", "1ns", "130s offset -73s", "15m offset 14m", "5s offset 2s", "1h"} {
		for _, filter := range []string{"*", "status:=success", "status:=error app:=alpha", "event.id:=47"} {
			req := search.Request{Query: filter + " | stats by (_time:" + key + ") count() hits, rate() speed, count_empty(*) z", MaxBytes: 32 << 20}
			assertTimeQuery(t, db, req)
			req.Start, req.End = -11*minute+1, 9*minute-1
			assertTimeQuery(t, db, req)
		}
	}
}

func TestOrderedCountsUseBounds(t *testing.T) {
	now := time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)
	db := timeStore(t, now)
	rows := timeRows(now.UnixNano(), 1951)
	for i := range rows {
		ns := now.UnixNano() + int64(i)*int64(time.Millisecond)
		rows[i].Time = ns
		rows[i].Fields["_time"] = logdata.FormatTime(ns)
	}
	if err := db.WriteStrict(t.Context(), timeTenant, rows); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	for _, filter := range []string{"*", "app:=alpha"} {
		req := search.Request{Query: filter + " | by (_time:1m) count() hits", MaxBytes: 32 << 20}
		assertTimeQuery(t, db, req)
		_, p := timeQuery(t, db, req)
		want := uint64(0)
		if filter != "*" {
			want = uint64(len(rows))
		}
		if p.Stats.ValuesRead > want {
			t.Fatalf("%q read %d cells, expected at most %d", filter, p.Stats.ValuesRead, want)
		}
	}
}
