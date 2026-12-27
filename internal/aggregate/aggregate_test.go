package aggregate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ql"
)

func fixture(t testing.TB) []ql.Row {
	t.Helper()
	data, err := os.ReadFile("testdata/logs.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	var rows []ql.Row
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var row ql.Row
		if err := json.Unmarshal([]byte(line), &row.Fields); err != nil {
			t.Fatal(err)
		}
		ts, err := time.Parse(time.RFC3339Nano, row.Fields["_time"])
		if err != nil {
			t.Fatal(err)
		}
		row.Time = ts.UnixNano()
		rows = append(rows, row)
	}
	return rows
}

// Production injects the complete filter compiler. A small predicate here
// isolates the stats parser from changes in other packages.
func exact(expr string) (ql.Filter, error) {
	k, v, ok := strings.Cut(expr, ":=")
	if !ok || k == "" {
		return ql.Filter{}, fmt.Errorf("bad test filter %q", expr)
	}
	v, err := ql.Unquote(v)
	if err != nil {
		return ql.Filter{}, err
	}
	return ql.Filter{Fields: []string{k}, Match: func(row ql.Row) bool { return row.Fields[k] == v }}, nil
}

func stage(t testing.TB, q string, env ql.Env) ql.Stage {
	t.Helper()
	if !Recognizes(q) {
		t.Fatalf("didn't recognize %q", q)
	}
	s, err := Compile(q, env)
	if err != nil {
		t.Fatalf("Compile(%q): %v", q, err)
	}
	return s
}

func execute(t testing.TB, s ql.Stage, rows []ql.Row) []ql.Row {
	t.Helper()
	// Split the input into uneven batches, with an empty batch at the end.
	for n := 1; ; n++ {
		batch := rows[:min(n, len(rows))]
		result, err := s.Apply(batch)
		if err != nil || len(result) > 0 {
			t.Fatalf("Apply returned %v, %v", result, err)
		}
		if len(batch) == 0 {
			break
		}
		rows = rows[len(batch):]
	}
	got, err := s.Finish()
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func runStats(t testing.TB, q string) []ql.Row {
	t.Helper()
	return execute(t, stage(t, q, ql.Env{Compile: exact}), fixture(t))
}

func checkFields(t testing.TB, row ql.Row, want map[string]string) {
	t.Helper()
	if !maps.Equal(row.Fields, want) {
		t.Errorf("got %#v, want %#v", row.Fields, want)
	}
}

func TestChartMetadataAndRange(t *testing.T) {
	q := `stats by (app, _time:5m) count() as rows, count() if (level:=error) failed, rate() per_s, quantile(0.95, ms) p95, histogram(ms) latency, row_max(ms,id) exemplar`
	s := stage(t, q, ql.Env{Compile: exact, Step: time.Minute})
	if s.DropsTime || !s.ChangesOrder || s.Name != "stats" ||
		!slices.Equal(s.Groups, []string{"_time", "app", "exemplar"}) ||
		!slices.Equal(s.Metrics, []string{"rows", "failed", "per_s", "p95", "latency"}) ||
		!slices.Equal(s.Histograms, []string{"latency"}) ||
		!slices.Equal(s.Columns, []string{"_time", "app", "rows", "failed", "per_s", "p95", "latency", "exemplar"}) ||
		!slices.Equal(s.Needs, []string{"_time", "app", "id", "level", "ms"}) {
		t.Fatalf("metadata: %+v", s)
	}
	rows := fixture(t)
	got := execute(t, s, rows[:5])
	if len(got) != 3 {
		t.Fatalf("groups %v", got)
	}
	for _, r := range got {
		if isoTime(r.Time) != r.Fields["_time"] {
			t.Fatal("time index differs from label")
		}
	}
	checkFields(t, got[0], map[string]string{
		"_time": "2026-06-01T12:00:00Z", "app": "cart", "rows": "3", "failed": "1", "per_s": "0.05", "p95": "210", "exemplar": `{"id":"B"}`,
		"latency": `[{"vmrange":"1.896e+02...2.154e+02","hits":1},{"vmrange":"4.642e+00...5.275e+00","hits":1},{"vmrange":"8.799e+00...1.000e+01","hits":1}]`,
	})
	if got[1].Fields["rows"] != "1" || got[2].Fields["_time"] != "2026-06-01T12:01:00Z" || got[2].Fields["exemplar"] != "{}" {
		t.Fatalf("mail groups: %v", got[1:])
	}
	shifted := execute(t, stage(t, "count() n", ql.Env{Step: time.Minute, Offset: 30 * time.Second}), rows)
	if len(shifted) != 3 || shifted[0].Fields["_time"] != "2026-06-01T11:59:30Z" || shifted[0].Fields["n"] != "3" {
		t.Fatal(shifted)
	}
}

func TestDocExamples(t *testing.T) {
	for _, q := range []string{"stats by (app) count() n, count() if (level:=error) failed, sum(ms) total", "stats (app) count() as n, count() if (level:=error) as failed, sum(ms) total", "(app) count() n, count() if(level:=error) failed, sum(ms) total", "by(app) count() n, count() if(level:=error) failed, sum(ms) total"} {
		got := runStats(t, q)
		if len(got) != 2 {
			t.Fatal(got)
		}
		checkFields(t, got[0], map[string]string{"app": "cart", "n": "4", "failed": "2", "total": "824"})
		checkFields(t, got[1], map[string]string{"app": "mail", "n": "2", "failed": "0", "total": "20"})
	}
	got := runStats(t, "stats count_empty(ms) absent, count_uniq(trace) traces, field_max(ms,id) slowest")
	checkFields(t, got[0], map[string]string{"absent": "1", "traces": "3", "slowest": "F"})
	got = runStats(t, `stats by (ip:/24) count() n`)
	if len(got) != 4 || got[0].Fields["ip"] != "192.0.2.0" || got[0].Fields["n"] != "3" {
		t.Fatal(got)
	}
}

func TestReductions(t *testing.T) {
	got := runStats(t, `count(), count(ms), count_empty(ms), count_empty(*), count_uniq(trace,app) pairs, count_uniq_hash(trace) hash, count_uniq(trace) limit 2 limited, min(ms), max(ms), min(id), max(id), avg(ms), sum(ms), median(ms), quantile(0.9,ms), sum_len(_msg), sum_len(dur), sum(dur), sum(size), stddev(ms) dev`)
	r := got[0]
	dev, err := strconv.ParseFloat(r.Fields["dev"], 64)
	if err != nil || math.Abs(dev-228.97108987817654) > 1e-10 {
		t.Fatal(r)
	}
	delete(r.Fields, "dev")
	checkFields(t, r, map[string]string{
		"count(*)": "6", "count(ms)": "5", "count_empty(ms)": "1", "count_empty(*)": "0", "pairs": "4", "hash": "3", "limited": "2",
		"max(ms)": "600", "min(id)": "A", "max(id)": "F", "avg(ms)": "168.8", "sum(ms)": "844", "median(ms)": "20", "quantile(0.9, ms)": "600",
		"sum_len(_msg)": "105", "sum_len(dur)": "19", "sum(dur)": "7921005350000", "sum(size)": "4116",
	})
	got = runStats(t, `stats count(unknown,ms) present, count_empty(unknown,ms) absent, count_uniq(unknown) unq, count_uniq_hash(unknown,missing) hashed, count_uniq(ms,id) both, sum(unknown) total, quantile(0,ms) first, quantile(1,ms) last`)
	checkFields(t, got[0], map[string]string{"present": "5", "absent": "1", "unq": "0", "hashed": "0", "both": "6", "total": "NaN", "last": "600"})
}

func TestRatesAndTimeBounds(t *testing.T) {
	rows := fixture(t)
	start := rows[0].Time
	env := ql.Env{Start: start, End: start + int64(2*time.Minute)}
	got := execute(t, stage(t, `stats rate() n, rate_sum(ms) s`, env), rows)
	checkFields(t, got[0], map[string]string{"n": "0.05", "s": "7.033333333333333"})
	got = execute(t, stage(t, `stats by (_time:30s) rate() n, rate_sum(ms) s`, env), rows)
	checkFields(t, got[0], map[string]string{"_time": "2026-06-01T12:00:00Z", "n": "0.1", "s": "7.833333333333333"})
}

func TestSelectorsAndCollections(t *testing.T) {
	got := runStats(t, `stats any(id) sample, field_min(ms,id) fastest, field_max(ms,id) slowest, row_any(id) first, row_min(ms, id) lo, row_max(ms, id) hi, row_max(missing, id) missing, values(ms) vals, uniq_values(ms) uniq, uniq_values(ms) limit 2 smallest, json_values(id, ms) sort by (ms desc) limit 2 slow, json_values(id) order by (level desc,ms asc) limit 3 ordered`)
	checkFields(t, got[0], map[string]string{
		"sample": "A", "fastest": "A", "slowest": "F", "first": `{"id":"A"}`, "lo": `{"id":"A"}`, "hi": `{"id":"F"}`, "missing": "{}",
		"vals": `["5","210","20","9","","600"]`, "uniq": `["5","9","20","210","600"]`, "smallest": `["5","9"]`,
		"slow":    `[{"id":"F","ms":"600"},{"id":"B","ms":"210"}]`,
		"ordered": `[{"id":"C"},{"id":"E"},{"id":"A"}]`,
	})
	got = runStats(t, `stats values(m*) vals, count(m*) hits, count_empty(m*) absent, sum(m*) total, json_values(m*) limit 2 objects`)
	checkFields(t, got[0], map[string]string{"vals": `["5","210","20","9","","600"]`, "hits": "5", "absent": "1", "total": "844", "objects": `[{"ms":"5"},{"ms":"210"}]`})
}

func TestRowLabelProjection(t *testing.T) {
	rows := []ql.Row{{Fields: map[string]string{"id": "k", "app": "worker", "ms": "45", "zone": "us"}}}
	t.Run("shared-input", func(t *testing.T) {
		q := "stats row_max(ms,id,app) hi, row_min(ms,zone,ms,app,id) lo, row_any(id,app) sample"
		got := execute(t, stage(t, q, ql.Env{}), rows)
		checkFields(t, got[0], map[string]string{
			"hi":     `{"id":"k","app":"worker"}`,
			"lo":     `{"id":"k","app":"worker","ms":"45","zone":"us"}`,
			"sample": `{"app":"worker","id":"k"}`,
		})
	})
	t.Run("stable-whole-row-and-wildcards", func(t *testing.T) {
		q := "stats row_max(ms) hi, row_min(ms,*) lo, row_any() sample, row_max(ms,zone,a*) partial, json_values(zone,app) objects"
		got := execute(t, stage(t, q, ql.Env{}), rows)
		const all = `{"app":"worker","id":"k","ms":"45","zone":"us"}`
		checkFields(t, got[0], map[string]string{
			"hi": all, "lo": all, "sample": all,
			"partial": `{"app":"worker","zone":"us"}`,
			"objects": `[{"app":"worker","zone":"us"}]`,
		})
	})
}

func TestConditionAndSwitch(t *testing.T) {
	q := `stats count() switch (case (level:=info) as info,if (app:=cart) cart,default other),
		sum(ms) if (level:=error) as failed, count() if (id:="a,b)") as "literal,alias", count() if (app:=mail)`
	s := stage(t, q, ql.Env{Compile: exact})
	if !slices.Equal(s.Needs, []string{"_stream", "app", "id", "level", "ms"}) {
		t.Fatal(s.Needs)
	}
	got := execute(t, s, fixture(t))
	checkFields(t, got[0], map[string]string{"info": "3", "cart": "4", "other": "1", "failed": "810", "literal,alias": "0", "count(*) if (app:=mail)": "2"})
}

func TestEmptyInput(t *testing.T) {
	got := execute(t, stage(t, `stats count(),count_empty(),sum(ms),avg(ms),stddev(ms),min(ms),max(ms),median(ms),sum_len(ms),rate(),rate_sum(ms),count_uniq(ms),values(ms),uniq_values(ms),json_values(id),histogram(ms),row_any(id),row_min(ms,id),row_max(ms,id),field_max(ms,id),any(ms)`, ql.Env{}), nil)
	if len(got) != 1 {
		t.Fatal(got)
	}
	checkFields(t, got[0], map[string]string{"count(*)": "0", "count_empty(*)": "0", "sum(ms)": "NaN", "avg(ms)": "NaN", "stddev(ms)": "NaN", "sum_len(ms)": "0", "rate()": "0", "rate_sum(ms)": "NaN", "count_uniq(ms)": "0", "values(ms)": "[]", "uniq_values(ms)": "[]", "json_values(id)": "[]", "histogram(ms)": "[]", "row_any(id)": "{}", "row_min(ms, id)": "{}", "row_max(ms, id)": "{}"})
	for _, q := range []string{"stats by(app) count()", "running_stats count()", "total_stats sum(ms)"} {
		if rows := execute(t, stage(t, q, ql.Env{}), nil); len(rows) != 0 {
			t.Fatalf("%s: %v", q, rows)
		}
	}
}

func TestWindowFunctions(t *testing.T) {
	rows := fixture(t)
	slices.Reverse(rows)
	q := `by (app) count() n, count(ms) measured, first(id) offset 1 second, last(ms) offset 1 prev, sum(ms) total, min(ms) lo, max(ms) hi`
	for _, kind := range []string{"running_stats", "total_stats"} {
		s := stage(t, kind+" "+q, ql.Env{})
		if s.DropsTime || !s.ChangesOrder || s.Needs != nil || s.Columns != nil {
			t.Fatalf("metadata %+v", s)
		}
		out := execute(t, s, rows)
		if len(out) != len(rows) {
			t.Fatal(out)
		}
		for i, row := range out {
			f := row.Fields
			if f["id"] != string("ABDFCE"[i]) {
				t.Fatalf("%d: %v", i, row)
			}
			check := func(n, measured, second, prev, total, lo, hi string) {
				t.Helper()
				if f["n"] != n || f["measured"] != measured || f["second"] != second || f["prev"] != prev || f["total"] != total || f["lo"] != lo || f["hi"] != hi {
					t.Errorf("%s: row %d: %v", kind, i, f)
				}
			}
			switch {
			case kind == "running_stats" && i == 0:
				check("1", "1", "", "", "5", "5", "5")
			case kind == "running_stats" && i == 1:
				check("2", "2", "B", "5", "215", "5", "210")
			case kind == "running_stats" && i == 2:
				check("3", "3", "B", "210", "224", "5", "210")
			case kind == "running_stats" && i == 4:
				check("1", "1", "", "", "20", "20", "20")
			case i < 4:
				check("4", "4", "B", "9", "824", "5", "600")
			default:
				check("2", "1", "E", "20", "20", "", "20")
			}
		}
	}
	for _, row := range rows {
		if row.Fields["n"] != "" {
			t.Fatal("mutated input")
		}
	}
}

func TestBudgetAndCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	s := stage(t, "stats by(id) count()", ql.Env{Context: ctx})
	cancel()
	if _, err := s.Apply(fixture(t)); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := s.Finish(); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := Compile("stats count()", ql.Env{Context: ctx}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	for _, q := range []string{"stats by(id) count()", "running_stats count()", "stats values(id)", "stats median(id)", "stats count_uniq(id)", "stats histogram(ms)", "stats json_values(id)", "stats uniq_values(id)"} {
		s := stage(t, q, ql.Env{MaxBytes: 890})
		if _, err := s.Apply(fixture(t)); err == nil || !strings.Contains(err.Error(), "budget") {
			t.Errorf("expected budget for %q, got %v", q, err)
		}
	}
	// Limits constrain retained cardinality even as the number of unique
	// inputs grows. The smallest values arrive at the end of this stream.
	s = stage(t, "stats count_uniq(id) limit 2 n, uniq_values(id) limit 2 ids, json_values(id) sort by (id) limit 2 rows", ql.Env{MaxBytes: 4096})
	for i := 10000; i > 0; i-- {
		if _, err := s.Apply([]ql.Row{{Fields: map[string]string{"id": strconv.Itoa(i)}}}); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.Finish()
	if err != nil {
		t.Fatal(err)
	}
	checkFields(t, got[0], map[string]string{"n": "2", "ids": `["1","2"]`, "rows": `[{"id":"1"},{"id":"2"}]`})
	if _, err := s.Apply(nil); err == nil {
		t.Fatal("accepted rows after Finish")
	}
	if _, err := s.Finish(); err == nil {
		t.Fatal("allowed second Finish")
	}
}
