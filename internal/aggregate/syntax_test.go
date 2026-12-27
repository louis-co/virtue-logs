package aggregate

import (
	"context"
	"github.com/louis-co/open-vlogs/internal/ql"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestRecognizesAndDependencies(t *testing.T) {
	for _, q := range []string{"count(*)", "COUNT ()", "by (level) rate() r", "(level) sum(ms)", "stats count()", "running_stats count()", "total_stats first(id)"} {
		if !Recognizes(q) {
			t.Errorf("not recognized %q", q)
		}
	}
	for _, q := range []string{"", "count", "count:1", "(app:=cart)", "(a or b) and c", "by(field)", "first(value)", "last(x)", "statsx count()", "sort by (x)", "stats:foo"} {
		if Recognizes(q) {
			t.Errorf("false match %q", q)
		}
	}
	cases := []struct {
		q     string
		needs []string
	}{
		{"count(), rate()", []string{"_time"}},
		{"count_empty(ms),count(ms),rate()", []string{"ms"}},
		{"stats by(app) field_max(ms,id),json_values(id) sort by(level)", []string{"app", "id", "level", "ms"}},
		{"stats row_max(ms)", nil},
		{"stats count(foo*)", nil},
		{"stats row_any()", nil},
		{"stats json_values()", nil},
		{"stats sum(*)", nil},
		{"stats values(m*)", nil},
		{"stats row_any(id)", []string{"id"}},
	}
	for _, tc := range cases {
		s := stage(t, tc.q, ql.Env{})
		if !slices.Equal(s.Needs, tc.needs) || (s.Needs == nil) != (tc.needs == nil) || !s.DropsTime {
			t.Errorf("%s: needs %v, DropsTime %v", tc.q, s.Needs, s.DropsTime)
		}
	}
	s := stage(t, "stats count() if (expensive) x", ql.Env{Compile: func(string) (ql.Filter, error) { return ql.Filter{Match: func(ql.Row) bool { return true }}, nil }})
	if s.Needs != nil {
		t.Error("filter with unknown dependencies must keep all fields")
	}
}

func TestInvalidSyntax(t *testing.T) {
	for _, q := range []string{
		"", "stats", "stats by", "stats by ()", "stats (app)", "stats by (*) count()", "stats by (app) count() app",
		"stats by (_time:0) count()", "stats by (_time:1m offset) count()", "stats by (ms:-1) count()",
		"stats by (dur:1.2.3s) count()", "stats by (app:ticks) count()", "stats by (ip:/33) count()",
		"stats by (ip:/-1) count()", "stats by (ms:1:2) count()", "stats by (app] count()",
		"stats any()", "stats histogram(abc*)", "stats count_uniq()", "stats count_uniq_hash(foo*)",
		"stats count_uniq(id) limit -1", "stats count_uniq(id) limit 2_", "stats count_uniq(id) limit 1__2",
		"stats values(id) limit 18446744073709551616", "stats count(,id)", "stats count(a,,b)",
		"stats count() as", "stats count() x y", "stats count() x,count() as x", "stats count(),", "stats foo()",
		"stats min() trailing text", "stats min('a)", "stats avg((x)", "stats sum(a)x,avg(a)x",
		"stats quantile()", "stats quantile(NaN,ms)", "stats quantile(2,ms)", "stats quantile(-0.5,ms)",
		"stats quantile(0.,ms)", "stats quantile(.5,ms)", "stats quantile(5e-1,ms)", "stats rate(ms)",
		"stats row_min()", "stats field_max(ms)", "stats row_max(m*)", "stats field_min(ms,id,app)",
		"stats json_values(id) sort by ()", "stats json_values(id) sort by (id x)", "stats json_values(id) limit 1 sort by (app)",
		"stats sum(ms) if (oops) fail", "stats count() switch ()", "stats count() switch (default a, default b)",
		"stats count() switch (case (id:=A))", "stats count() switch (unknown (id:=A) x)",
		"stats count() switch (default x) y", "stats count() switch (default x, case(id:=A) x)",
		"running_stats median(ms)", "total_stats first()", "running_stats last(ms) offset -1", "total_stats count() if (id:=A) x",
		strings.Repeat("x", maxQueryBytes+1), "stats " + strings.Repeat("(", 129) + "id" + strings.Repeat(")", 129) + " count()",
		"stats sum(" + strings.Repeat("x,", maxExpressions) + "x)",
	} {
		if _, err := Compile(q, ql.Env{Compile: exact}); err == nil {
			t.Errorf("accepted %q", q)
		}
	}
	if _, err := Compile("stats count() if (a:=b)", ql.Env{}); err == nil {
		t.Error("missing predicate compiler")
	}
	if _, err := Compile("stats count() if (a:=b)", ql.Env{Compile: func(string) (ql.Filter, error) { return ql.Filter{}, nil }}); err == nil {
		t.Error("nil predicate")
	}
}

func TestQuotedNamesAndNormalization(t *testing.T) {
	q := "stats by (\"service.name\", 'node:zone') count() as `# results`, sum(\"request.ms\") as 'total, ms', count_uniq(trace) limit 1_000, quantile(0.900, \"request.ms\") # end"
	s := stage(t, q, ql.Env{})
	rows := []ql.Row{{Fields: map[string]string{"service.name": "payment", "node:zone": "eu-1", "request.ms": "58", "trace": "1"}}}
	got := execute(t, s, rows)
	checkFields(t, got[0], map[string]string{"service.name": "payment", "node:zone": "eu-1", "# results": "1", "total, ms": "58", "count_uniq(trace) limit 1000": "1", `quantile(0.900, "request.ms")`: "58"})
}

func TestCalendarAndDurationBuckets(t *testing.T) {
	for _, tc := range []struct{ bucket, input, want string }{
		{"month", "2024-02-29T23:59:59.999999999Z", "2024-02-01T00:00:00Z"},
		{"month offset 2h", "2024-02-29T23:59:59Z", "2024-02-29T22:00:00Z"},
		{"year offset -6h", "2026-01-01T00:00:00Z", "2025-01-01T06:00:00Z"},
		{"week", "2026-06-03T13:15:16Z", "2026-06-01T00:00:00Z"},
		{"1w", "2026-06-03T13:15:16Z", "2026-05-28T00:00:00Z"},
		{"day offset 5h30m", "2026-06-03T13:15:16Z", "2026-06-02T18:30:00Z"},
		{"1s", "1969-12-31T23:59:59.999999999Z", "1969-12-31T23:59:59Z"},
		{"1ms", "2026-01-01T00:00:00.001999999Z", "2026-01-01T00:00:00.001Z"},
		{"10KB", "39999", "30000"}, {"10KiB", "39999", "30720"}, {"10", "-0.1", "-10"}, {"10 offset 2", "5", "-2"},
		{"0.1", "0.3", "0.3"}, {"0.1", "0.398", "0.3"}, {"10", "0009", "0009"}, {"1", "123_456", "123456"}, {"1", "1e3", "1e3"},
		{"10ms", "12m", "12m"}, {"1ms", "350µs", "0"}, {"1µs", "350µs", "350µs"}, {"1ns", "2500ns", "2µs500ns"},
		{"1ms", "1h7s", "1h7s"}, {"1ms", "25h", "1d1h"}, {"1ns", "-15s1ns", "-15.000000001s"},
		{"1ns", "1d1.5s", "1d1.5s"}, {"1ns", "1y", "52w1d"}, {"1ns", "2m1500ms", "2m1.5s"},
		{"/24", "192.0.2.253", "192.0.2.0"}, {"/24", "::1", "::1"}, {"/24", "garbage", "garbage"},
	} {
		k := groupKey{name: "v"}
		if err := k.parseWidth(tc.bucket); err != nil {
			t.Fatalf("%s: %v", tc.bucket, err)
		}
		if got := k.value(tc.input); got != tc.want {
			t.Errorf("%s:%s = %q, want %q", tc.input, tc.bucket, got, tc.want)
		}
	}
}

func TestHistogramBoundaries(t *testing.T) {
	for _, tc := range []struct {
		value float64
		want  string
	}{
		{0, "0...1.000e-09"}, {1e-10, "0...1.000e-09"}, {1e-9, "1.000e-09...1.136e-09"},
		{1e-8, "8.799e-09...1.000e-08"}, {1, "8.799e-01...1.000e+00"}, {10, "8.799e+00...1.000e+01"},
		{1.136, "1.000e+00...1.136e+00"}, {1.137, "1.136e+00...1.292e+00"}, {math.Inf(1), "1.000e+18...+Inf"},
	} {
		if got := binLabel(histogramBin(tc.value)); got != tc.want {
			t.Errorf("bin %g: %q, want %q", tc.value, got, tc.want)
		}
	}
	rows := []ql.Row{}
	for _, v := range []string{"-1", "-Inf", "NaN", "no value", "0", "1e-10", "1KB"} {
		rows = append(rows, ql.Row{Fields: map[string]string{"v": v}})
	}
	got := execute(t, stage(t, "histogram(v) h", ql.Env{}), rows)
	checkFields(t, got[0], map[string]string{"h": `[{"vmrange":"0...1.000e-09","hits":2},{"vmrange":"8.799e+02...1.000e+03","hits":1}]`})
}

func TestOverlappingSelectorsAndSparseRanks(t *testing.T) {
	rows := []ql.Row{
		{Fields: map[string]string{"foo.a": "1", "foo.b": "10", "id": "a"}},
		{Fields: map[string]string{"foo.a": "2", "id": "b"}},
		{Fields: map[string]string{"foo.b": "12", "id": "c"}},
		{Fields: map[string]string{"id": "d"}},
	}
	s := stage(t, `stats values(foo*) cells, median(foo*) mid, min(foo*) lo, max(foo*) hi, count(foo*) present, count_empty(foo*) missing, avg(foo*) avg, sum(foo*,foo.a,foo*) total, sum_len(foo.a,foo.a) len`, ql.Env{})
	got := execute(t, s, rows)
	checkFields(t, got[0], map[string]string{"cells": `["1","2","","","10","","12",""]`, "mid": "1", "hi": "12", "present": "3", "missing": "1", "avg": "6.25", "total": "25", "len": "2"})
	s = stage(t, `stats by(id) values(foo*) cells, min(foo*) lo, median(foo*) mid`, ql.Env{})
	got = execute(t, s, rows)
	checkFields(t, got[1], map[string]string{"id": "b", "cells": `["2",""]`, "mid": "2"})
	checkFields(t, got[2], map[string]string{"id": "c", "cells": `["","12"]`, "mid": "12"})
	checkFields(t, got[3], map[string]string{"id": "d", "cells": `["",""]`})
}

func TestDistinctTuplesAndEscaping(t *testing.T) {
	rows := []ql.Row{}
	for _, pair := range [][2]string{{"a\x00b", "c"}, {"a", "b\x00c"}, {"a", "b\x00c"}, {"a\x00b", ""}, {"", "c"}, {"", ""}} {
		rows = append(rows, ql.Row{Fields: map[string]string{"a": pair[0], "b": pair[1]}})
	}
	got := execute(t, stage(t, "stats count_uniq(a,b) exact,count_uniq_hash(a,b) hashed", ql.Env{}), rows)
	checkFields(t, got[0], map[string]string{"exact": "4", "hashed": "4"})
	if groups := execute(t, stage(t, "stats by(a,b) count()", ql.Env{}), rows); len(groups) != 5 {
		t.Fatal(groups)
	}
}

func FuzzAggregateSyntax(f *testing.F) {
	for _, q := range []string{"stats by (_time:1m offset 30s, host) count() n, sum(bytes) s", "stats count() if (a:=b)", "stats values(x*) limit 3", "stats quantile(0.99,d)", "total_stats last(n) offset 2", "stats count() switch(case(a:=b) ab, default c)", "stats by (']') count() x", "stats count('foo]')", "stats by (x] count()", "stats by (x:0) count()"} {
		f.Add(q)
	}
	f.Fuzz(func(t *testing.T, q string) {
		if len(q) > 8192 {
			return
		}
		Recognizes(q)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		s, err := Compile(q, ql.Env{Context: ctx, Compile: exact, MaxBytes: 1 << 20})
		if err != nil {
			return
		}
		for i := range 4 {
			_, err = s.Apply([]ql.Row{{Time: int64(i), Fields: map[string]string{"n": strconv.Itoa(i), "x.y": "1", "a": "b"}}})
			if err != nil {
				return
			}
		}
		_, _ = s.Finish()
	})
}
