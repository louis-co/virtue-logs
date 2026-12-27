package search

import (
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestQueryTimeRangeWithoutStorage(t *testing.T) {
	// With no Source, attempts to collect even a nested query will fail.
	s := &Server{Now: func() time.Time { return fixed }}
	f := &fixture{mux: http.NewServeMux(), srv: s}
	s.Register(f.mux)
	const minTime = "1677-09-21T00:12:43.145224192Z"
	const maxTime = "2262-04-11T23:47:16.854775807Z"
	const epoch = "1970-01-01T00:00:00Z"
	for _, tc := range []struct {
		query, start, end, wantStart, wantEnd string
		filter                                bool
	}{
		{"*", "", "", minTime, maxTime, false},
		{"*", "0", "0.0", epoch, epoch, false},
		{"*", "-1.000000001", "-0.5", "2026-06-01T12:01:58.999999999Z", "2026-06-01T12:01:59.5Z", false},
		{"*", "1969-12-31T23:59:59Z", epoch, "1969-12-31T23:59:59Z", epoch, false},
		{"_time:day_range[08:00,12:00)", "", "now", minTime, "2026-06-01T12:02:00Z", false},
		{"_time:[1970-01-01T00:00:00Z,1970-01-01T00:00:00.000000001Z)", "-1h", "now", epoch, epoch, true},
		{"_time:<1970-01-01T00:00:00Z", "", "", minTime, "1969-12-31T23:59:59.999999999Z", true},
		{"_time:1m offset 30s", "", "", "2026-06-01T12:00:30Z", "2026-06-01T12:01:29.999999999Z", true},
		{"options(time_offset=30s) _time:1m", "", "", "2026-06-01T12:00:30Z", "2026-06-01T12:01:29.999999999Z", true},
		{"trace:in(_time:1m | fields trace) | join by (app) (* | fields app)", "", "", minTime, maxTime, false},
		{"* | filter _time:>=now-1m | filter _time:<now-30s", "", "", "2026-06-01T12:01:00Z", "2026-06-01T12:01:29.999999999Z", true},
		{"* | sort by (_time) | filter _time:1m", "", "", minTime, maxTime, false},
	} {
		t.Run(tc.query, func(t *testing.T) {
			v := url.Values{"query": {tc.query}, "start": {tc.start}, "end": {tc.end}, "step": {"1d"}}
			w := f.request(t, "query_time_range", v)
			var r struct {
				Start, End    string
				HasTimeFilter bool
			}
			if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &r) != nil || r.Start != tc.wantStart || r.End != tc.wantEnd || r.HasTimeFilter != tc.filter {
				t.Fatalf("%+v: %d %s", tc, w.Code, w.Body)
			}
		})
	}
	for _, v := range []url.Values{
		{"query": {"* | unknown"}},
		{"query": {"*"}, "start": {"-10000000000"}},
		{"query": {"*"}, "end": {"now+280y"}},
		{"query": {"trace:in(* | badpipe | fields trace)"}},
	} {
		if w := f.request(t, "query_time_range", v); w.Code != 400 {
			t.Errorf("%v: %d %s", v, w.Code, w.Body)
		}
	}
}

func TestHTTPBucketAlignmentAndBudget(t *testing.T) {
	for _, tc := range []struct {
		start, end         int64
		offset             string
		wantStart, wantEnd int64
	}{
		{0, 0, "3ns", 0, 0},
		{22, 39, "2ns", 18, 48},
		{-39, -21, "-2ns", -48, -18},
		{13, 43, "-3ns", 13, 43},
	} {
		r := Request{Start: tc.start, End: tc.end}
		err := alignTimeBounds(&r, "hits", url.Values{"offset": {tc.offset}, "step": {"10ns"}})
		if err != nil || r.Start != tc.wantStart || r.End != tc.wantEnd {
			t.Errorf("alignment %+v: [%d,%d) err=%v", tc, r.Start, r.End, err)
		}
	}
	for _, r := range []Request{{Start: math.MinInt64}, {End: math.MaxInt64}} {
		if err := alignTimeBounds(&r, "hits", url.Values{"step": {"10ns"}}); err == nil {
			t.Fatalf("accepted overflow %+v", r)
		}
	}
	for _, r := range []Request{
		{Query: "options(time_offset=1s) *", Start: math.MinInt64 + 1},
		{Query: "options(time_offset=-1s) *", End: math.MaxInt64 - 1},
		{Query: "options(time_offset=1s) *", Start: int64(time.Second)},
	} {
		if _, err := Compile(t.Context(), nil, r); err == nil {
			t.Errorf("shift turned a required bound into an open or wrapped bound: %+v", r)
		}
	}
	f := setup(t)
	f.srv.MaxTimeRange = time.Minute
	for _, ep := range []string{"query", "hits", "field_names", "stats_query", "stats_query_range"} {
		q := "*"
		if strings.HasPrefix(ep, "stats_") {
			q += " | stats count() n"
		}
		v := url.Values{"query": {q}, "start": {"2026-06-01T12:00:01Z"}, "end": {"2026-06-01T12:00:12Z"}, "step": {"1h"}}
		w := f.request(t, ep, v)
		if w.Code < 400 || !strings.Contains(w.Body.String(), "maximum time range") {
			t.Errorf("%s widened time budget: %d %s", ep, w.Code, w.Body)
		}
		v.Set("step", "30s")
		if w = f.request(t, ep, v); w.Code != 200 {
			t.Errorf("%s rejected bounded request: %d %s", ep, w.Code, w.Body)
		}
	}
	v := url.Values{"query": {"trace:in(options(ignore_global_time_filter=true) * | fields trace)"}, "start": {"-30s"}, "end": {"now"}, "step": {"30s"}}
	if w := f.request(t, "query", v); w.Code != 400 || !strings.Contains(w.Body.String(), "maximum time range") {
		t.Fatalf("nested query bypassed budget: %d %s", w.Code, w.Body)
	}
}

func TestContextAuthorizationsAndBounds(t *testing.T) {
	f := setup(t)
	const q = "payment | stream_context before 1 after 1"
	v := url.Values{"query": {q}, "start": {"2026-06-01T12:00:00.000000002Z"}, "end": {"2026-06-01T12:00:00.000000003Z"}}
	check := func(policy Policy, n int, prohibited ...string) {
		t.Helper()
		r := httptest.NewRequest("GET", "/select/logsql/query?"+v.Encode(), nil)
		customer.SetHeaders(r.Header)
		w := httptest.NewRecorder()
		f.mux.ServeHTTP(w, r.WithContext(WithPolicy(r.Context(), policy)))
		body := w.Body.String()
		if w.Code != 200 || len(lines(body)) != n || !strings.Contains(body, "payment") {
			t.Fatalf("context response: %d %s", w.Code, body)
		}
		for _, s := range prohibited {
			if strings.Contains(body, s) {
				t.Errorf("context leaked %s: %s", s, body)
			}
		}
	}
	check(Policy{}, 3, "another tenant")
	hide := []string{"secret", "password.*"}
	check(Policy{Filters: []string{"level:=error"}, Hidden: hide}, 2, "start order", "recovered", "private", "hidden")
	v.Add("extra_filters", "level:=error")
	check(Policy{Hidden: hide}, 2, "start order", "recovered", "private", "hidden")
	v.Del("extra_filters")
	f.srv.MaxTimeRange = time.Minute
	check(Policy{}, 1, "start order", "recovered")
}

func TestRangeRankingPerBucket(t *testing.T) {
	f := setup(t)
	const base = "* | stats by (app) count() n | "
	v := url.Values{"start": {"-2m"}, "end": {"now"}, "step": {"1m"}}
	for _, order := range []string{"sort by (n desc,app) limit 1", "sort by (n desc,app) | limit 1", "order by (n desc,app) | head 1"} {
		v.Set("query", base+order)
		w := f.request(t, "stats_query_range", v)
		var result struct {
			Data struct{ Result []seriesResult }
		}
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &result) != nil || len(result.Data.Result) != 1 {
			t.Fatalf("%s: %d %s", order, w.Code, w.Body)
		}
		s := result.Data.Result[0]
		if s.Metric["app"] != "cart" || len(s.Values) != 2 || s.Values[0][1] != "3" || s.Values[1][1] != "1" {
			t.Errorf("incorrect ranking: %s", w.Body)
		}
	}
	for _, tail := range []string{"limit 1", "offset 1", "sort by (app) | filter n:>1 | limit 2", "sample 2", "time_add 1s", "union rows({n:2})"} {
		v.Set("query", base+tail)
		if w := f.request(t, "stats_query_range", v); w.Code != 422 {
			t.Errorf("accepted %s: %d %s", tail, w.Code, w.Body)
		}
	}
}

func TestHTTPQueryParametersAndVisibility(t *testing.T) {
	f := setup(t)
	for _, key := range []string{"extra_filters", "extra_stream_filters"} {
		for _, value := range []string{`{"app":null}`, `{"app":[null]}`, `{"app":["cart",null]}`, `{"app":[]}`, `{"app":[],"zone":"eu"}`} {
			w := f.request(t, "query", url.Values{"query": {"*"}, key: {value}})
			if w.Code != 400 || strings.Contains(w.Body.String(), "order 81") {
				t.Errorf("%s=%s: %d %s", key, value, w.Code, w.Body)
			}
		}
	}
	w := f.request(t, "query", url.Values{"query": {"*"}, "sort_direction": {"asc"}})
	if w.Code != 400 {
		t.Fatalf("unbounded sort direction: %d %s", w.Code, w.Body)
	}
	if out := f.query(t, "* | fields _msg", "offset", "3"); len(lines(out)) != 6 {
		t.Fatalf("offset without a limit removed rows: %s", out)
	}
	out := f.query(t, "payment | fields app,_stream", "hidden_fields_filters", "app")
	if !strings.Contains(out, "zone") || strings.Contains(out, "app") || strings.Contains(out, "cart") {
		t.Fatalf("hidden stream label exposed: %s", out)
	}
}

func TestQueryTimeRangePinsRelativeFiltersAndExclusiveNanoseconds(t *testing.T) {
	f := setup(t)
	for _, tc := range []struct {
		input, begin, end string
		hasStart, hasEnd  bool
	}{
		{"_time:[2026-06-01T12:00:00.000000001Z,2026-06-01T12:00:00.000000002Z)", "2026-06-01T12:00:00.000000001Z", "2026-06-01T12:00:00.000000002Z", true, true},
		{"_time:1m offset 30s", "2026-06-01T12:00:30Z", "2026-06-01T12:01:30Z", true, true},
		{"_time:>=2026-06-01T12:00:00Z", "2026-06-01T12:00:00Z", "", true, false},
		{"_time:<2026-06-01T12:01:00Z", "", "2026-06-01T12:01:00Z", false, true},
		{"trace:in(_time:1m | fields trace)", "", "", false, false},
	} {
		w := f.request(t, "query_time_range", url.Values{"query": {tc.input}, "include_bounds": {"1"}})
		var got struct {
			Start, EndExclusive, EvaluationTime string
			HasStart, HasEnd                    bool
		}
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &got) != nil || got.HasStart != tc.hasStart || got.HasEnd != tc.hasEnd || got.EvaluationTime != fixed.Format(time.RFC3339Nano) || tc.hasStart && got.Start != tc.begin || got.EndExclusive != tc.end {
			t.Errorf("%s: %s", tc.input, w.Body.String())
		}
	}
	w := f.request(t, "query_time_range", url.Values{"query": {"*"}})
	if strings.Contains(w.Body.String(), "hasStart") || strings.Contains(w.Body.String(), "evaluationTime") {
		t.Fatal(w.Body.String())
	}
}
