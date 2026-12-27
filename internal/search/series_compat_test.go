package search

import (
	"encoding/json"
	"math"
	"net/url"
	"strings"
	"testing"
)

func TestSeriesWindows(t *testing.T) {
	f := setup(t)
	const groups = "* | stats by (app) count() n | "
	v := url.Values{"start": {"2026-06-01T12Z"}, "end": {"2026-06-01T12:02Z"}, "step": {"1m"}}
	v.Set("query", groups+"rename app as service | running_stats by (service) sum(n) cumulative, last(n) offset 1 prev | fields _time,service,cumulative,prev")
	w := f.request(t, "stats_query_range", v)
	var result struct {
		Data struct{ Result []seriesResult }
	}
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &result) != nil || len(result.Data.Result) != 4 {
		t.Fatalf("windows: %d %s", w.Code, w.Body)
	}
	want := map[string]string{
		"cart/cumulative": "3,4", "cart/prev": ",3",
		"mail/cumulative": "1,2", "mail/prev": ",1",
	}
	for _, s := range result.Data.Result {
		key := s.Metric["service"] + "/" + s.Metric["__name__"]
		if len(s.Values) != 2 || s.Values[0][1].(string)+","+s.Values[1][1].(string) != want[key] {
			t.Fatalf("unexpected %s: %s", key, w.Body)
		}
		delete(want, key)
	}
	for _, q := range []string{
		groups + "running_stats sum(n) total",
		groups + "rename app as service | running_stats by (app) sum(n) total",
		groups + "total_stats by (n) sum(n) total",
		groups + "running_stats by (app:10) sum(n) total",
	} {
		v.Set("query", q)
		for _, api := range []string{"stats_query", "stats_query_range"} {
			if w := f.request(t, api, v); w.Code != 422 {
				t.Errorf("%s accepted %s: %s", api, q, w.Body)
			}
		}
		if w := f.request(t, "query", v); w.Code != 200 {
			t.Errorf("series partition rule applied to raw query %s: %s", q, w.Body)
		}
	}
}

func TestSeriesTimestamps(t *testing.T) {
	for ns, want := range map[sampleTime]string{
		0: "0", 1: "0.000000001", -1: "-0.000000001", -1250000000: "-1.25",
		math.MinInt64: "-9223372036.854775808", math.MaxInt64: "9223372036.854775807",
	} {
		if got, err := json.Marshal(ns); err != nil || string(got) != want {
			t.Errorf("%d: %s, %v", ns, got, err)
		}
	}
	f := setup(t)
	v := url.Values{"query": {"* | stats count() n | running_stats sum(n) total | fields _time,total"},
		"start": {"2026-06-01T14+02:00"}, "end": {"2026-06-01T12:00:00.000000003Z"}, "step": {"1ns"}}
	w := f.request(t, "stats_query_range", v)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `[[1780315200.000000001,"1"],[1780315200.000000002,"2"]]`) {
		t.Fatalf("adjacent buckets: %d %s", w.Code, w.Body)
	}
	v = url.Values{"query": {"_time:1d | stats count() n | math now()/1s clock"}, "time": {"2026-06-02Z"}}
	w = f.request(t, "stats_query", v)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `[1780358400,"1780315320"]`) || !strings.Contains(w.Body.String(), `[1780358400,"6"]`) {
		t.Fatalf("evaluation and wall clocks: %d %s", w.Code, w.Body)
	}
	for _, bad := range []string{"2026-02-29Z", "2026-13", "2263Z", "1600", "2026-06-01T25Z"} {
		v.Set("time", bad)
		if w := f.request(t, "stats_query", v); w.Code != 422 {
			t.Errorf("accepted invalid timestamp %q: %s", bad, w.Body)
		}
	}
}

func TestChartTimeWrites(t *testing.T) {
	f := setup(t)
	v := url.Values{"start": {"-2m"}, "end": {"now"}, "step": {"1m"}}
	for _, pipe := range []string{
		"math _time+1h _time", "copy a* as _t*", "rename app as _time",
		`format if (app:=absent) "bad" as _time`, "unroll _time", "extract \"<_time>\"",
		"unpack_json from payload fields (time) result_prefix _",
	} {
		v.Set("query", "* | "+pipe+" | filter level:=error | stats count() n")
		if w := f.request(t, "stats_query_range", v); w.Code != 422 {
			t.Errorf("accepted %s: %d %s", pipe, w.Code, w.Body)
		}
		if w := f.request(t, "hits", v); w.Code != 200 || !strings.Contains(w.Body.String(), `"values":[4,2]`) {
			t.Errorf("hits ran past %s: %d %s", pipe, w.Code, w.Body)
		}
	}
}
