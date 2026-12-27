package query_test

import (
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

func compareMathClock(t *testing.T, pair [2]server) {
	for _, s := range pair {
		// A historical evaluation time anchors the selector, not math now().
		p := probe{endpoint: "query", query: "_time:40s id:=b | math now() clock | fields clock", params: options("time", end)}
		before := time.Now().Add(-time.Millisecond)
		body := read(t, s, p.request(t, s), 200)
		after := time.Now().Add(time.Millisecond)
		var row struct{ Clock string }
		if err := json.Unmarshal(body, &row); err != nil {
			t.Fatalf("%s historical query: %q", s.label, body)
		}
		ns, err := strconv.ParseInt(row.Clock, 10, 64)
		if err != nil || ns < before.UnixNano() || ns > after.UnixNano() {
			t.Fatalf("%s math now() outside request interval: %s", s.label, body)
		}
	}
}

func compareSamplePrecision(t *testing.T, pair [2]server) {
	p := probe{endpoint: "stats_query_range", query: "* | stats count() n",
		params: options("step", "1ns", "end", "2026-06-01T12:00:00.000000003Z")}
	for i, s := range pair {
		// Compare decimal representations without rounding through float64.
		second := []string{"1780315200", "1780315200.000000001"}[i]
		want := `application/json {"data":{"result":[{"metric":{"__name__":"n"},"values":[[1780315200,"1"],[` + second + `,"1"]]}],"resultType":"matrix"},"status":"success"}`
		if got := p.observe(t, s); got != want {
			t.Errorf("%s adjacent points: %s", s.label, got)
		}
	}
}

// Keep known differences explicit. These checks fail if either backend
// changes behavior, including when an upstream change closes a gap.
func compareVisibility(t *testing.T, pair [2]server) {
	p := probe{endpoint: "query", query: "id:=c | stream_context before 1 after 1 | fields id",
		params: options("extra_filters", "level:=error"), ordered: true}
	for i, s := range pair {
		rows := []string{`{"id":"b"}
{"id":"c"}
{"id":"e"}`, `{"id":"c"}
{"id":"h"}`}[i]
		if got := p.observe(t, s); got != "application/stream+json "+rows {
			t.Errorf("%s context visibility: %s", s.label, got)
		}
	}
}

func compareHiddenLabels(t *testing.T, pair [2]server) {
	p := probe{endpoint: "query", query: "id:=b | fields app,zone,_stream", params: options("hidden_fields_filters", "app")}
	for i, s := range pair {
		label := []string{`{app="cart",zone="eu"}`, `{zone="eu"}`}[i]
		want := map[string]string{"zone": "eu", "_stream": label}
		if got := p.observe(t, s); got != "application/stream+json "+normalize(want) {
			t.Errorf("%s stream visibility: %s", s.label, got)
		}
	}
}

func compareProjectionTime(t *testing.T, pair [2]server) {
	p := probe{endpoint: "stats_query_range", query: "* | stats count() as n | fields n", params: options("step", "10s")}
	for i, s := range pair {
		b := read(t, s, p.request(t, s), 200)
		var r struct {
			Status string
			Data   struct {
				ResultType string
				Result     []struct {
					Metric map[string]string
					Values [][2]any
				}
			}
		}
		if err := json.Unmarshal(b, &r); err != nil || r.Status != "success" || r.Data.ResultType != "matrix" || len(r.Data.Result) != 1 {
			t.Fatalf("%s matrix: %s", s.label, b)
		}
		series := r.Data.Result[0]
		if len(series.Values) != 4 || len(series.Metric) != 1 || series.Metric["__name__"] != "n" {
			t.Fatalf("%s projected results: %s", s.label, b)
		}
		var counts []string
		for j, sample := range series.Values {
			want := float64(1780315200 + 10*j)
			if i == 0 {
				// All reference timestamps collapse to end when _time is
				// projected away. The order of equal-time points may vary.
				want = 1780315240
			}
			counts = append(counts, sample[1].(string))
			if sample[0] != want {
				t.Errorf("%s point %d: expected %v, got %v", s.label, j, want, sample)
			}
		}
		want := "3,3,4,2"
		if i == 0 {
			slices.Sort(counts)
			want = "2,3,3,4"
		}
		if strings.Join(counts, ",") != want {
			t.Errorf("%s projected counts: %v", s.label, counts)
		}
	}
}

func compareRelativeBounds(t *testing.T, pair [2]server) {
	for _, s := range pair {
		for _, x := range []struct {
			query       string
			params      map[string][]string
			first, last time.Duration
			filter      bool
		}{
			{"_time:2m", nil, -2 * time.Minute, -1, true},
			{"_time:2m offset 30s", nil, -150 * time.Second, -30*time.Second - 1, true},
			{"_time:[now-2m,now)", nil, -2 * time.Minute, -1, true},
			{"_time:now", nil, 0, 0, true},
			{"*", options("start", "-90.5", "end", "-1.25"), -90500 * time.Millisecond, -1250 * time.Millisecond, false},
		} {
			p := probe{endpoint: "query_time_range", query: x.query, params: x.params}
			before := time.Now().Add(-time.Millisecond)
			body := read(t, s, p.request(t, s), 200)
			after := time.Now().Add(time.Millisecond)
			var r struct {
				Start, End    time.Time
				HasTimeFilter bool
			}
			if err := json.Unmarshal(body, &r); err != nil || r.HasTimeFilter != x.filter {
				t.Fatalf("%s time range: %s", s.label, body)
			}
			for _, wall := range []time.Time{r.Start.Add(-x.first), r.End.Add(-x.last)} {
				if wall.Before(before) || wall.After(after) {
					t.Errorf("%s %s expected relative bound between %v and %v, got %s", s.label, x.query, before, after, body)
				}
			}
			if x.filter && r.End.Sub(r.Start) != x.last-x.first {
				t.Errorf("%s %s relative query lost precision: %s", s.label, x.query, body)
			}
		}
	}
}
