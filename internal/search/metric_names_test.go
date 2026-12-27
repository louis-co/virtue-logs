package search

import (
	"bytes"
	"encoding/json"
	"net/url"
	"slices"
	"strings"
	"testing"
)

func TestMetricNameIdentity(t *testing.T) {
	f := setup(t)
	v := url.Values{
		"start": {"2026-06-01T12Z"}, "end": {"2026-06-01T12:02Z"}, "step": {"1m"},
		"query": {"* | stats by (app) count() c, sum(ms) total | rename app as __name__"},
	}
	for _, api := range []string{"stats_query", "stats_query_range"} {
		t.Run(api, func(t *testing.T) {
			w := f.request(t, api, v)
			var body struct {
				Data struct{ Result []seriesResult }
			}
			if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &body) != nil || len(body.Data.Result) != 4 {
				t.Fatalf("expected four series: %d %s", w.Code, w.Body)
			}
			// A map decoder alone would hide duplicate keys on the wire.
			if bytes.Count(w.Body.Bytes(), []byte(`"__name__":`)) != 4 {
				t.Fatalf("expected one name per metric: %s", w.Body)
			}
			var got []string
			for _, s := range body.Data.Result {
				if len(s.Metric) != 1 {
					t.Fatalf("unexpected labels: %v", s.Metric)
				}
				points := s.Values
				if s.Value != nil {
					points = []sample{*s.Value}
				}
				key := s.Metric["__name__"]
				for _, p := range points {
					key += "/" + p[1].(string)
				}
				got = append(got, key)
			}
			want := []string{"cart/4", "cart/724", "mail/2", "mail/20"}
			if api == "stats_query_range" {
				want = []string{"cart/224/500", "cart/3/1", "mail/1/1", "mail/20/NaN"}
			}
			slices.Sort(got)
			if !slices.Equal(got, want) {
				t.Fatalf("got %v, want %v", got, want)
			}
		})
	}
}

func TestMetricNameBudget(t *testing.T) {
	f := setup(t)
	f.srv.MaxMemory = 8192
	// The formatted label fits as a row, but its escaped JSON exceeds the
	// series budget. An alias-only key would undercharge this output.
	q := `* | stats count() c | format "` + strings.Repeat("&", 2048) + `" as __name__`
	v := url.Values{"query": {q}, "start": {"2026-06-01T12Z"}, "end": {"2026-06-01T12:02Z"}, "step": {"2m"}}
	for _, api := range []string{"stats_query", "stats_query_range"} {
		w := f.request(t, api, v)
		if w.Code != 422 || !strings.Contains(w.Body.String(), "memory") || f.srv.MemoryPool().Used() != 0 {
			t.Errorf("%s: HTTP %d %.160s, retained %d bytes", api, w.Code, w.Body, f.srv.MemoryPool().Used())
		}
	}
}

func TestMetricNameValidation(t *testing.T) {
	f := setup(t)
	v := url.Values{"start": {"2026-06-01T12Z"}, "end": {"2026-06-01T12:02Z"}, "step": {"1m"}}
	for _, q := range []string{
		"* | stats by (__name__) count() __name__",
		"* | stats by (app) count() c | rename app as __name__ | fields __name__",
		"* | stats by (app) count() c | rename app as __name__ | running_stats sum(c) total",
	} {
		v.Set("query", q)
		for _, api := range []string{"stats_query", "stats_query_range"} {
			if w := f.request(t, api, v); w.Code != 422 {
				t.Errorf("%s accepted %s: %d %s", api, q, w.Code, w.Body)
			}
		}
	}
}
