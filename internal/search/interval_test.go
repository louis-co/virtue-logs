package search

import (
	"encoding/json"
	"net/url"
	"slices"
	"testing"
	"time"
)

func TestExactChartInterval(t *testing.T) {
	f := setup(t)
	start := fixed.Add(-2*time.Minute + 2)
	end := fixed.Add(-90 * time.Second)
	for _, api := range []string{"hits", "stats_query_range"} {
		v := url.Values{"start": {start.Format(time.RFC3339Nano)}, "end": {end.Format(time.RFC3339Nano)}, "step": {"1m"}, "query": {"*"}}
		if api != "hits" {
			v.Set("query", "* | stats count() as n")
		}
		for _, tc := range []struct {
			exact string
			n     int64
		}{
			{"", 4}, {"0", 4}, {"1", 2}, {"true", 2},
		} {
			v.Set("exact_time_range", tc.exact)
			w := f.request(t, api, v)
			var result struct {
				Hits []hitSeries
				Data struct{ Result []struct{ Values [][]any } }
			}
			if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &result) != nil {
				t.Fatal(api, tc, w.Code, w.Body)
			}
			if api == "hits" {
				if len(result.Hits) != 1 || !slices.Equal(result.Hits[0].Values, []int64{tc.n}) || result.Hits[0].Total != tc.n {
					t.Fatal(tc, w.Body)
				}
			} else {
				if len(result.Data.Result) != 1 || len(result.Data.Result[0].Values) != 1 || result.Data.Result[0].Values[0][1] != map[int64]string{2: "2", 4: "4"}[tc.n] {
					t.Fatal(tc, w.Body)
				}
			}
		}
		v.Set("exact_time_range", "invalid")
		if w := f.request(t, api, v); w.Code < 400 {
			t.Fatal("accepted invalid interval mode", api)
		}
	}
}
