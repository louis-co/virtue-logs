package alertrules

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// Replay exercises the real client's range-query shape independently from
// instant evaluations. Historical buckets must retain both dimensions.
func TestRegionalReplayRequest(t *testing.T) {
	srv, in := testSearch(t, clock)
	mux := http.NewServeMux()
	srv.Register(mux)
	in.RegisterJSON(mux)
	tenant := logdata.Tenant{Account: 8, Project: 2}
	for _, offset := range []time.Duration{4 * time.Minute, 3 * time.Minute, 2 * time.Minute} {
		ts := clock.Add(-offset + 3*time.Second).Format(time.RFC3339)
		line := `{"_msg":"historical failure","service":"checkout","region":"east","level":"error","_time":"` + ts + `"}` + "\n"
		req := httptest.NewRequest("POST", "/insert/jsonline?_stream_fields=service,region", strings.NewReader(strings.Repeat(line, 3)))
		tenant.SetHeaders(req.Header)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		if w.Code != 200 {
			t.Fatal(w.Body.String())
		}
	}
	e := engine(t, Config{Files: []string{examplePath + "tenant-volume.yaml"}, Search: srv})
	for _, rule := range e.Snapshot().Groups[0].Rules {
		params := url.Values{
			"start":   {clock.Add(-5 * time.Minute).Format(time.RFC3339)},
			"end":     {clock.Format(time.RFC3339)},
			"nocache": {"1"}, "step": {"60s"}, "query": {rule.Query},
		}
		req := httptest.NewRequest("POST", "/select/logsql/stats_query_range?"+params.Encode(), nil)
		tenant.SetHeaders(req.Header)
		out := httptest.NewRecorder()
		mux.ServeHTTP(out, req)
		var response struct {
			Data struct {
				ResultType string
				Result     []struct {
					Metric map[string]string
					Values [][]any
				}
			}
		}
		if out.Code != 200 || json.Unmarshal(out.Body.Bytes(), &response) != nil || response.Data.ResultType != "matrix" || len(response.Data.Result) != 1 {
			t.Fatal(out.Body.String())
		}
		series := response.Data.Result[0]
		if series.Metric["region"] != "east" || series.Metric["service"] != "checkout" || series.Metric["__name__"] != "errors" || len(series.Values) != 3 {
			t.Fatal(series)
		}
		for i, point := range series.Values {
			if len(point) != 2 || point[0] != float64(clock.Unix()-int64((4-i)*60)) || point[1] != "3" {
				t.Fatalf("bucket %d = %v", i, point)
			}
		}
	}
}
