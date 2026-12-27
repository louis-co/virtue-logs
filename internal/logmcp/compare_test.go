package logmcp

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestCompareCounts(t *testing.T) {
	for _, tc := range []struct {
		name        string
		early, late int64
		delta       string
		percent     any
	}{
		{"double", 3, 6, "3", float64(100)},
		{"no baseline", 0, 9, "9", nil},
		{"both empty", 0, 0, "0", nil},
		{"rounded", 6, 1, "-5", -83.33},
		{"zero after", 1, 0, "-1", float64(-100)},
		{"beyond JS", 9007199254740993, 9007199254740994, "1", float64(0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requests atomic.Int32
			bounds := []string{"2026-05-31T20:00:00.000000001Z", "2026-06-01T00:00:00.000000001Z", "2026-06-01T04:00:00.000000001Z"}
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				i := int(requests.Add(1)) - 1
				if i > 1 || r.URL.Path != "/select/logsql/hits" || r.Header.Get("AccountID") != "7" || r.Header.Get("ProjectID") != "9" || r.Method != "POST" ||
					r.FormValue("query") != "app:=cart" || r.FormValue("start") != bounds[i] || r.FormValue("end") != bounds[i+1] ||
					r.FormValue("extra_filters") != "_time:["+bounds[i]+","+bounds[i+1]+")" || r.FormValue("allow_partial_response") != "0" {
					t.Error("selection changed")
					http.Error(w, "denied", 400)
					return
				}
				n := []int64{tc.early, tc.late}[i]
				if n == 0 {
					fmt.Fprint(w, `{"hits":[]}`)
					return
				}
				fmt.Fprintf(w, `{"hits":[{"fields":{},"total":%d,"values":[%d],"timestamps":["2026-06-01T00:00:00Z"]}]}`, n, n)
			}))
			defer backend.Close()
			s := newTestServer(t, configEnv{"VL_INSTANCE_ENTRYPOINT": backend.URL, "VL_DEFAULT_TENANT_ID": "7:9"})
			result := call(t, s, "compare_counts", object{"start": bounds[0], "end": bounds[2], "query": "app:=cart"})
			if result.IsError {
				t.Fatal(result.Content)
			}
			data := result.Structured["data"].(object)
			if requests.Load() != 2 || data["midpoint"] != bounds[1] || data["earlier"] != fmt.Sprint(tc.early) || data["later"] != fmt.Sprint(tc.late) || data["change"] != tc.delta || data["change_percent"] != tc.percent {
				t.Fatal(data)
			}
		})
	}
}

func TestCompareCountsRefusals(t *testing.T) {
	var requests atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			fmt.Fprint(w, `{"hits":[]}`)
			return
		}
		w.Header().Set("Trailer", "VL-Partial-Response")
		fmt.Fprint(w, `{"hits":[]}`)
		w.Header().Set("VL-Partial-Response", "true")
	}))
	defer backend.Close()
	s := newTestServer(t, configEnv{"VL_INSTANCE_ENTRYPOINT": backend.URL})
	for _, args := range []object{
		{"start": "2d", "query": "*"}, {"start": "1s", "query": "*", "tenant": "1:1"},
		{"start": "1s", "query": "* | limit 10"}, {"start": "1s", "query": "_TIME:3d"}, {"start": "1s", "query": "options(time_offset=1h) *"},
		{"start": "2026-05-31T12:00:00Z", "end": "2026-05-31T12:00:01.000000001Z", "query": "*"},
		{"start": "1969-12-31T23:59:59Z", "end": "1970-01-01T00:00:01Z", "query": "*"},
	} {
		if !call(t, s, "compare_counts", args).IsError || requests.Load() != 0 {
			t.Errorf("unbounded comparison %v", args)
		}
	}
	if res := call(t, s, "compare_counts", object{"query": "*", "start": "5m"}); !res.IsError || res.Structured != nil || requests.Load() != 2 {
		t.Fatal("accepted partial result")
	}
	if newTestServer(t, configEnv{"MCP_DISABLED_TOOLS": "hits"}).tool("compare_counts") != nil {
		t.Fatal("disabled hits bypassed")
	}
}

func TestHitTotalConsistency(t *testing.T) {
	for _, body := range []string{
		`{}`, `{"hits":null}`, `{"hits":[{},{}]}`, `{"hits":[{}]}`,
		`{"hits":[{"values":[1],"total":1}]}`,
		`{"hits":[{"values":[1],"timestamps":["not a timestamp"],"total":1}]}`,
		`{"hits":[{"values":[null],"timestamps":["2026-06-01T00:00:00Z"],"total":0}]}`,
		`{"hits":[{"values":[-1],"timestamps":["2026-06-01T00:00:00Z"],"total":-1}]}`,
		`{"hits":[{"values":[1],"timestamps":["2026-06-01T00:00:00Z"],"total":2}]}`,
		`{"hits":[{"fields":{"app":"cart"},"values":[1],"timestamps":["2026-06-01T00:00:00Z"],"total":1}]}`,
		`{"hits":[{"values":[9223372036854775807,1],"timestamps":["2026-06-01T00:00:00Z","2026-06-02T00:00:00Z"],"total":0}]}`,
	} {
		if _, err := hitTotal([]byte(body)); err == nil {
			t.Errorf("accepted %s", body)
		}
	}
}

func TestInvestigateMetadata(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/select/logsql/query":
			if strings.Contains(r.FormValue("query"), "_msg") {
				t.Error("message requested")
			}
			fmt.Fprint(w, `{"_msg":"unrequested","extra":"unrequested","level":"warn"}`)
		case "/select/logsql/hits":
			fmt.Fprint(w, `{"hits":[]}`)
		case "/select/logsql/stats_query":
			fmt.Fprint(w, `{"status":"success","data":{"result":[]}}`)
		default:
			t.Error("unexpected API")
		}
	}))
	defer backend.Close()
	s := newTestServer(t, configEnv{"VL_INSTANCE_ENTRYPOINT": backend.URL})
	res := call(t, s, "investigate", object{"start": "1m", "request_id": "O-123", "include_message": false})
	if res.IsError || strings.Contains(res.Content[0].Text, "unrequested") || !strings.Contains(res.Content[0].Text, `"level":"warn"`) {
		t.Fatal(res.Content)
	}
}
