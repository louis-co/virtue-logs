package app

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/metrics"
)

func TestExposition(t *testing.T) {
	a := database(t, Config{Metrics: metrics.Options{ExposeMetadata: true}, Ingest: &ingest.Server{MaxLineBytes: 256}})
	secret := "private-request-example"
	request{path: lineURL, method: "POST", body: jsonEvent(secret) + "\n" + strings.Repeat("a", 300)}.call(t, a, 200)
	request{path: lineURL + "?debug=1", method: "POST", body: jsonEvent("discard")}.call(t, a, 200)
	request{path: lineURL, method: "GET"}.call(t, a, 405)
	request{path: "/" + secret}.call(t, a, 404)
	request{path: "/select/vmui/" + secret + ".js"}.call(t, a, 404)
	request{path: "/insert/elasticsearch/" + secret + "/_bulk", method: "POST", body: ""}.call(t, a, 200)
	request{path: "/internal/force_flush", method: "POST"}.call(t, a, 200)
	for range 3 {
		get(t, a, queryURL+url.QueryEscape(secret+" | stats count()"))
	}
	w := request{path: "/metrics"}.call(t, a, 200)
	text := w.Body.String()
	if w.Header().Get("Content-Type") != metrics.ContentType || strings.Contains(text, secret) {
		t.Fatal("content type or sensitive request data in exposition")
	}
	for _, key := range []string{
		"vl_storage_rows 1\n", "vl_storage_blocks 1\n", "vl_storage_log_min_timestamp_seconds ", "vl_storage_log_max_timestamp_seconds ",
		"# TYPE vl_storage_per_query_found_rows histogram\n",
		"vl_storage_per_query_processed_rows_count 3\n", "vl_storage_per_query_processed_blocks_count 3\n",
		"open_vlogs_small_commit_active 0\n", "open_vlogs_small_commit_capacity 32\n",
		"open_vlogs_wal_syncs_total 1\n", "open_vlogs_wal_transactions_total 1\n",
		`vl_http_requests_total{path="/insert/jsonline"} 3`, `vl_http_errors_total{path="/insert/jsonline"} 1`,
		`vl_http_request_duration_seconds_count{path="/select/logsql/query"} 3`,
		`vl_rows_ingested_total{type="jsonline"} 2`, `vl_rows_dropped_total{reason="debug",type="jsonline"} 1`,
		`vl_insert_flush_duration_seconds_count{type="jsonline"} 1`, "vl_too_long_lines_skipped_total 1\n",
		"vm_concurrent_insert_current 0\n", "vl_concurrent_select_current 0\n",
	} {
		if !strings.Contains(text, key) {
			t.Errorf("missing %s", key)
		}
	}
}

func TestMetricsPushMatchesLocalAndShutsDown(t *testing.T) {
	got := make(chan string, 1)
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		select {
		case got <- string(data):
		default:
		}
		w.WriteHeader(202)
	}))
	defer receiver.Close()
	a := database(t, Config{Metrics: metrics.Options{URLs: []string{receiver.URL}, ExtraLabels: []string{`job="ovnode"`}, Interval: 100 * time.Millisecond, DisableCompression: true}})
	request{path: lineURL, method: "POST", body: jsonEvent("available")}.call(t, a, 200)
	select {
	case text := <-got:
		if !strings.Contains(text, `vl_storage_rows{job="ovnode"} 1`) || strings.Contains(text, receiver.URL) {
			t.Fatal("bad pushed storage samples")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("push not received")
	}
	local := get(t, a, "/metrics")
	if strings.Contains(local, "ovnode") || !strings.Contains(local, "vl_storage_rows 1\n") || strings.Contains(local, "# TYPE ") {
		t.Fatal("unexpected push labels or metadata in default local scrape")
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
}
