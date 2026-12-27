package app

import (
	"net/url"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/search"
)

func TestSharedMemorySampleWorkspace(t *testing.T) {
	pool := ql.NewMemoryPool(1 << 20)
	prod := &search.Server{SharedMemory: pool}
	a := database(t, Config{Search: prod})
	r := prod.MemoryPool().Begin()
	defer r.Release()
	var held int64
	if err := r.Adjust(&held, pool.Limit(), pool.Limit()); err != nil {
		t.Fatal(err)
	}
	sample := request{path: queryURL + url.QueryEscape("* | stats count() n"), headers: map[string]string{"X-Open-VLogs-Workspace": "sample"}}
	w := sample.call(t, a, 422)
	if !strings.Contains(w.Body.String(), "shared query memory") || pool.Rejected() != 1 || pool.Used() != pool.Limit() {
		t.Fatalf("sample bypassed the shared limit: %s, held %d rejected %d", w.Body, pool.Used(), pool.Rejected())
	}
	request{path: lineURL, method: "POST", body: jsonEvent("memory-check")}.call(t, a, 200)
	request{path: sample.path}.call(t, a, 422)
	scrape := get(t, a, "/metrics")
	for _, metric := range []string{"vl_query_memory_limit_reached_total", "open_vlogs_select_memory_rejections_total"} {
		if !strings.Contains(scrape, metric+" 2\n") {
			t.Errorf("missing combined sample and production rejection count for %s", metric)
		}
	}
	r.Release()
	w = sample.call(t, a, 200)
	if w.Header().Get("X-Open-VLogs-Workspace") != "sample" || !strings.Contains(w.Body.String(), `"n":`) || pool.Used() != 0 {
		t.Fatalf("unexpected sample result: %s, held %d", w.Body, pool.Used())
	}
}
