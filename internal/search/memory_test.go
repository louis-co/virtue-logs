package search

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

type memorySource struct {
	Source
	entered chan struct{}
}

func (s memorySource) Scan(ctx context.Context, tenant logdata.Tenant, _ store.ScanOptions, visit func([]ql.Row) error) error {
	v := "a"
	if tenant.Account == 1 {
		// Fill one entire pool with a single sort bucket and its first row.
		v = strings.Repeat("x", 4096-96-int(estimate(ql.Row{Fields: map[string]string{"x": ""}})))
	}
	if err := visit([]ql.Row{{Fields: map[string]string{"x": v}}}); err != nil {
		return err
	}
	if tenant.Account == 1 {
		close(s.entered)
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}

func memoryRequest(s *Server, q string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	r := httptest.NewRequest("GET", "/select/logsql/query?query="+url.QueryEscape(q)+"&allow_partial_response=true", nil)
	s.serve(w, r, "query")
	return w
}

func TestSharedMemoryConcurrentQueries(t *testing.T) {
	src := memorySource{entered: make(chan struct{})}
	pool := ql.NewMemoryPool(4096)
	s := &Server{Source: src, SharedMemory: pool}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		r := httptest.NewRequestWithContext(ctx, "GET", "/select/logsql/query?query="+url.QueryEscape("* | sort by (x)"), nil)
		r.Header.Set("AccountID", "1")
		s.serve(httptest.NewRecorder(), r, "query")
	}()
	select {
	case <-src.entered:
	case <-done:
		t.Fatal("sort failed before holding the scan")
	case <-time.After(5 * time.Second):
		t.Fatal("sort did not start")
	}
	queries := []string{
		"* | sort by (x)", "* | stats by (x) count() n", "* | uniq by (x)",
		"* | join by (x) rows({x:a,y:b})", "* | join by (x) (* | fields x)",
		"x:in(* | fields x)", "* | union (* | stats by (x) count() n)",
	}
	for _, q := range queries {
		w := memoryRequest(s, q)
		if w.Code != 422 || !strings.Contains(w.Body.String(), "shared query memory") || pool.Used() != pool.Limit() {
			t.Fatalf("%s: HTTP %d %q, usage %d", q, w.Code, w.Body.String(), pool.Used())
		}
	}
	if pool.Rejected() != int64(len(queries)) || s.Totals.MemoryRejected.Load() != pool.Rejected() {
		t.Fatal("rejection accounting")
	}
	if w := memoryRequest(s, "* | fields x"); w.Code != 200 || w.Body.String() != "{\"x\":\"a\"}\n" {
		t.Fatalf("stream: %d %q", w.Code, w.Body.String())
	}
	cancel()
	<-done
	for _, q := range queries {
		if w := memoryRequest(s, q); w.Code != 200 || w.Body.Len() == 0 || pool.Used() != 0 {
			t.Fatalf("recovery %s: HTTP %d %q, usage %d", q, w.Code, w.Body.String(), pool.Used())
		}
	}
}

func TestSharedMemoryLifetimes(t *testing.T) {
	pool := ql.NewMemoryPool(1024)
	s := &Server{SharedMemory: pool, Source: memorySource{}}
	for _, tc := range []struct {
		q    string
		code int
	}{
		{"* | join by (x) (* | fields x) | bad_pipe", 400},
		{"* | stats by (x) count() n", 200},
		{"* | stats by (x) count() n | sort by (x)", 422},
		{"* | union (* | generate_sequence 100000 | fields _msg)", 422},
		{"* | union (* | generate_sequence 100000 | sort by (_msg) | fields _msg)", 422},
		{"* | generate_sequence 10000 | sort by (_msg) limit 1", 200},
		{"* | generate_sequence 10000 | fields _msg", 200},
	} {
		if w := memoryRequest(s, tc.q); w.Code != tc.code || pool.Used() != 0 {
			t.Fatalf("%s: HTTP %d %.120q, usage %d", tc.q, w.Code, w.Body.String(), pool.Used())
		}
	}
	s.MaxMemory = 128
	rejections := pool.Rejected()
	if w := memoryRequest(s, "* | stats count() n"); w.Code != 422 || pool.Rejected() != rejections || pool.Used() != 0 {
		t.Fatalf("independent stage limit: %d %q", w.Code, w.Body.String())
	}
}

func TestSharedMemoryStopsAtFirstFailure(t *testing.T) {
	pool := ql.NewMemoryPool(600)
	calls := 0
	s := &Server{SharedMemory: pool, Source: csvSource{scan: func(_ store.ScanOptions, visit func([]ql.Row) error) error {
		for i := range 10000 {
			calls++
			if err := visit([]ql.Row{{Fields: map[string]string{"x": "a", "v": strings.Repeat("b", i*1000)}}}); err != nil {
				return err
			}
		}
		return errors.New("scan kept going")
	}}}
	for _, q := range []string{"* | sort by (x)", "* | union (* | fields x,v)"} {
		calls = 0
		if w := memoryRequest(s, q); w.Code != 422 || calls != 2 || pool.Used() != 0 || strings.Contains(w.Body.String(), "\"x\"") {
			t.Fatalf("%s: %d %q calls=%d", q, w.Code, w.Body.String(), calls)
		}
	}
	// Join output can grow after an earlier batch was sent. Fail the
	// stream explicitly and never write the successful terminal frame.
	calls = 0
	w := httptest.NewRecorder()
	r := httptest.NewRequest("GET", "/select/logsql/query?stream_framing=1&query="+url.QueryEscape("* | join by (x) rows({x:a})"), nil)
	s.serve(w, r, "query")
	data, complete := unframe(w.Body.Bytes())
	if w.Code != http.StatusOK || len(data) == 0 || complete || calls != 2 || w.Result().Trailer.Get("X-Open-VLogs-Error") == "" || pool.Used() != 0 || s.Totals.MemoryRejected.Load() != 3 {
		t.Fatalf("late failure: %d %q complete=%t calls=%d trailer=%v", w.Code, data, complete, calls, w.Result().Trailer)
	}
}

func TestSharedMemoryColumnsAndViews(t *testing.T) {
	f := setup(t)
	pool := ql.NewMemoryPool(800)
	f.srv.SharedMemory = pool
	for _, tc := range []struct {
		api, q string
		code   int
	}{
		{"query", "* | stats count() n", 200},
		{"query", "* | stats count_uniq(trace) n", 422},
		{"query", "* | stats by (level) count() n", 422},
		{"query", "* | sort by (_time) limit 3", 422},
		{"query", "* | facets keep_const_fields", 422},
		{"query", "* | stream_context before 1 after 1", 422},
		{"stats_query", "* | stats count() n", 422},
		{"hits", "*", 422},
		{"field_values", "*", 422},
		{"query", "* | stats count() n", 200},
	} {
		w := f.request(t, tc.api, url.Values{"query": {tc.q}, "field": {"trace"}, "step": {"1s"}})
		if w.Code != tc.code || pool.Used() != 0 || tc.code == 422 && !strings.Contains(w.Body.String(), "shared query memory") {
			t.Errorf("%s %s: HTTP %d %.200q, usage=%d", tc.api, tc.q, w.Code, w.Body.String(), pool.Used())
		}
	}
}

func TestSharedMemoryCSV(t *testing.T) {
	f := setup(t)
	pool := ql.NewMemoryPool(1)
	f.srv.SharedMemory = pool
	for _, tc := range []struct {
		q    string
		code int
	}{
		{"* | fields app", 200},
		{"* | fields *", 422},
		{"* | sort by (app) | fields app", 422},
	} {
		w := f.request(t, "query", url.Values{"format": {"csv"}, "query": {tc.q}})
		if w.Code != tc.code || pool.Used() != 0 || tc.code == 200 && len(lines(w.Body.String())) != 7 || tc.code == 422 && w.Header().Get("Content-Disposition") != "" {
			t.Fatalf("%s: HTTP %d %.100q, usage=%d", tc.q, w.Code, w.Body.String(), pool.Used())
		}
	}
}
