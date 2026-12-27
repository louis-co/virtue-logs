package alertrules

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/search"
)

var clock = time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

const examplePath = "../../examples/alerts/"

func replace(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
}
func file(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "logs.yaml")
	replace(t, path, content)
	return path
}
func engine(t *testing.T, cfg Config) *Engine {
	t.Helper()
	e, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})
	return e
}
func evaluate(t *testing.T, e *Engine, delta time.Duration) []GroupStatus {
	t.Helper()
	if err := e.Evaluate(t.Context(), clock.Add(delta)); err != nil {
		t.Fatal(err)
	}
	return e.Snapshot().Groups
}
func endpointRequest(h http.Handler, method, path string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(method, path, nil))
	return w
}

func TestPublishedExamplesLifecycle(t *testing.T) {
	srv, in := testSearch(t, clock)
	mux := http.NewServeMux()
	in.RegisterJSON(mux)
	for _, c := range []struct {
		tenant  logdata.Tenant
		service string
	}{
		{logdata.Tenant{}, "checkout"}, {logdata.Tenant{Account: 8, Project: 2}, "payments"},
	} {
		var body strings.Builder
		for _, level := range []string{"error", "info", "error", "error"} {
			fmt.Fprintf(&body, "{\"_msg\":\"HTTP response\",\"_time\":%d,\"service\":%q,\"region\":\"east\",\"level\":%q}\n", clock.Add(-5*time.Second).Unix(), c.service, level)
		}
		req := httptest.NewRequest(http.MethodPost, "/insert/jsonline?_stream_fields=service,region", strings.NewReader(body.String()))
		c.tenant.SetHeaders(req.Header)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		if w.Code != 200 {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	e := engine(t, Config{Files: []string{examplePath + "*.yaml"}, Search: srv})
	e.Register(mux)
	groups := evaluate(t, e, 0)
	if len(groups) != 2 || groups[0].Tenant != "0:0" || groups[1].Tenant != "8:2" {
		t.Fatalf("groups %#v", groups)
	}
	rules := groups[0].Rules
	if rules[0].State != "pending" || len(rules[0].Alerts) != 1 || rules[0].Alerts[0].Annotations["summary"] != "checkout has 75.0% errors" {
		t.Fatalf("pending: %#v", rules[0])
	}
	if len(rules[1].Samples) != 1 || rules[1].Samples[0].Value != "4" || rules[2].Samples[0].Value != "75" || rules[2].Samples[0].Labels["stats_result"] != "failed_percentage" {
		t.Fatalf("recording: %#v", rules)
	}
	tenant := groups[1].Rules[0]
	if tenant.State != "firing" || len(tenant.Alerts) != 1 || tenant.Alerts[0].Annotations["summary"] != "payments emitted 3 errors in east" || tenant.Alerts[0].Labels["tenant"] != "8:2" {
		t.Fatalf("tenant: %+v", tenant)
	}
	// Snapshot is detached, including nested maps.
	tenant.Alerts[0].Labels["region"] = "west"
	if e.Snapshot().Groups[1].Rules[0].Alerts[0].Labels["region"] != "east" {
		t.Fatal("mutable snapshot")
	}
	for _, p := range []string{"/api/rules/status", "/api/v1/rules", "/select/vmalert/api/v1/rules", "/api/v1/alerts", "/select/vmalert/api/v1/alerts"} {
		w := endpointRequest(mux, "GET", p)
		if w.Code != 200 || !json.Valid(w.Body.Bytes()) || !strings.Contains(w.Body.String(), "RegionalErrorBurst") || !strings.Contains(w.Body.String(), "ServiceErrorRatioHigh") {
			t.Errorf("%s: %d %s", p, w.Code, w.Body.String())
		}
	}
	for path, want := range map[string]int{"/api/rules/reload": 405, "/api/v1/rules?type=unknown": 400, "/api/v1/rules?type=record": 200} {
		w := endpointRequest(mux, "GET", path)
		if w.Code != want || (want == 200 && strings.Contains(w.Body.String(), "RegionalErrorBurst")) {
			t.Fatalf("%s: %d %s", path, w.Code, w.Body.String())
		}
	}
	if got := evaluate(t, e, 15*time.Second)[0].Rules[0].State; got != "pending" {
		t.Fatal(got)
	}
	active := evaluate(t, e, 30*time.Second)[0].Rules[0].Alerts[0]
	if active.State != "firing" || !active.ActiveAt.Equal(clock) || !active.StartsAt.Equal(clock.Add(30*time.Second)) {
		t.Fatal(active)
	}
	after := evaluate(t, e, 5*time.Minute)
	if !after[0].Rules[0].Alerts[0].Stabilizing || after[1].Rules[0].State != "resolved" {
		t.Fatal(after)
	}
	resolved := evaluate(t, e, 330*time.Second)[0].Rules[0].Alerts[0]
	if resolved.State != "resolved" || resolved.Stabilizing || !resolved.EndsAt.Equal(clock.Add(330*time.Second)) {
		t.Fatal(resolved)
	}
	if w := endpointRequest(mux, "GET", "/api/v1/alerts"); !strings.Contains(w.Body.String(), `"alerts":[]`) {
		t.Fatal(w.Body.String())
	}
	if got := evaluate(t, e, 11*time.Minute)[0].Rules[0].State; got != "inactive" {
		t.Fatal(got)
	}
}

const compactRule = `groups:
  - name: checkout
    type: vlogs
    interval: 1m
    rules:
      - alert: Failures
        expr: 'level:=error | stats by (service) count() errors | filter errors:>0'
        for: 20s
        keep_firing_for: 10s
        labels:
          team: '{{ $labels.service | toUpper }}'
        annotations:
          summary: '{{ .Labels.team }} has {{ $value }} errors'
`

func TestSafeReloadAndTransitionRetention(t *testing.T) {
	srv, in := testSearch(t, clock)
	addEvents(t, in, logdata.Tenant{}, clock.Add(-5*time.Second), "cart", "error")
	path := file(t, compactRule)
	e := engine(t, Config{Files: []string{path}, Search: srv})
	mux := http.NewServeMux()
	e.Register(mux)
	first := evaluate(t, e, 0)[0].Rules[0].Alerts[0]
	if first.State != "pending" || first.Annotations["summary"] != "CART has 1 errors" {
		t.Fatal(first)
	}
	last := e.Snapshot().LastReload
	replace(t, path, strings.ReplaceAll(compactRule, "count()", "missing_function()"))
	if w := endpointRequest(mux, "POST", "/api/rules/reload"); w.Code != 400 {
		t.Fatal(w.Body.String())
	}
	s := e.Snapshot()
	if !s.LastReload.Equal(last) || s.LastReloadError == "" || s.Groups[0].Rules[0].State != "pending" {
		t.Fatal(s)
	}
	if got := evaluate(t, e, time.Second*10)[0].Rules[0].State; got != "pending" {
		t.Fatal(got)
	}
	replace(t, path, strings.ReplaceAll(compactRule, "errors'", "events'"))
	if w := endpointRequest(mux, "POST", "/api/rules/reload"); w.Code != 200 {
		t.Fatal(w.Body.String())
	}
	a := evaluate(t, e, 20*time.Second)[0].Rules[0].Alerts[0]
	if a.State != "firing" || a.ID != first.ID || a.Annotations["summary"] != "CART has 1 events" || e.Snapshot().LastReloadError != "" {
		t.Fatal(a)
	}
	if got := evaluate(t, e, time.Minute)[0].Rules[0].Alerts[0]; !got.Stabilizing {
		t.Fatal(got)
	}
	addEvents(t, in, logdata.Tenant{}, clock.Add(63*time.Second), "cart", "error")
	if got := evaluate(t, e, 65*time.Second)[0].Rules[0].Alerts[0]; got.Stabilizing || !got.StartsAt.Equal(a.StartsAt) {
		t.Fatal(got)
	}
	replace(t, path, strings.ReplaceAll(compactRule, "level:=error", "level:=warn"))
	if err := e.Reload(); err != nil {
		t.Fatal(err)
	}
	if got := e.Snapshot().Groups[0].Rules[0]; got.State != "inactive" || len(got.Alerts) != 0 {
		t.Fatal(got)
	}
}

func TestAccessPolicyAndTimeBounds(t *testing.T) {
	srv, in := testSearch(t, clock)
	tenant := logdata.Tenant{Account: 8, Project: 2}
	addEvents(t, in, tenant, clock.Add(-90*time.Second), "allowed", "error")
	addEvents(t, in, tenant, clock.Add(-80*time.Second), "hidden", "error")
	addEvents(t, in, tenant, clock.Add(-time.Second), "allowed", "error")
	mux := http.NewServeMux()
	srv.Register(mux)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Reader") != "test" || r.Header.Get("AccountID") != "8" || r.Header.Get("ProjectID") != "2" {
			http.Error(w, "forbidden", 403)
			return
		}
		if err := r.ParseForm(); err != nil {
			t.Fatal(err)
		}
		at := clock.Add(-2 * time.Second)
		if r.Form.Get("time") != at.Format(time.RFC3339) {
			t.Error(r.Form)
		}
		if strings.Contains(r.Form.Get("query"), "_time:5m") {
			if r.Form.Get("start") != "" || r.Form.Get("end") != "" {
				t.Error(r.Form)
			}
		} else if r.Form.Get("start") != at.Add(-2*time.Minute).Format(time.RFC3339) || r.Form.Get("end") != r.Form.Get("time") {
			t.Error(r.Form)
		}
		mux.ServeHTTP(w, r.WithContext(search.WithPolicy(r.Context(), search.Policy{Filters: []string{"service:=allowed"}})))
	})
	for _, q := range []string{compactRule, strings.ReplaceAll(compactRule, "level:=error", "_time:5m level:=error")} {
		h := http.Header{}
		tenant.SetHeaders(h)
		h.Set("X-Reader", "test")
		cfg := Config{Files: []string{file(t, q)}, Handler: handler, Headers: h, EvalDelay: 2 * time.Second, Lookback: 2 * time.Minute}
		e := engine(t, cfg)
		h.Set("X-Reader", "different")
		got := evaluate(t, e, 0)[0].Rules[0]
		if len(got.Alerts) != 1 || got.Alerts[0].Labels["service"] != "allowed" || got.Alerts[0].Value != "1" {
			t.Fatalf("access-aware response: %+v", got)
		}
	}
}

func TestSchedulerCloseAndConcurrentReaders(t *testing.T) {
	var calls atomic.Int32
	ready := make(chan struct{})
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(ready)
		}
		fmt.Fprint(w, `{"status":"success","data":{"resultType":"vector","result":[]}}`)
	})
	body := strings.ReplaceAll(compactRule, "interval: 1m", "interval: 10ms\n    eval_offset: -3ms")
	e := engine(t, Config{Files: []string{file(t, body)}, Handler: handler})
	mux := http.NewServeMux()
	e.Register(mux)
	e.Start(t.Context())
	e.Start(t.Context())
	select {
	case <-ready:
	case <-time.After(time.Second):
		t.Fatal("scheduler did not start")
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 10 {
				if w := endpointRequest(mux, "GET", "/api/rules/status"); w.Code != 200 || !json.Valid(w.Body.Bytes()) {
					t.Error("bad status")
				}
				if err := e.Reload(); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	got := e.Snapshot().Groups[0].Rules[0]
	if got.LastEvaluation.UnixMilli()%10 != 7 || got.Health != "ok" {
		t.Fatal(got)
	}
}

func TestStopCancelsInFlightQuery(t *testing.T) {
	ready := make(chan struct{})
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { close(ready); <-r.Context().Done() })
	e := engine(t, Config{Files: []string{file(t, compactRule)}, Handler: handler})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	e.Start(ctx)
	<-ready
	if err := e.Close(); err != nil || ctx.Err() != nil {
		t.Fatal(err, ctx.Err())
	}
}
