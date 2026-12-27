package metrics

import (
	"compress/gzip"
	"context"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestDistributionAndText(t *testing.T) {
	h := new(Distribution)
	r := New(true, []string{"service", "ui\"\\test\nend"})
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			for _, n := range []uint64{0, 1, 2, 4, 5, 16, 17, 1 << 62} {
				h.Observe(n)
			}
		})
	}
	wg.Wait()
	r.Histogram("sizes", "Sizes.", h)
	r.Counter("foo_total", "Foo.", 1, "type", "demo")
	r.Gauge("bar", "Bar.", 0)
	r.Counter("foo_total", "Foo.", 2, "type", "live")
	r.Summary("duration_seconds", "Request duration.", 2, 0.2)
	text := string(r.Bytes())
	for _, want := range []string{
		"# TYPE sizes histogram\n", `sizes_bucket{le="0",service="ui\"\\test\nend"} 10`,
		`sizes_bucket{le="4",service="ui\"\\test\nend"} 40`, `sizes_bucket{le="16",service="ui\"\\test\nend"} 60`,
		`sizes_bucket{le="+Inf",service="ui\"\\test\nend"} 80`, `sizes_count{service="ui\"\\test\nend"} 80`,
		"# TYPE duration_seconds summary\n", `duration_seconds_sum{service="ui\"\\test\nend"} 0.2`,
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("missing %s\n%s", want, text)
		}
	}
	if strings.Count(text, "# TYPE foo_total counter") != 1 {
		t.Fatal("duplicate metadata")
	}
	// The largest unsigned sample must be assigned to +Inf without wrapping
	// a bucket index, even on 32-bit builds.
	var extreme Distribution
	extreme.Observe(math.MaxUint64)
	if extreme.counts[len(extreme.counts)-1].Load() != 1 {
		t.Fatal("last bucket")
	}
}

func TestNoMetricPathDisclosure(t *testing.T) {
	h := new(HTTP)
	h.Record("/masked/private", 301, 23, time.Second)
	h.Record("", 401, 16, time.Millisecond)
	h.Record("GET /{$}", 200, 32, time.Second)
	h.Record("POST /insert/{index}/_bulk", 200, 45, 500*time.Millisecond)
	r := New(false, nil)
	h.Append(r)
	text := string(r.Bytes())
	for _, v := range []string{`vl_http_errors_total{path="*"} 1`, `vl_http_requests_total{path="/"} 1`, `vl_http_request_duration_seconds_sum{path="/insert/{index}/_bulk"} 0.5`, "vm_http_requests_all_total 4"} {
		if !strings.Contains(text, v) {
			t.Error(v, text)
		}
	}
	if strings.Contains(text, "private") || strings.Contains(text, "# ") {
		t.Fatal(text)
	}
}

func TestRejectInvalidPushOptions(t *testing.T) {
	t.Setenv("OV_PRIVATE_HEADER", "internal")
	for _, cfg := range []Options{
		{URLs: []string{"http://name:private-value@example.test"}},
		{URLs: []string{"file:///tmp/private-value"}},
		{URLs: []string{"https://example.test"}, Interval: -time.Millisecond},
		{URLs: []string{"http://example.test"}, Headers: []string{"X-Test:env:OV_PRIVATE_HEADER"}},
		{URLs: []string{"https://example.test"}, Headers: []string{"Authorization:private-value"}},
		{URLs: []string{"https://example.test"}, Headers: []string{"Connection:upgrade"}},
		{URLs: []string{"https://example.test"}, Headers: []string{"X-Name:b\r\nX:private-value"}},
		{URLs: []string{"https://example.test"}, Headers: []string{"X-Key:env:OV_UNDEFINED_METRIC_CREDENTIAL"}},
		{ExtraLabels: []string{`cluster="private-value"`}},
	} {
		if _, err := NewPusher(cfg); err == nil || strings.Contains(err.Error(), "private-value") {
			t.Error(err)
		}
	}
	for _, s := range []string{`__name__="bad"`, `le="2"`, `type="secret"`, `x="duplicate"`, `"a"`, "9bad=\"x\"", "x y=\"v\"", "k=v", "v='k'", `mark="a\rxx"`, `bad="\xff"`} {
		if _, err := pushLabels([]string{`x="ok"`, s}); err == nil {
			t.Errorf("accepted %q", s)
		}
	}
}

func TestDeliveryAndRedirectBoundaries(t *testing.T) {
	for _, plain := range []bool{true, false} {
		var accepted, followed atomic.Int64
		dest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/unsafe" {
				followed.Add(1)
				return
			}
			if r.URL.Path == "/redirect" {
				http.Redirect(w, r, "/unsafe", 307)
				return
			}
			if r.URL.Path == "/retry" {
				http.Error(w, "unavailable", 503)
				return
			}
			if r.Method != "POST" || r.Header.Get("Content-Type") != ContentType || r.Header.Get("Authorization") != "generated-for-test" {
				t.Error("incorrect request type or credentials")
			}
			var src io.Reader = r.Body
			if !plain {
				if r.Header.Get("Content-Encoding") != "gzip" {
					t.Error("missing gzip")
				}
				gz, err := gzip.NewReader(r.Body)
				if err != nil {
					t.Error(err)
					return
				}
				defer gz.Close()
				src = gz
			} else if r.Header.Get("Content-Encoding") != "" {
				t.Error("compressed")
			}
			b, err := io.ReadAll(src)
			if err != nil || string(b) != "active{cluster=\"east\"} 1\n" {
				t.Error(string(b), err)
			}
			accepted.Add(1)
			w.WriteHeader(204)
		}))
		t.Setenv("OV_PUSH_AUTH", "generated-for-test")
		t.Setenv("OV_PUSH_TEST_URL", dest.URL)
		p, err := NewPusher(Options{URLs: []string{"env:OV_PUSH_TEST_URL", dest.URL + "/redirect", dest.URL + "/retry"}, Headers: []string{"Authorization:env:OV_PUSH_AUTH"}, ExtraLabels: []string{`cluster="east"`}, DisableCompression: plain})
		if err != nil {
			t.Fatal(err)
		}
		r := New(false, p.labels)
		r.Gauge("active", "", 1)
		p.send(t.Context(), r.Bytes())
		dest.Close()
		if accepted.Load() != 1 || followed.Load() != 0 || p.endpoints[0].lastSuccess.Load() <= 0 || p.endpoints[1].failed.Load() != 1 || p.endpoints[2].failed.Load() != 1 {
			t.Fatal("unexpected receiver states")
		}
		local := New(true, nil)
		p.Append(local)
		if s := string(local.Bytes()); strings.Contains(s, dest.URL) || strings.Contains(s, "generated") || !strings.Contains(s, `open_vlogs_push_errors_total{node="1"} 1`) {
			t.Fatal("pusher metrics", s)
		}
	}
}

func TestPushStopsInFlight(t *testing.T) {
	started := make(chan struct{}, 3)
	release := make(chan struct{})
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { started <- struct{}{}; <-release }))
	defer receiver.Close()
	defer close(release)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	p, err := NewPusher(Options{URLs: []string{receiver.URL}, Interval: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { defer close(done); p.Run(ctx, func([]string) []byte { return []byte("one 1\n") }) }()
	select {
	case <-started:
	case <-time.After(4 * time.Second):
		t.Fatal("no delivery")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(700 * time.Millisecond):
		t.Fatal("did not cancel active push")
	}
}

func TestInvalidLinesAndStatusErrors(t *testing.T) {
	h := new(HTTP)
	const path = "POST /insert/jsonline"
	h.RecordWithInvalidLines(path, 200, 0, 0, 2)
	h.RecordWithInvalidLines(path, 400, 0, 0, 3)
	h.RecordWithInvalidLines(path, 400, 0, 0, 0) // request-level rejection
	h.RecordWithInvalidLines(path, 503, 0, 0, 1) // independent write failure
	h.RecordWithInvalidLines("/another", 400, 0, 0, 3)
	h.RecordWithInvalidLines("/private", 301, 0, 0, 4)
	r := New(true, nil)
	h.Append(r)
	text := string(r.Bytes())
	for _, want := range []string{
		`vl_http_errors_total{path="/insert/jsonline"} 8`,
		`vl_http_requests_total{path="/insert/jsonline"} 4`,
		`open_vlogs_http_status_errors_total{path="/insert/jsonline"} 3`,
		`vl_http_errors_total{path="/another"} 1`,
		`vl_http_errors_total{path="*"} 0`,
	} {
		if strings.Count(text, "\n"+want+"\n") != 1 {
			t.Fatalf("expected one %s in %s", want, text)
		}
	}
	if strings.Contains(text, "private") {
		t.Fatal("redirect path disclosed")
	}
}
