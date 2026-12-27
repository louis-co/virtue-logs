package alertrules

import (
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"google.golang.org/protobuf/encoding/protowire"
)

type captured struct {
	path   string
	header http.Header
	body   []byte
}

func sink(t *testing.T, code *atomic.Int32) (string, <-chan captured) {
	t.Helper()
	ch := make(chan captured, 64)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.Header.Get("X-Reader") != "" || r.Header.Get("Authorization") != "" {
			t.Error("unexpected sink method or forwarded credentials")
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		ch <- captured{r.URL.Path, r.Header.Clone(), body}
		w.WriteHeader(int(code.Load()))
		fmt.Fprint(w, "synthetic response, must not enter status")
	}))
	t.Cleanup(s.Close)
	return s.URL, ch
}

func receive(t *testing.T, ch <-chan captured, path string) captured {
	t.Helper()
	select {
	case c := <-ch:
		if c.path != path {
			t.Fatal(c.path)
		}
		return c
	case <-time.After(time.Second):
		t.Fatal("no delivery")
	}
	return captured{}
}

func TestNotificationTimingRetriesAndRecovery(t *testing.T) {
	srv, in := testSearch(t, clock)
	tenant := logdata.Tenant{Account: 8, Project: 2}
	addEvents(t, in, tenant, clock.Add(-5*time.Second), "cart", "error")
	var code atomic.Int32
	code.Store(503)
	base, requests := sink(t, &code)
	h := http.Header{}
	tenant.SetHeaders(h)
	h.Set("X-Reader", "local")
	e := engine(t, Config{Search: srv, Files: []string{file(t, compactRule)}, NotifierURL: base + "/alerts/", RemoteWriteURL: base + "/metrics", Headers: h, ResendDelay: 10 * time.Second})
	evaluate(t, e, 0)
	if len(requests) != 0 {
		t.Fatal("pending alert delivered")
	}
	if err := e.Evaluate(t.Context(), clock.Add(20*time.Second)); err == nil || !strings.Contains(err.Error(), "503") || strings.Contains(err.Error(), "synthetic response") {
		t.Fatal(err)
	}
	failed := e.Snapshot().Groups[0].Rules[0]
	if failed.State != "firing" || failed.Health != "err" {
		t.Fatal(failed)
	}
	read := func() notification {
		t.Helper()
		got := receive(t, requests, "/alerts/api/v2/alerts")
		var alerts []notification
		if got.header.Get("AccountID") != "8" || got.header.Get("ProjectID") != "2" || got.header.Get("Content-Type") != "application/json" || json.Unmarshal(got.body, &alerts) != nil || len(alerts) != 1 {
			t.Fatal(got.header, string(got.body))
		}
		return alerts[0]
	}
	first := read()
	if first.Labels["alertname"] != "Failures" || first.Labels["alertgroup"] != "checkout" || first.Labels["stats_result"] != "errors" || first.Annotations["summary"] != "CART has 1 errors" || !first.StartsAt.Equal(clock.Add(20*time.Second)) || !first.EndsAt.After(first.StartsAt) {
		t.Fatal(first)
	}
	code.Store(202)
	if got := evaluate(t, e, 21*time.Second)[0].Rules[0]; got.Health != "ok" || got.LastError != "" {
		t.Fatal(got)
	}
	retry := read()
	if !retry.StartsAt.Equal(first.StartsAt) {
		t.Fatal(retry)
	}
	evaluate(t, e, 30*time.Second)
	if len(requests) != 0 {
		t.Fatal("early resend")
	}
	evaluate(t, e, 31*time.Second)
	read()
	evaluate(t, e, time.Minute)
	read()
	evaluate(t, e, 70*time.Second)
	recovered := read()
	if !recovered.EndsAt.Equal(clock.Add(70*time.Second)) || !recovered.StartsAt.Equal(first.StartsAt) {
		t.Fatal(recovered)
	}
	evaluate(t, e, 75*time.Second)
	if len(requests) != 0 {
		t.Fatal("early recovery resend or unintended remote-write")
	}
	evaluate(t, e, 90*time.Second)
	if resend := read(); !resend.EndsAt.Equal(recovered.EndsAt) {
		t.Fatalf("resolution timestamp changed: %v", resend)
	}
	evaluate(t, e, 371*time.Second)
	if len(requests) != 0 {
		t.Fatal("resolved notifications continued past five minutes")
	}
}

func consumeBytes(t *testing.T, p *[]byte, field protowire.Number) []byte {
	t.Helper()
	n, typ, tag := protowire.ConsumeTag(*p)
	if tag < 0 || n != field || typ != protowire.BytesType {
		t.Fatalf("expected bytes field %d", field)
	}
	b, size := protowire.ConsumeBytes((*p)[tag:])
	if size < 0 {
		t.Fatal("truncated message")
	}
	*p = (*p)[tag+size:]
	return b
}

func unpackSeries(t *testing.T, c captured) (map[string]string, float64, int64) {
	t.Helper()
	if c.header.Get("Content-Type") != "application/x-protobuf" || c.header.Get("Content-Encoding") != "snappy" || c.header.Get("X-Prometheus-Remote-Write-Version") != "0.1.0" {
		t.Fatal(c.header)
	}
	request, err := snappy.Decode(nil, c.body)
	if err != nil {
		t.Fatal(err)
	}
	series := consumeBytes(t, &request, 1)
	if len(request) != 0 {
		t.Fatal("unexpected extra series")
	}
	labels := map[string]string{}
	var order []string
	for len(series) > 0 && series[0] == 0x0a {
		label := consumeBytes(t, &series, 1)
		key := string(consumeBytes(t, &label, 1))
		order = append(order, key)
		labels[key] = string(consumeBytes(t, &label, 2))
		if len(label) > 0 {
			t.Fatal("invalid label")
		}
	}
	if !slices.IsSorted(order) || len(order) != len(labels) {
		t.Fatal(order)
	}
	sample := consumeBytes(t, &series, 2)
	if len(series) != 0 || len(sample) < 11 || sample[0] != 0x09 || sample[9] != 0x10 {
		t.Fatal("invalid sample message")
	}
	val, n := protowire.ConsumeFixed64(sample[1:])
	ts, m := protowire.ConsumeVarint(sample[10:])
	if n != 8 || m != len(sample)-10 {
		t.Fatal("truncated sample")
	}
	return labels, math.Float64frombits(val), int64(ts)
}

func TestRemoteWriteOnlyRecordingSamples(t *testing.T) {
	srv, in := testSearch(t, clock)
	addEvents(t, in, logdata.Tenant{}, clock.Add(-time.Minute), "checkout", "error", "info", "info", "info")
	var code atomic.Int32
	code.Store(204)
	base, requests := sink(t, &code)
	e := engine(t, Config{Search: srv, Files: []string{examplePath + "service-health.yaml"}, RemoteWriteURL: base + "/api/v1/write", Headers: http.Header{"X-Reader": {"local"}}})
	for _, delta := range []time.Duration{789 * time.Millisecond, 31 * time.Second} {
		evaluate(t, e, delta)
		for _, expect := range []struct {
			metric, result string
			value          float64
		}{
			{"service:events:count5m", "events", 4},
			{"service:error_percent:5m", "failed_percentage", 25},
		} {
			got := receive(t, requests, "/api/v1/write")
			labels, val, ts := unpackSeries(t, got)
			expected := map[string]string{"__name__": expect.metric, "service": "checkout", "stats_result": expect.result, "tenant": "0:0"}
			if !maps.Equal(labels, expected) || val != expect.value || ts != clock.Add(delta).UnixMilli() {
				t.Fatalf("%v %v %v", labels, val, ts)
			}
		}
		if len(requests) > 0 {
			t.Fatal("unexpected alert-state series")
		}
	}
	code.Store(429)
	if err := e.Evaluate(t.Context(), clock.Add(45*time.Second)); err == nil || !strings.Contains(err.Error(), "429") {
		t.Fatal(err)
	}
	rule := e.Snapshot().Groups[0].Rules[1]
	if rule.Health != "err" || len(rule.Samples) != 1 {
		t.Fatal(rule)
	}
}

func TestNoRedirectToUnconfiguredSink(t *testing.T) {
	var followed atomic.Bool
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { followed.Store(true) }))
	defer other.Close()
	original := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, other.URL, 307) }))
	defer original.Close()
	srv, in := testSearch(t, clock)
	addEvents(t, in, logdata.Tenant{}, clock.Add(-time.Second), "cart", "error")
	e := engine(t, Config{Search: srv, Files: []string{file(t, compactRule)}, NotifierURL: original.URL})
	evaluate(t, e, 0)
	if err := e.Evaluate(t.Context(), clock.Add(21*time.Second)); err == nil || !strings.Contains(err.Error(), "307") || followed.Load() {
		t.Fatal(err)
	}
}
