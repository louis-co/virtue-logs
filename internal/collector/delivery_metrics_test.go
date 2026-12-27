package collector

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
)

func deliveryReport(t *testing.T, q *Queue, show bool) string {
	t.Helper()
	opts := RelayOptions{ExposeMetadata: true, ShowURL: show, DisableInsert: true}
	h, err := opts.Handler(q, &ingest.Server{}, Auth{})
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if w.Code != http.StatusOK {
		t.Fatal(w.Code)
	}
	return w.Body.String()
}

func TestDeliveryMetricsReceiverOutcomes(t *testing.T) {
	// Stop at the start of each retry so scrapes see the preceding outcome.
	var attempts atomic.Int32
	proceed := make(chan struct{}, 1)
	dst := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		n := attempts.Add(1)
		if n > 1 {
			select {
			case <-proceed:
			case <-r.Context().Done():
				return
			}
		}
		switch n {
		case 1:
			http.Error(w, "private-response "+r.URL.String()+" "+r.Header.Get("X-Test"), 503)
		case 2:
			panic(http.ErrAbortHandler) // close before sending response headers
		default:
			w.WriteHeader(204)
		}
	}))
	t.Cleanup(dst.Close)
	t.Cleanup(func() { close(proceed) })
	good := newReceiver(t)
	good.status.Store(201)
	d := Destination{URL: dst.URL + "/private-route?key=private-query", Headers: http.Header{"X-Test": {"private-header"}}, RetryMin: 5 * time.Millisecond}
	q := openQueue(t, Config{Dir: t.TempDir(), Destinations: []Destination{d, good.destination()}})
	const prefix = "vlagent_remotewrite_"
	check := func(failed, successes, failures, retries, healthy int) string {
		t.Helper()
		report := deliveryReport(t, q, false)
		if strings.Contains(report, "private-") || strings.Contains(report, "127.0.0.1") {
			t.Fatal("metrics disclosed receiver or payload")
		}
		if n := strings.Count(report, prefix+"requests_total{"); n != 2+failed {
			t.Fatalf("got %d status series, want %d", n, 2+failed)
		}
		sample := func(key string, value int) {
			t.Helper()
			line := fmt.Sprintf("%s%s %d\n", prefix, key, value)
			if !strings.Contains(report, line) {
				t.Errorf("missing %s", line)
			}
		}
		if failed > 0 {
			sample(`requests_total{url="1:secret-url",status_code="503"}`, failed)
		}
		sample(`requests_total{url="1:secret-url",status_code="2XX"}`, successes)
		sample(`requests_total{url="2:secret-url",status_code="2XX"}`, healthy)
		sample(`errors_total{url="1:secret-url"}`, failures)
		sample(`errors_total{url="2:secret-url"}`, 0)
		sample(`retries_count_total{url="1:secret-url"}`, retries)
		sample(`retries_count_total{url="2:secret-url"}`, 0)
		sample(`retries_total{url="1:secret-url"}`, retries)
		sample(`blocks_sent_total{url="1:secret-url"}`, successes)
		sample(`blocks_sent_total{url="2:secret-url"}`, healthy)
		sample(`rows_sent_total{url="1:secret-url"}`, successes)
		sample(`pending_packets{url="1:secret-url"}`, healthy-successes)
		sample(`queues{url="1:secret-url"}`, 1)
		sample(`rate_limit{url="1:secret-url"}`, 0)
		return report
	}
	check(0, 0, 0, 0, 0)
	overflowWrite(t, q, testRow("private-log", "api"))
	eventually(t, func() bool {
		q.mu.Lock()
		defer q.mu.Unlock()
		return attempts.Load() == 2 && len(q.targets[1].pending) == 0
	})
	check(1, 0, 0, 1, 1) // 503
	proceed <- struct{}{}
	eventually(t, func() bool { return attempts.Load() == 3 })
	check(1, 0, 1, 2, 1) // transport failure
	proceed <- struct{}{}
	drain(t, q)
	report := check(1, 1, 1, 2, 1) // 204
	for _, name := range []string{"requests_total", "errors_total", "retries_count_total", "blocks_sent_total", "send_duration_seconds_total", "rate_limit_reached_total"} {
		if strings.Count(report, "# TYPE "+prefix+name+" counter\n") != 1 {
			t.Errorf("missing or duplicate metadata for %s", name)
		}
	}
	_, value, _ := strings.Cut(report, prefix+`send_duration_seconds_total{url="1:secret-url"} `)
	value, _, _ = strings.Cut(value, "\n")
	if seconds, err := strconv.ParseFloat(value, 64); err != nil || seconds < 0.015 {
		t.Errorf("expected duration to include both retry intervals, got %q", value)
	}
	shown := deliveryReport(t, q, true)
	if strings.Contains(shown, "private-") || !strings.Contains(shown, `requests_total{url="1:`+dst.URL+`",status_code="503"} 1`) {
		t.Fatal("showURL must expose only the origin")
	}
}

func TestDeliveryMetricsCoalescedAndDropped(t *testing.T) {
	for _, code := range []int{204, 400, 404} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			r := newReceiver(t)
			r.status.Store(int64(code))
			d := r.destination()
			d.DropInvalid = true
			q := openQueue(t, Config{Dir: t.TempDir(), Destinations: []Destination{d}, FlushInterval: time.Minute})
			for _, row := range overflowRows(3) {
				overflowWrite(t, q, row)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if err := q.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
			var blocks, dropped uint64
			label := strconv.Itoa(code)
			if code == 204 {
				blocks, label = 1, "2XX"
			} else {
				dropped = 3
			}
			report := deliveryReport(t, q, false)
			if !strings.Contains(report, `vlagent_remotewrite_requests_total{url="1:secret-url",status_code="`+label+`"} 1`) || r.requests.Load() != 1 {
				t.Fatal("expected one HTTP outcome for three coalesced packets")
			}
			checkCounter(t, q, 1, "vlagent_remotewrite_packets_dropped_total", dropped)
			checkCounter(t, q, 1, "vlagent_remotewrite_blocks_sent_total", blocks)
			checkCounter(t, q, 1, "vlagent_remotewrite_errors_total", 0)
			checkCounter(t, q, 1, "vlagent_remotewrite_retries_count_total", 0)
		})
	}
}

func TestDeliveryMetricsRateLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := openQueue(t, Config{Dir: t.TempDir(), Queues: 3, Destinations: []Destination{
			{URL: "http://127.0.0.1:1", RateLimit: 1000},
			{URL: "http://127.0.0.1:2", RateLimit: 1000, OverflowPolicy: "drop-oldest", MaxDiskBytes: 2000},
		}})
		for _, dst := range q.targets {
			dst.client.Transport = &countingTransport{}
		}
		for _, row := range overflowRows(3) {
			overflowWrite(t, q, row)
		}
		drain(t, q)
		for i := 1; i <= 2; i++ {
			checkCounter(t, q, i, "vlagent_remotewrite_queues", 3)
			checkCounter(t, q, i, "vlagent_remotewrite_rate_limit", 1000)
			checkCounter(t, q, i, "vlagent_remotewrite_rate_limit_reached_total", 2)
			checkCounter(t, q, i, "vlagent_remotewrite_blocks_sent_total", 3)
		}
	})
}

func TestDeliveryMetricsEvictedRequest(t *testing.T) {
	var calls atomic.Int32
	dst := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if calls.Add(1) == 1 {
			<-r.Context().Done()
			return
		}
		w.WriteHeader(204)
	}))
	t.Cleanup(dst.Close)
	d := Destination{URL: dst.URL, MaxDiskBytes: 200, OverflowPolicy: "drop-oldest"}
	q := openQueue(t, Config{Dir: t.TempDir(), Destinations: []Destination{newReceiver(t).destination(), d}})
	rows := overflowRows(2)
	overflowWrite(t, q, rows[0])
	eventually(t, func() bool { return calls.Load() == 1 })
	overflowWrite(t, q, rows[1])
	drain(t, q)
	checkCounter(t, q, 2, "ovagent_remote_overflow_uncertain_packets_total", 1)
	checkCounter(t, q, 2, "vlagent_remotewrite_errors_total", 0)
	checkCounter(t, q, 2, "vlagent_remotewrite_retries_count_total", 0)
	checkCounter(t, q, 2, "vlagent_remotewrite_blocks_sent_total", 1)
	if !strings.Contains(deliveryReport(t, q, false), `requests_total{url="2:secret-url",status_code="2XX"} 1`) {
		t.Fatal("only the replacement should count")
	}
}

func TestDeliveryMetricsLocalFailure(t *testing.T) {
	const key = "OV_TEST_DELIVERY_BEARER"
	t.Setenv(key, "synthetic")
	r := newReceiver(t)
	d := r.destination()
	d.Bearer.Env = key
	q := openQueue(t, Config{Dir: t.TempDir(), Destinations: []Destination{d}})
	t.Setenv(key, "")
	overflowWrite(t, q, testRow("event", "api"))
	eventually(t, func() bool {
		q.mu.Lock()
		defer q.mu.Unlock()
		return q.targets[0].retries > 0
	})
	t.Setenv(key, "rotated")
	drain(t, q)
	checkCounter(t, q, 1, "vlagent_remotewrite_errors_total", 0)
	checkCounter(t, q, 1, "vlagent_remotewrite_retries_count_total", 0)
	checkCounter(t, q, 1, "vlagent_remotewrite_blocks_sent_total", 1)
	if r.requests.Load() != 1 {
		t.Fatal("credential failure reached receiver")
	}
}
