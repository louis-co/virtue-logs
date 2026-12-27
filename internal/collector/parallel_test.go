package collector

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func TestConcurrentQueueClaimsAndRecovery(t *testing.T) {
	r := newReceiver(t)
	var started atomic.Int32
	var rejected atomic.Bool
	gate := make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		n := started.Add(1)
		if n <= 4 {
			select {
			case <-gate:
			case <-req.Context().Done():
				return
			case <-time.After(5 * time.Second):
				w.WriteHeader(503)
				return
			}
		}
		if req.Header.Get("AccountID") == "99" && !rejected.Load() {
			w.WriteHeader(503)
			return
		}
		r.server.Config.Handler.ServeHTTP(w, req)
	}))
	t.Cleanup(server.Close)
	t.Cleanup(release)
	d := r.destination()
	d.URL = server.URL
	cfg := Config{Dir: t.TempDir(), Queues: 4, MaxBlockBytes: 160, Destinations: []Destination{d}}
	q := openQueue(t, cfg)
	if err := q.Write(t.Context(), logdata.Tenant{Account: 99}, []logdata.Row{testRow("outage", "special")}); err != nil {
		t.Fatal(err)
	}
	var rows []logdata.Row
	for i := range 40 {
		rows = append(rows, testRow(fmt.Sprintf("accepted-%d", i), "api"))
	}
	if err := q.Write(t.Context(), logdata.Tenant{Account: 7}, rows); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return started.Load() == 4 })
	q.mu.Lock()
	claimed, n := q.targets[0].claimed, len(q.targets[0].pending)
	q.mu.Unlock()
	if claimed != 4 || n != 41 {
		t.Fatal(claimed, n)
	}
	release()
	eventually(t, func() bool {
		q.mu.Lock()
		defer q.mu.Unlock()
		return len(q.targets[0].pending) == 1 && q.targets[0].claimed == 1 && q.targets[0].retries > 0
	})
	if err := stopQueue(q); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	files, err := filepath.Glob(filepath.Join(cfg.Dir, "batch-*", "*.zst"))
	if err != nil || len(files) != 1 {
		t.Fatal("unexpected retained packets", len(files), err)
	}
	rejected.Store(true)
	q = openQueue(t, cfg)
	drain(t, q)
	counts := map[string]int{}
	for _, e := range r.read() {
		counts[e.row.Fields["_msg"]]++
	}
	if len(counts) != 41 || counts["outage"] != 1 {
		t.Fatal("missing recovered rows", len(counts))
	}
	for i := range 40 {
		if counts[fmt.Sprintf("accepted-%d", i)] != 1 {
			t.Fatal("duplicate or missing row", i)
		}
	}
	if _, err := os.Stat(files[0]); !os.IsNotExist(err) {
		t.Fatal("acknowledged packet not removed")
	}
}

func TestConcurrentRateBudget(t *testing.T) {
	var mu sync.Mutex
	var at []time.Time
	var size []int64
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		at = append(at, time.Now())
		size = append(size, r.ContentLength)
		mu.Unlock()
		w.WriteHeader(204)
	}))
	t.Cleanup(s.Close)
	const rate = 1500
	q := openQueue(t, Config{Dir: t.TempDir(), Queues: 4, Destinations: []Destination{{URL: s.URL, RateLimit: rate}}})
	for range 5 {
		if err := q.Write(t.Context(), logdata.Tenant{}, []logdata.Row{testRow("rate", "web")}); err != nil {
			t.Fatal(err)
		}
	}
	drain(t, q)
	mu.Lock()
	defer mu.Unlock()
	if len(at) != 5 {
		t.Fatal(len(at))
	}
	var sent int64
	for _, n := range size[:len(size)-1] {
		sent += n
	}
	minimum := time.Duration(sent*int64(time.Second)/rate) * 3 / 4
	if elapsed := at[len(at)-1].Sub(at[0]); elapsed < minimum {
		t.Fatalf("parallel sends exceeded rate limit, elapsed %s, want at least %s", elapsed, minimum)
	}
}

func TestBoundConcurrentWorkers(t *testing.T) {
	for _, cfg := range []Config{
		{Dir: t.TempDir(), Queues: -1, Destinations: []Destination{{URL: "https://receiver.invalid"}}},
		{Dir: t.TempDir(), Queues: 33, Destinations: []Destination{{URL: "https://receiver.invalid"}}},
		{Dir: t.TempDir(), Queues: 32, Destinations: make([]Destination, 5)},
	} {
		if q, err := Open(cfg); err == nil {
			stopQueue(q)
			t.Fatal("unbounded worker config")
		}
	}
}
