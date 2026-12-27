package collector

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

type received struct {
	tenant logdata.Tenant
	row    logdata.Row
}
type receiver struct {
	server   *httptest.Server
	status   atomic.Int64
	requests atomic.Int64
	mu       sync.Mutex
	events   []received
}

func newReceiver(t *testing.T) *receiver {
	t.Helper()
	r := &receiver{}
	sink := ingest.Server{MaxLineBytes: 2 << 20, Write: func(_ context.Context, tenant logdata.Tenant, rows []logdata.Row) error {
		r.mu.Lock()
		defer r.mu.Unlock()
		for _, row := range rows {
			r.events = append(r.events, received{tenant, row})
		}
		return nil
	}}
	mux := http.NewServeMux()
	sink.RegisterJSON(mux)
	r.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.requests.Add(1)
		if req.Header.Get("Content-Encoding") != "zstd" || req.Method != "POST" {
			t.Errorf("unexpected protocol %s %s", req.Method, req.Header.Get("Content-Encoding"))
		}
		if code := r.status.Load(); code != 0 {
			w.WriteHeader(int(code))
			return
		}
		mux.ServeHTTP(w, req)
	}))
	t.Cleanup(r.server.Close)
	return r
}
func (r *receiver) destination() Destination {
	return Destination{URL: r.server.URL, RetryMin: 5 * time.Millisecond, RetryMax: 25 * time.Millisecond}
}
func (r *receiver) read() []received { r.mu.Lock(); defer r.mu.Unlock(); return slices.Clone(r.events) }
func testRow(msg, host string) logdata.Row {
	f := map[string]string{"_msg": msg, "host": host, "_stream_id": "origin"}
	f["_stream"] = logdata.Stream(f, []string{"host"})
	return logdata.Row{Time: time.Date(2026, 8, 3, 12, 3, 0, 123456789, time.UTC).UnixNano(), Fields: f}
}

func eventually(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for expected state")
		}
		time.Sleep(2 * time.Millisecond)
	}
}
func openQueue(t *testing.T, cfg Config) *Queue {
	t.Helper()
	q, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { stopQueue(q) })
	return q
}
func stopQueue(q *Queue) error {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return q.Shutdown(ctx)
}
func drain(t *testing.T, q *Queue) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := q.WaitEmpty(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestReplicationOutageAndRestart(t *testing.T) {
	left, right := newReceiver(t), newReceiver(t)
	right.status.Store(503)
	cfg := Config{Dir: t.TempDir(), Destinations: []Destination{left.destination(), right.destination()}, MaxBlockBytes: 165}
	q := openQueue(t, cfg)
	if _, err := Open(cfg); err == nil {
		t.Fatal("concurrent state owner")
	}
	sender := logdata.Tenant{Account: 12, Project: 34}
	input := []logdata.Row{testRow("first", "a"), testRow("second", "b"), testRow("third", "c")}
	if err := q.Write(t.Context(), sender, input); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool {
		q.mu.Lock()
		defer q.mu.Unlock()
		return right.requests.Load() >= 2 && len(q.targets[0].pending) == 0
	})
	if !q.Ready() {
		t.Fatal("outage should buffer until the limit")
	}
	if err := stopQueue(q); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := Open(Config{Dir: cfg.Dir, Destinations: []Destination{left.destination()}}); err == nil {
		t.Fatal("must not drop missing destination")
	}
	right.status.Store(0)
	slices.Reverse(cfg.Destinations)
	q = openQueue(t, cfg)
	drain(t, q)
	for _, reader := range []*receiver{left, right} {
		got := reader.read()
		if len(got) != len(input) {
			t.Fatalf("got %d records, want %d", len(got), len(input))
		}
		for i, event := range got {
			if event.tenant != sender || event.row.Time != input[i].Time || event.row.Fields["_msg"] != input[i].Fields["_msg"] || event.row.Fields["_stream"] != input[i].Fields["_stream"] || event.row.Fields["_stream_id"] == "origin" {
				t.Fatalf("event %d: %+v", i, event)
			}
		}
	}
	if input[0].Fields["_stream_id"] != "origin" {
		t.Error("mutated caller row")
	}
	if err := q.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := q.Write(t.Context(), sender, input); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	if paths, _ := filepath.Glob(filepath.Join(cfg.Dir, "batch-*")); len(paths) != 0 {
		t.Error(paths)
	}
}

func TestQueueBackpressure(t *testing.T) {
	r := newReceiver(t)
	r.status.Store(429)
	dest := r.destination()
	dest.MaxDiskBytes = 350
	q := openQueue(t, Config{Dir: t.TempDir(), Destinations: []Destination{dest}})
	accepted := 0
	for i := 0; i < 10; i++ {
		err := q.Write(t.Context(), logdata.Tenant{}, []logdata.Row{testRow(fmt.Sprintf("event-%d", i), "edge")})
		if errors.Is(err, ErrFull) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		accepted++
	}
	if accepted == 0 || accepted >= 10 || q.Ready() {
		t.Fatal(accepted, q.Ready())
	}
	q.mu.Lock()
	size := q.targets[0].pendingBytes
	q.mu.Unlock()
	if size > dest.MaxDiskBytes {
		t.Fatal(size)
	}
	r.status.Store(0)
	drain(t, q)
	if !q.Ready() || len(r.read()) != accepted {
		t.Fatal(r.read())
	}
	if err := q.Write(t.Context(), logdata.Tenant{}, []logdata.Row{testRow("after-recovery", "edge")}); err != nil {
		t.Fatal(err)
	}
	drain(t, q)
	if len(r.read()) != accepted+1 {
		t.Fatal(r.read())
	}
}

func TestShardsStableAcrossConfigurationOrder(t *testing.T) {
	a, b := newReceiver(t), newReceiver(t)
	cfg := Config{Dir: t.TempDir(), Destinations: []Destination{a.destination(), b.destination()}, Shard: true}
	var rows []logdata.Row
	for i := range 80 {
		rows = append(rows, testRow("sample", fmt.Sprintf("pod-%03d", i)))
	}
	for range 2 {
		q := openQueue(t, cfg)
		if err := q.Write(t.Context(), logdata.Tenant{}, rows); err != nil {
			t.Fatal(err)
		}
		drain(t, q)
		if err := q.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
		slices.Reverse(cfg.Destinations)
	}
	seen := map[string]bool{}
	for _, receiver := range []*receiver{a, b} {
		got := receiver.read()
		if len(got) == 0 {
			t.Fatal("empty shard")
		}
		counts := map[string]int{}
		for _, event := range got {
			counts[event.row.Fields["host"]]++
		}
		for key, count := range counts {
			if seen[key] || count != 2 {
				t.Fatal(key, count)
			}
			seen[key] = true
		}
	}
	if len(seen) != len(rows) {
		t.Fatal(len(seen))
	}
}

func TestCredentialsRedirectsAndTenantOverride(t *testing.T) {
	const env = "OVAGENT_TEST_AUTH"
	token := rand.Text()
	t.Setenv(env, token)
	var redirected, attempts atomic.Int64
	trap := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { redirected.Add(1) }))
	defer trap.Close()
	dst := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token {
			t.Error("bearer token missing")
		}
		if r.Header.Get("AccountID") != "91" || r.Header.Get("ProjectID") != "42" {
			t.Error("tenant overrides")
		}
		if attempts.Add(1) == 1 {
			http.Redirect(w, r, trap.URL, http.StatusTemporaryRedirect)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer dst.Close()
	dest := Destination{URL: dst.URL + "/logs", Bearer: Secret{Env: env}, Headers: make(http.Header), RetryMin: 5 * time.Millisecond}
	dest.Headers.Set("AccountID", "91")
	cfg := Config{Dir: t.TempDir(), Destinations: []Destination{dest}}
	q := openQueue(t, cfg)
	if err := q.Write(t.Context(), logdata.Tenant{Project: 42}, []logdata.Row{testRow("ok", "x")}); err != nil {
		t.Fatal(err)
	}
	drain(t, q)
	if attempts.Load() != 2 || redirected.Load() != 0 {
		t.Fatal(attempts.Load(), redirected.Load())
	}
}

func TestDurablePacketRejectsCorruption(t *testing.T) {
	r := newReceiver(t)
	r.status.Store(503)
	cfg := Config{Dir: t.TempDir(), Destinations: []Destination{r.destination()}}
	q := openQueue(t, cfg)
	if err := q.Write(t.Context(), logdata.Tenant{}, []logdata.Row{testRow("hello", "app")}); err != nil {
		t.Fatal(err)
	}
	stopQueue(q)
	files, err := filepath.Glob(filepath.Join(cfg.Dir, "batch-*", "*.zst"))
	if err != nil || len(files) != 1 {
		t.Fatal(err, files)
	}
	data, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	data[8] ^= 1
	if err := os.WriteFile(files[0], data, 0600); err != nil {
		t.Fatal(err)
	}
	r.status.Store(0)
	q = openQueue(t, cfg)
	eventually(t, func() bool { return !q.Ready() })
	if len(r.read()) > 0 {
		t.Fatal("sent corrupted tenant header")
	}
}

func TestEndpointValidation(t *testing.T) {
	for _, raw := range []string{"http://example.invalid/insert/native?version=v0", "http://example.invalid/insert/multitenant/native/", "file:///unused", "http://user@example.invalid", "http://%invalid"} {
		_, err := newRemote(Destination{URL: raw})
		if err == nil || strings.Contains(err.Error(), raw) {
			t.Fatalf("unexpected endpoint error %v", err)
		}
	}
	if _, err := newRemote(Destination{URL: "http://example.invalid", Bearer: Secret{Env: "OVAGENT_TEST_MISSING"}}); err == nil {
		t.Fatal("insecure destination")
	}
}

func TestMultiFormatReplicationAfterRestart(t *testing.T) {
	var down atomic.Bool
	down.Store(true)
	var mu sync.Mutex
	delivered := map[string][]received{}
	var attempts atomic.Int32
	receiver := ingest.Server{Write: func(ctx context.Context, tenant logdata.Tenant, rows []logdata.Row) error {
		mu.Lock()
		defer mu.Unlock()
		route := ctx.Value(routeKey{}).(string)
		for _, row := range rows {
			delivered[route] = append(delivered[route], received{tenant, row})
		}
		return nil
	}}
	mux := http.NewServeMux()
	receiver.RegisterNative(mux)
	receiver.RegisterJSON(mux)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		if r.Header.Get("Content-Encoding") != "zstd" {
			t.Error("expected a compressed packet")
		}
		if strings.HasSuffix(r.URL.Path, "/native") && (r.URL.Query().Get("version") != "v1" || r.Header.Get("Content-Type") != "application/octet-stream") {
			t.Error("wrong native envelope")
		}
		if down.Load() {
			w.WriteHeader(503)
			return
		}
		mux.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), routeKey{}, r.URL.Path)))
	}))
	t.Cleanup(target.Close)
	cfg := Config{Dir: t.TempDir(), Destinations: []Destination{
		{URL: target.URL + "/insert/multitenant/native"},
		{URL: target.URL, Format: "native", Headers: http.Header{"AccountID": {"101"}, "ProjectID": {"202"}}},
		{URL: target.URL + "/insert/jsonline"},
	}}
	q := openQueue(t, cfg)
	sender := logdata.Tenant{Account: 5, Project: 9}
	row := testRow("test", "resource")
	row.Fields["host"] = "shadow"
	row.Fields["record.host"] = "existing"
	if err := q.Write(t.Context(), sender, []logdata.Row{row}); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return attempts.Load() >= 3 })
	if err := stopQueue(q); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	down.Store(false)
	slices.Reverse(cfg.Destinations)
	q = openQueue(t, cfg)
	drain(t, q)
	mu.Lock()
	defer mu.Unlock()
	for route, expected := range map[string]logdata.Tenant{
		"/insert/native": {Account: 101, Project: 202}, "/insert/multitenant/native": sender, "/insert/jsonline": sender,
	} {
		events := delivered[route]
		if len(events) != 1 || events[0].tenant != expected {
			t.Fatalf("%s: %v", route, events)
		}
		f := events[0].row.Fields
		if f["host"] != "resource" || f["record.host"] != "existing" || f["record.record.host"] != "shadow" || f["_stream"] != "{host=\"resource\"}" {
			t.Fatal(f)
		}
	}
	if row.Fields["host"] != "shadow" {
		t.Fatal("mutated original record")
	}
}

type routeKey struct{}

func TestNativeDestinationValidation(t *testing.T) {
	for _, cfg := range []Destination{
		{URL: "http://127.0.0.1/insert/native", Format: "jsonline"},
		{URL: "http://127.0.0.1/insert/jsonline", Format: "native"},
		{URL: "http://127.0.0.1/insert/multitenant/native", Headers: http.Header{"AccountID": {"100"}}},
		{URL: "http://127.0.0.1/insert/native?version=v1&version=v1"},
		{URL: "http://127.0.0.1", Format: "unknown"},
	} {
		if _, err := newRemote(cfg); err == nil {
			t.Errorf("accepted %+v", cfg)
		}
	}
}
