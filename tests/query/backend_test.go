// Package query_test compares the two shipped command-line servers over
// loopback. It intentionally imports neither the parser nor the HTTP handlers.
package query_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/testoracle"
)

type server struct {
	label, base string
	client      *http.Client
}

func local(t *testing.T) server {
	t.Helper()
	dir := t.TempDir()
	exe := filepath.Join(dir, "open-vlogs")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", exe, "./cmd/open-vlogs")
	build.Dir = filepath.Join("..", "..")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build open-vlogs: %v\n%s", err, out)
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, exe, "-httpListenAddr="+addr, "-storageDataPath="+filepath.Join(dir, "data"), "-retentionPeriod=10y", "-futureRetention=10y")
	cmd.Dir = dir
	cmd.Env = []string{"TZ=UTC", "HOME=" + dir}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan struct{})
	go func() { _ = cmd.Wait(); close(exited) }()
	t.Cleanup(func() {
		_ = cmd.Process.Signal(os.Interrupt)
		select {
		case <-exited:
		case <-time.After(3 * time.Second):
			_ = cmd.Process.Kill()
			<-exited
		}
	})
	client := &http.Client{Timeout: 6 * time.Second, Transport: &http.Transport{}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	t.Cleanup(client.CloseIdleConnections)
	s := server{"open-vlogs", "http://" + addr, client}
	deadline := time.After(10 * time.Second)
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-exited:
			t.Fatalf("open-vlogs exited: %v", cmd.ProcessState)
		case <-deadline:
			t.Fatal("open-vlogs did not become ready")
		case <-ticker.C:
			if r, err := client.Get(s.base + "/health"); err == nil {
				_ = r.Body.Close()
				if r.StatusCode == 200 {
					return s
				}
			}
		}
	}
}

type tenant struct{ account, project string }

var primary = tenant{"7", "9"}
var other = tenant{"7", "10"}

func (s server) request(t testing.TB, method, path string, scope tenant, mime, body string) *http.Response {
	t.Helper()
	r, err := http.NewRequestWithContext(t.Context(), method, s.base+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if scope.account != "" {
		r.Header.Set("AccountID", scope.account)
		r.Header.Set("ProjectID", scope.project)
	}
	if mime != "" {
		r.Header.Set("Content-Type", mime)
	}
	response, err := s.client.Do(r)
	if err != nil {
		t.Fatalf("%s %s: %v", s.label, path, err)
	}
	return response
}

func (s server) write(t testing.TB, path string, scope tenant, rows string) {
	t.Helper()
	r := s.request(t, "POST", path, scope, "application/stream+json", rows)
	defer r.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(r.Body, 1024))
	if r.StatusCode/100 != 2 {
		t.Fatalf("%s %s HTTP %d %s", s.label, path, r.StatusCode, body)
	}
}

func (s server) seed(t testing.TB) {
	t.Helper()
	input, err := os.ReadFile("testdata/events.ndjson")
	if err != nil {
		t.Fatal(err)
	}
	const path = "/insert/jsonline?_stream_fields=app,zone"
	s.write(t, path, primary, string(input))
	s.write(t, path, other, `{"_time":"2026-06-01T12:00:00.000000001Z","id":"p","app":"cart","zone":"eu","_msg":"other project"}`)
	s.write(t, path, tenant{"9", "0"}, `{"_time":"2026-06-01T12:00:00.000000001Z","id":"q","app":"cart","zone":"eu","_msg":"other account"}`)
	s.write(t, "/internal/force_flush", tenant{}, "")
}

func (s server) query(t testing.TB, method, endpoint string, v url.Values, scope tenant) *http.Response {
	t.Helper()
	path := "/select/logsql/" + endpoint
	if endpoint == "tenant_ids" {
		path = "/select/tenant_ids"
	}
	if method == "GET" {
		return s.request(t, method, path+"?"+v.Encode(), scope, "", "")
	}
	return s.request(t, "POST", path, scope, "application/x-www-form-urlencoded", v.Encode())
}

func TestRelease(t *testing.T) {
	base, client := testoracle.Start(t)
	pair := [2]server{{"VictoriaLogs", base, client}, local(t)}
	for _, s := range pair {
		s.seed(t)
	}
	for _, tc := range probes() {
		t.Run(tc.endpoint+"/"+tc.name, func(t *testing.T) {
			want := tc.observe(t, pair[0])
			got := tc.observe(t, pair[1])
			if got != want {
				t.Errorf("%s %s\nVictoriaLogs: %.1200s\nOpen VLogs: %.1200s", tc.query, tc.params, want, got)
			}
		})
	}
	t.Run("stream_ids/opaque-identifiers", func(t *testing.T) { compareIDs(t, pair) })
	t.Run("field_names/sparse-physical-coverage", func(t *testing.T) { compareCoverage(t, pair) })
	t.Run("tenant_ids/narrow-interval-coverage", func(t *testing.T) { compareTenantCoverage(t, pair) })
	t.Run("field_values/truncated-subset", func(t *testing.T) { compareTruncation(t, pair) })
	t.Run("query/context-visibility", func(t *testing.T) { compareVisibility(t, pair) })
	t.Run("query/hidden-stream-labels", func(t *testing.T) { compareHiddenLabels(t, pair) })
	t.Run("query_time_range/relative-bounds", func(t *testing.T) { compareRelativeBounds(t, pair) })
	t.Run("stats_query_range/implicit-projection-time", func(t *testing.T) { compareProjectionTime(t, pair) })
	t.Run("stats_query_range/adjacent-nanoseconds", func(t *testing.T) { compareSamplePrecision(t, pair) })
	t.Run("query/math-wall-time", func(t *testing.T) { compareMathClock(t, pair) })
	t.Run("tail/history-and-simultaneous-arrivals", func(t *testing.T) { compareTail(t, pair) })
	t.Run("tail/delayed-window", func(t *testing.T) { compareTailWindow(t, pair, "20s", "30s", 45, 35) })
	t.Run("tail/relative-at-delivery", func(t *testing.T) { compareDelayedClock(t, pair) })
	t.Run("tail/rolling-membership", func(t *testing.T) { compareTailLookup(t, pair, "member", "id:in(kind:=lookup | fields id)") })
	t.Run("tail/rolling-join", func(t *testing.T) {
		compareTailLookup(t, pair, "join", "| join by (id) (kind:=lookup | fields id,tag) inner prefix detail.")
	})
	t.Run("tail/rolling-overlap", func(t *testing.T) { compareRollingOverlap(t, pair) })
	t.Run("tail/default-window", func(t *testing.T) { compareTailWindow(t, pair, "", "", 8, 7) })
	t.Run("tail/delayed-arrivals", func(t *testing.T) { compareTailWindow(t, pair, "0s", "2s", 1, 0) })
}
