// Package operations_test exercises documented operator workflows on new,
// disposable processes. It accepts a local reference executable, never a URL.
package operations_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type engine struct {
	path       string
	apiVersion string
	reference  bool
	adminToken string
}

func TestOperatorAPI(t *testing.T) {
	if testing.Short() {
		t.Skip("operator process tests")
	}
	bin := filepath.Join(t.TempDir(), "open-vlogs")
	build := exec.CommandContext(t.Context(), "go", "build", "-mod=readonly", "-o", bin, "./cmd/open-vlogs")
	build.Dir = filepath.Join("..", "..")
	build.Env = append(os.Environ(), "GOPROXY=off")
	if data, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build %v: %s", err, data)
	}
	compare := func(t *testing.T, e engine) {
		t.Helper()
		dir := t.TempDir()
		cmd := exec.CommandContext(t.Context(), e.path, "-version")
		cmd.Dir = dir
		cmd.Env = []string{"HOME=" + dir, "TZ=UTC"}
		version, err := cmd.CombinedOutput()
		if err != nil || len(version) == 0 {
			t.Fatal("missing build version", err)
		}
		e.apiVersion = "v1.57.0" // version announced to query integrations
		if e.reference {
			switch {
			case bytes.Contains(version, []byte("-tags-v1.57.0-0-g")):
			case bytes.Contains(version, []byte("-tags-v1.56.0-0-g")):
				e.apiVersion = "v1.56.0"
			default:
				t.Skip("reference comparison accepts released VictoriaLogs v1.56.0 or v1.57.0")
			}
		}
		t.Logf("build %s", bytes.TrimSpace(version))
		t.Run("Lifecycle", e.lifecycle)
		t.Run("Admission", e.admission)
		t.Run("IngestionMetrics", e.ingestionMetrics)
		t.Run("Backfill", e.backfill)
		t.Run("DeleteQueue", e.deleteQueue)
		t.Run("RetentionLimits", e.retentionLimits)
		t.Run("RetentionMonths", e.retentionMonths)
		if !e.reference {
			t.Run("PolicyRotation", e.rotatePolicy)
			t.Run("ListenerTLS", e.listenerTLS)
		}
	}
	t.Run("OpenVLogs", func(t *testing.T) { compare(t, engine{path: bin}) })
	t.Run("VictoriaLogs", func(t *testing.T) {
		local := os.Getenv("OPEN_VLOGS_TEST_REFERENCE_BINARY")
		if local == "" {
			t.Skip("set OPEN_VLOGS_TEST_REFERENCE_BINARY to a local VictoriaLogs v1.56.0 or v1.57.0 executable")
		}
		file, err := filepath.Abs(local)
		if err != nil {
			t.Fatal(err)
		}
		compare(t, engine{path: file, reference: true})
	})
}

// Captured logs stay in memory, scoped to one process with synthetic inputs.
type logCapture struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logCapture) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}
func (l *logCapture) streamLines(label string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for line := range strings.SplitSeq(l.buf.String(), "\n") {
		if strings.Contains(line, "new stream") && strings.Contains(line, label) {
			n++
		}
	}
	return n
}

type service struct {
	engine
	base, root string
	client     *http.Client
	cmd        *exec.Cmd
	logs       logCapture
	done       chan error
}

// Reserve an ephemeral loopback port. Check the process's unique temporary
// storage path via /flags before allowing even a single mutating request.
func (e engine) start(t *testing.T, dir string, flags ...string) *service {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	s := &service{engine: e, base: "http://" + addr, root: filepath.Join(dir, "data"), done: make(chan error, 1)}
	args := []string{"-httpListenAddr=" + addr, "-storageDataPath=" + s.root}
	args = append(args, flags...)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	s.cmd = exec.CommandContext(ctx, e.path, args...)
	s.cmd.Dir = dir
	s.cmd.Env = []string{"HOME=" + dir, "TZ=UTC"}
	if e.adminToken != "" {
		s.cmd.Env = append(s.cmd.Env, "OV_TEST_ADMIN="+e.adminToken)
	}
	s.cmd.Stdout, s.cmd.Stderr = &s.logs, &s.logs
	s.client = &http.Client{Timeout: 8 * time.Second, Transport: &http.Transport{}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	if err := s.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func(cmd *exec.Cmd) { s.done <- cmd.Wait() }(s.cmd)
	t.Cleanup(func() { s.stop(t) })
	deadline := time.After(10 * time.Second)
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case err := <-s.done:
			s.cmd = nil
			t.Fatalf("server exited during startup: %v", err)
		case <-deadline:
			t.Fatal("server startup timeout")
		case <-tick.C:
			resp, err := s.client.Get(s.base + "/health")
			if err != nil {
				continue
			}
			_ = resp.Body.Close()
			if resp.StatusCode != 200 {
				continue
			}
			body := s.get(t, "/flags")
			if !bytes.Contains(body, []byte("-storageDataPath="+strconv.Quote(s.root)+"\n")) {
				t.Fatal("wrong process or storage root")
			}
			return s
		}
	}
}
func (s *service) stop(t *testing.T) {
	t.Helper()
	s.client.CloseIdleConnections()
	if s.cmd == nil {
		return
	}
	cmd := s.cmd
	s.cmd = nil
	_ = cmd.Process.Signal(os.Interrupt)
	select {
	case err := <-s.done:
		if err != nil {
			t.Errorf("server exit: %v", err)
		}
	case <-time.After(10 * time.Second):
		_ = cmd.Process.Kill()
		<-s.done
		t.Error("server shutdown timeout")
	}
}

type response struct {
	code  int
	media string
	data  []byte
}

func (s *service) call(t *testing.T, method, path, tenant, media string, body []byte, want ...int) response {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, s.base+path, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if s.adminToken != "" {
		req.Header.Set("Authorization", "Bearer "+s.adminToken)
	}
	if media != "" {
		req.Header.Set("Content-Type", media)
	}
	if tenant != "" {
		a, p, _ := strings.Cut(tenant, ":")
		req.Header.Set("AccountID", a)
		req.Header.Set("ProjectID", p)
	}
	reply, err := s.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer reply.Body.Close()
	const limit = 8 << 20
	data, err := io.ReadAll(io.LimitReader(reply.Body, limit+1))
	route := strings.SplitN(path, "?", 2)[0]
	if err != nil || len(data) > limit || reply.Trailer.Get("X-Open-VLogs-Error") != "" || reply.Header.Get("VL-Partial-Response") == "true" {
		t.Fatalf("%s incomplete reply: %v", route, err)
	}
	if !slices.Contains(want, reply.StatusCode) {
		t.Fatalf("%s %s HTTP %d, expected %v", method, route, reply.StatusCode, want)
	}
	typ, _, _ := mime.ParseMediaType(reply.Header.Get("Content-Type"))
	return response{reply.StatusCode, typ, data}
}

func (s *service) get(t *testing.T, path string) []byte {
	t.Helper()
	return s.call(t, "GET", path, "", "", nil, 200).data
}
func (s *service) post(t *testing.T, path string) response {
	t.Helper()
	return s.call(t, "POST", "/internal/"+path, "", "", nil, 200)
}
func decode[T any](t *testing.T, r response) T {
	t.Helper()
	var v T
	if r.media != "application/json" || json.Unmarshal(r.data, &v) != nil {
		t.Fatalf("expected JSON response (%s, %d bytes)", r.media, len(r.data))
	}
	return v
}

func poll(t *testing.T, label string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatal("timeout waiting for", label)
		}
		time.Sleep(60 * time.Millisecond)
	}
}

const primary = "7:9"
const other = "7:10"

type event map[string]string

func (s *service) insert(t *testing.T, tenant string, rows ...event) {
	t.Helper()
	var body bytes.Buffer
	for _, r := range rows {
		if err := json.NewEncoder(&body).Encode(r); err != nil {
			t.Fatal(err)
		}
	}
	s.call(t, "POST", "/insert/jsonline?_stream_fields=app", tenant, "application/stream+json", body.Bytes(), 200)
}

func (s *service) query(t *testing.T, tenant, filter string) []event {
	t.Helper()
	data := url.Values{"query": {filter}, "allow_partial_response": {"0"}}
	r := s.call(t, "POST", "/select/logsql/query", tenant, "application/x-www-form-urlencoded", []byte(data.Encode()), 200)
	var rows []event
	for line := range bytes.SplitSeq(bytes.TrimSpace(r.data), []byte{'\n'}) {
		if len(line) == 0 {
			continue
		}
		var v event
		if json.Unmarshal(line, &v) != nil || v["_time"] == "" || v["_stream_id"] == "" || v["_stream"] == "" {
			t.Fatal("missing event metadata")
		}
		rows = append(rows, v)
	}
	return rows
}

type samples string

// Sum a metric over all matching labels. The two stores intentionally have
// different part classes, so restrict totals to the log storage classes.
func (b samples) sum(name string, labels ...string) int {
	total := -1
lines:
	for line := range strings.SplitSeq(string(b), "\n") {
		if !strings.HasPrefix(line, name+" ") && !strings.HasPrefix(line, name+"{") {
			continue
		}
		for _, label := range labels {
			if !strings.Contains(line, label) {
				continue lines
			}
		}
		idx := strings.LastIndexByte(line, ' ')
		if idx < 0 {
			continue
		}
		n, err := strconv.ParseFloat(line[idx+1:], 64)
		if err != nil {
			continue
		}
		total = max(0, total) + int(n)
	}
	return total
}
func (s *service) metric(t *testing.T) samples {
	t.Helper()
	return samples(s.get(t, "/metrics"))
}
func (s *service) storage(m samples, name string) int {
	if s.reference {
		return m.sum(name, `type="storage/`)
	}
	return m.sum(name)
}

func (s *service) status(t *testing.T) {
	t.Helper()
	if string(bytes.TrimSpace(s.get(t, "/health"))) != "OK" || len(s.get(t, "/-/ready")) == 0 {
		t.Fatal("missing health or readiness response")
	}
	if !s.reference {
		s.get(t, "/ready")
	}
	ping := s.call(t, "GET", "/ping", "", "", nil, 204)
	if len(ping.data) != 0 {
		t.Fatal("unexpected ping body")
	}
	up := decode[struct{ Status string }](t, s.call(t, "GET", "/insert/ready", "", "", nil, 200))
	if up.Status != "ok" {
		t.Fatal("not ready for ingestion")
	}
	build := decode[struct {
		Status string
		Data   map[string]string
	}](t, s.call(t, "GET", "/select/buildinfo", "", "", nil, 200))
	if build.Status != "success" || build.Data["version"] != s.apiVersion {
		t.Fatal("missing query build version")
	}
	if !s.reference && (build.Data["product"] != "Open VLogs" || build.Data["buildVersion"] == "") {
		t.Fatal("missing local build identity")
	}
	flags := string(s.get(t, "/flags"))
	for _, want := range []string{`-delete.enable="true"`, `-retentionPeriod="7d"`, `-snapshotsMaxAge="2h"`} {
		if !strings.Contains(flags, want+"\n") {
			t.Fatalf("missing normalized flag %s", want)
		}
	}
	for _, route := range []string{"/debug/pprof/heap", "/debug/pprof/profile?seconds=1"} {
		profile := s.get(t, route)
		if !bytes.HasPrefix(profile, []byte{0x1f, 0x8b}) {
			t.Fatalf("missing compressed Go profile at %s", route)
		}
	}
	t.Logf("health and readiness OK, ping HTTP %d, query API %s, operator flags, heap and one-second CPU profiles", ping.code, build.Data["version"])
}

func id(tstamp time.Time, app, kind string, i int) event {
	return event{"_msg": fmt.Sprintf("synthetic-%s-%03d", kind, i), "_time": tstamp.UTC().Format(time.RFC3339Nano), "app": app, "kind": kind}
}
