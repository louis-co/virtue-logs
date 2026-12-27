package migration_test

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/migrate"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

func mirrorPort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

// This process owns the same queue directory across the simulated crash.
// No other installation, credentials or agent configuration are used.
func runMirrorAgent(t *testing.T, dir, addr, first, second, control string) func(bool) {
	t.Helper()
	cmd := exec.Command(filepath.Join(dir, "ovagent"), "-httpListenAddr="+addr, "-tmpDataPath="+filepath.Join(dir, "relay"),
		"-remoteWrite.url="+first+"/insert/multitenant/native", "-remoteWrite.url="+second+"/insert/multitenant/native",
		"-remoteWrite.queues=2", "-remoteWrite.flushInterval=25ms", "-remoteWrite.retryMinInterval=25ms",
		"-remoteWrite.retryMaxTime=200ms", "-mirrorAuthKey=env:OV_CONTROL")
	cmd.Env = []string{"HOME=" + dir, "TZ=UTC", "OV_CONTROL=" + control, "GORACE=atexit_sleep_ms=0"}
	cmd.Dir = dir
	var log bytes.Buffer
	cmd.Stderr = &log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	active := true
	stop := func(crash bool) {
		if !active {
			return
		}
		active = false
		if crash {
			_ = cmd.Process.Kill()
		} else {
			_ = cmd.Process.Signal(os.Interrupt)
		}
		select {
		case err := <-done:
			if err != nil && !crash {
				t.Error("ovagent shutdown", err)
			}
		case <-time.After(6 * time.Second):
			_ = cmd.Process.Kill()
			<-done
			t.Error("ovagent shutdown timed out")
		}
	}
	t.Cleanup(func() { stop(false) })
	client := http.Client{Timeout: time.Second, Transport: &http.Transport{}}
	defer client.CloseIdleConnections()
	for deadline := time.Now().Add(6 * time.Second); time.Now().Before(deadline); {
		select {
		case err := <-done:
			active = false
			t.Fatalf("agent failed during startup: %v %.300s", err, strings.ReplaceAll(log.String(), control, "[redacted]"))
		default:
		}
		if res, err := client.Get("http://" + addr + "/ready"); err == nil {
			res.Body.Close()
			if res.StatusCode == 200 {
				return stop
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("agent did not become ready")
	return nil
}

type mirrorOutcome struct {
	result
	Mirror *migrate.MirrorReport `json:"mirror"`
}

// A gateway holds the first query after both flushes until the test has
// submitted the next batch. No timing assumptions about the comparison.
func TestReferenceLiveMirror(t *testing.T) {
	if testing.Short() || os.Getenv("OPEN_VLOGS_TEST_REFERENCE_BINARY") == "" {
		t.Skip("set a released VictoriaLogs binary for the live mirror drill")
	}
	dir := t.TempDir()
	args := []string{"build", "-mod=readonly"}
	if os.Getenv("OPEN_VLOGS_TEST_MIRROR_RACE") == "1" {
		args = append(args, "-race")
	}
	build := exec.CommandContext(t.Context(), "go", append(args, "-o", dir, "./cmd/open-vlogs", "./cmd/ovagent", "./cmd/ovmigrate")...)
	build.Dir = filepath.Join("..", "..")
	build.Env = append(os.Environ(), "GOPROXY=off")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build %v %.300s", err, out)
	}
	src, client := testoracle.Start(t)
	back, err := url.Parse(src)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(back)
	hooks := make(chan chan struct{}, 1)
	arrived := make(chan struct{}, 1)
	via := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/select/logsql/query" {
			select {
			case proceed := <-hooks:
				arrived <- struct{}{}
				select {
				case <-proceed:
				case <-r.Context().Done():
					return
				case <-time.After(9 * time.Second):
					http.Error(w, "fixture timeout", 503)
					return
				}
			default:
			}
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(via.Close)
	destAddr := mirrorPort(t)
	stopDB := destination(t, dir, destAddr)
	relayAddr := mirrorPort(t)
	dst, relay := "http://"+destAddr, "http://"+relayAddr
	key := rand.Text()
	startRelay := func() func(bool) { return runMirrorAgent(t, dir, relayAddr, via.URL, dst, key) }
	stopRelay := startRelay()
	const tenant = "7:9"
	const other = "7:10"
	base := time.Now().Add(-4 * time.Minute).UTC().Truncate(time.Second)
	stamp := func(dt time.Duration) string { return base.Add(dt).Format(time.RFC3339Nano) }
	write := func(host, tenant, phase string, at time.Duration) {
		t.Helper()
		var buf strings.Builder
		// Two intentionally identical rows must remain two occurrences.
		for n, msg := range []string{"same", "same", "handled ✓"} {
			fmt.Fprintf(&buf, "{\"_time\":%q,\"app\":\"checkout\",\"phase\":%q,\"_msg\":%q}\n", stamp(at+time.Duration(n/2)), phase, msg)
		}
		post(t, client, host, tenant, "/insert/jsonline?_stream_fields=app", "application/stream+json", []byte(buf.String()))
	}
	read := func(host, tenant string, want ...string) {
		t.Helper()
		q := url.Values{"query": {"*"}, "start": {stamp(0)}, "end": {stamp(time.Minute)}, "allow_partial_response": {"0"}}
		raw := post(t, client, host, tenant, "/select/logsql/query", "application/x-www-form-urlencoded", []byte(q.Encode()))
		d := json.NewDecoder(bytes.NewReader(raw))
		var got, expected []string
		for {
			var row map[string]string
			if err := d.Decode(&row); err == io.EOF {
				break
			} else if err != nil {
				t.Fatal(err)
			}
			if row["_stream"] != `{app="checkout"}` || row["app"] != "checkout" {
				t.Fatal("stream labels lost", row)
			}
			got = append(got, row["phase"]+"/"+row["_msg"])
		}
		for _, phase := range want {
			expected = append(expected, phase+"/same", phase+"/same", phase+"/handled ✓")
		}
		slices.Sort(got)
		slices.Sort(expected)
		if !slices.Equal(got, expected) {
			t.Fatalf("read route %s: got %v, want %v", host, got, expected)
		}
	}

	command := func(end time.Duration, opts ...string) *exec.Cmd {
		args := []string{"-source=" + via.URL, "-destination=" + dst, "-source-tenant=" + tenant,
			"-start=" + stamp(0), "-end=" + stamp(end), "-window=15s", "-index-rows=2", "-json"}
		cmd := exec.CommandContext(t.Context(), filepath.Join(dir, "ovmigrate"), append(args, opts...)...)
		cmd.Dir = dir
		cmd.Env = []string{"HOME=" + dir, "TZ=UTC", "OVMIGRATE_RELAY_BEARER_TOKEN=" + key, "GORACE=atexit_sleep_ms=0"}
		return cmd
	}
	check := func(exit int, during func(), want int) mirrorOutcome {
		t.Helper()
		var proceed chan struct{}
		if during != nil {
			proceed = make(chan struct{})
			hooks <- proceed
		}
		cmd := command(time.Minute, "-check-mirror="+relay, "-mirror-hold=12s")
		var out, stderr bytes.Buffer
		cmd.Stdout = &out
		cmd.Stderr = &stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		if during != nil {
			select {
			case <-arrived:
				func() { defer close(proceed); during() }()
			case err := <-done:
				t.Fatalf("mirror exited before both queues drained: %v %.360s", err, stderr.String())
			case <-time.After(8 * time.Second):
				close(proceed)
				_ = cmd.Process.Kill()
				<-done
				t.Fatalf("comparison did not reach query: %.360s", stderr.String())
			}
		}
		if err := <-done; cmd.ProcessState.ExitCode() != exit || strings.Contains(out.String()+stderr.String(), key) {
			t.Fatalf("mirror exit %d want %d, err %v: %.500s", cmd.ProcessState.ExitCode(), exit, err, strings.ReplaceAll(stderr.String(), key, "[redacted]"))
		}
		lines := bytes.Split(bytes.TrimSpace(out.Bytes()), []byte("\n"))
		var o mirrorOutcome
		if err := json.Unmarshal(lines[len(lines)-1], &o); err != nil || o.Type != "summary" || o.Mode != "mirror" || o.Complete != (exit != 1) || o.Equal != (exit == 0) || o.Mirror == nil || o.Acknowledged != 0 {
			t.Fatalf("bad summary %v %+v", err, o)
		}
		if exit != 1 && (!o.Mirror.Released || o.Source != want || (exit == 0 && o.Target != want)) {
			t.Fatalf("invalid boundary %+v %+v", o, o.Mirror)
		}
		t.Logf("exit=%d rows=%d/%d pending=%d held=%d released=%t", exit, o.Source, o.Target, o.Mirror.Draining, o.Mirror.Buffered, o.Mirror.Released)
		return o
	}

	// A historical backfill precedes dual-write. Every phase has the same
	// intentional duplicate and two timestamps exactly one nanosecond apart.
	write(src, tenant, "history", time.Second)
	post(t, client, src, tenant, "/internal/force_flush", "", nil)
	if out, err := command(10*time.Second, "-write", "-state="+filepath.Join(dir, "migration.json")).CombinedOutput(); err != nil {
		t.Fatalf("backfill: %v %.400s", err, out)
	}
	write(relay, tenant, "mirrored", 11*time.Second)
	if o := check(0, func() {
		write(relay, tenant, "cutover", 20*time.Second)
		write(relay, other, "other", 20*time.Second)
		read(src, tenant, "history", "mirrored")
		read(dst, tenant, "history", "mirrored")
	}, 6); o.Mirror.Buffered != 6 {
		t.Fatal("continued writes not accounted for")
	}
	check(0, nil, 9)
	read(dst, tenant, "history", "mirrored", "cutover")
	read(dst, other, "other")

	// While the receiver is offline, the same relay still accepts and
	// mirrors the next writes to VictoriaLogs. Route reads back there.
	stopDB()
	write(relay, tenant, "outage", 24*time.Second)
	waitFor := func(base, phase string) {
		t.Helper()
		for until := time.Now().Add(6 * time.Second); time.Now().Before(until); {
			post(t, client, base, tenant, "/internal/force_flush", "", nil)
			data := post(t, client, base, tenant, "/select/logsql/query", "application/x-www-form-urlencoded", []byte("query=phase%3A%3D"+phase))
			if bytes.Contains(data, []byte(phase)) {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatal("mirror did not progress while peer was offline")
	}
	waitFor(src, "outage")
	read(src, tenant, "history", "mirrored", "cutover", "outage")
	stopDB = destination(t, dir, destAddr)
	defer stopDB()
	if o := check(0, func() { write(relay, tenant, "rollback", 28*time.Second) }, 12); o.Mirror.Buffered != 3 {
		t.Fatal("rollback input not durably accepted")
	}
	check(0, nil, 15)
	read(src, tenant, "history", "mirrored", "cutover", "outage", "rollback")

	// Killing the relay after new packets are synced invalidates the proof.
	// On restart neither receiver may miss a row or gain an extra copy.
	if o := check(1, func() {
		write(relay, tenant, "restart", 32*time.Second)
		stopRelay(true)
	}, 0); o.Mirror.Released {
		t.Fatal("lost barrier was accepted")
	}
	stopRelay = startRelay()
	check(0, nil, 18)
	for _, host := range []string{src, dst} {
		read(host, tenant, "history", "mirrored", "cutover", "outage", "rollback", "restart")
		read(host, other, "other")
		read(host, "0:0")
	}

	// A direct write that bypasses the mirror must prevent sign-off.
	write(dst, tenant, "diverged", 46*time.Second)
	if o := check(2, nil, 18); o.Excess != 3 || o.Missing != 0 || o.Target != 21 {
		t.Fatal("missed destination divergence", o)
	}
	// Bring both stores back to exact equality, then introduce a producer
	// conflict while the scan is in flight. A simple comparison of the
	// two rewritten copies would have incorrectly approved this migration.
	write(src, tenant, "diverged", 46*time.Second)
	check(0, nil, 21)
	if o := check(1, func() {
		payload := fmt.Sprintf(`{"resourceLogs":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"edge"}}]},"scopeLogs":[{"logRecords":[{"timeUnixNano":"%d","body":{"stringValue":"private-line"},"attributes":[{"key":"service.name","value":{"stringValue":"checkout"}}]}]}]}]}`, base.Add(50*time.Second).UnixNano())
		req, err := http.NewRequestWithContext(t.Context(), "POST", relay+"/v1/logs", strings.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("AccountID", "7")
		req.Header.Set("ProjectID", "9")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != 503 || resp.Header.Get("X-Open-VLogs-Ingested") != "0" || !bytes.Contains(body, []byte("conflicting stream labels")) || bytes.Contains(body, []byte("checkout")) {
			t.Fatal("conflict not safely refused", err, resp.StatusCode)
		}
	}, 0); o.Mirror.Released {
		t.Fatal("mirror approved a schema change during verification")
	}
	for _, host := range []string{src, dst} {
		post(t, client, host, tenant, "/internal/force_flush", "", nil)
		read(host, tenant, "history", "mirrored", "cutover", "outage", "rollback", "restart", "diverged")
	}
	resp, err := client.Get(relay + "/ready")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 503 {
		t.Fatal("relay still ready after conflict")
	}
	stopRelay(false)
}
