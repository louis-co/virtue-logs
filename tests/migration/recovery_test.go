// Package migration_test runs both shipped binaries and a released VictoriaLogs
// source. It checks the actual destination rows independently of ovmigrate.
package migration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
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

func destination(t *testing.T, dir, addr string) func() {
	t.Helper()
	// testing.T cancels Context before running Cleanups. Keep the server alive
	// until stop has sent SIGINT and verified its exit, even on a test failure.
	proc := exec.Command(filepath.Join(dir, "open-vlogs"), "-httpListenAddr="+addr,
		"-storageDataPath="+filepath.Join(dir, "data"), "-retentionPeriod=10y", "-futureRetention=10y")
	proc.Dir = dir
	proc.Env = []string{"TZ=UTC", "HOME=" + dir, "GORACE=atexit_sleep_ms=0"}
	var diagnostics bytes.Buffer
	proc.Stderr = &diagnostics
	if err := proc.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	var result error
	go func() { result = proc.Wait(); close(done) }()
	active := true
	stop := func() {
		if !active {
			return
		}
		active = false
		_ = proc.Process.Signal(os.Interrupt)
		select {
		case <-done:
			if result != nil {
				t.Errorf("destination exit: %v %.600s", result, diagnostics.String())
			}
		// The server allows seven seconds for active requests. A fresh
		// connection without a request can remain non-idle for five.
		case <-time.After(10 * time.Second):
			_ = proc.Process.Kill()
			<-done
			t.Errorf("destination did not stop cleanly: %.600s", diagnostics.String())
		}
	}
	t.Cleanup(stop)
	client := http.Client{Timeout: time.Second, Transport: &http.Transport{}}
	defer client.CloseIdleConnections()
	deadline := time.After(10 * time.Second)
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-done:
			t.Fatalf("destination stopped at startup: %v %.600s", proc.ProcessState, diagnostics.String())
		case <-deadline:
			t.Fatal("destination did not become ready")
		case <-tick.C:
			if r, err := client.Get("http://" + addr + "/health"); err == nil {
				_ = r.Body.Close()
				if r.StatusCode == http.StatusOK {
					return stop
				}
			}
		}
	}
}

func post(t *testing.T, client *http.Client, base, tenant, path, mime string, data []byte) []byte {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+path, bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	a, b, _ := strings.Cut(tenant, ":")
	req.Header.Set("AccountID", a)
	req.Header.Set("ProjectID", b)
	req.Header.Set("Content-Type", mime)
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(io.LimitReader(res.Body, 8<<20))
	if err != nil || res.StatusCode/100 != 2 || len(body) == 8<<20 || res.Trailer.Get("X-Open-VLogs-Error") != "" {
		t.Fatalf("fixture %s: HTTP %d, %d bytes, %v", path, res.StatusCode, len(body), err)
	}
	return body
}

type result struct {
	Type                                   string
	Mode                                   string
	Windows, Acknowledged, Missing, Excess int
	Source                                 int `json:"source_rows"`
	Target                                 int `json:"destination_rows"`
	Complete, Covered, Equal               bool
}

func TestReferenceRecoveryCommand(t *testing.T) {
	if os.Getenv("OPEN_VLOGS_TEST_REFERENCE_BINARY") == "" {
		t.Skip("set OPEN_VLOGS_TEST_REFERENCE_BINARY to run isolated release recovery")
	}
	dir := t.TempDir()
	build := exec.CommandContext(t.Context(), "go", "build", "-o", dir, "./cmd/open-vlogs", "./cmd/ovmigrate")
	build.Dir = filepath.Join("..", "..")
	build.Env = append(os.Environ(), "GOPROXY=off")
	if b, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v %s", err, b)
	}
	src, client := testoracle.Start(t)
	port, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := port.Addr().String()
	_ = port.Close()
	dst := "http://" + addr
	stop := destination(t, dir, addr)
	const sourceTenant = "7:9"
	const targetTenant = "8:10"
	const input = "/insert/jsonline?_stream_fields=app,zone"
	const ndjson = "application/stream+json"
	base := time.Date(2026, 6, 1, 12, 0, 0, 123456789, time.UTC)
	stamp := func(n int) string { return base.Add(time.Duration(n)).Format(time.RFC3339Nano) }
	encode := func(row map[string]string) []byte {
		b, err := json.Marshal(row)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	left, right := map[string]int{}, map[string]int{}
	var source, dest bytes.Buffer
	add := func(buf *bytes.Buffer, index map[string]int, id, ns int) {
		row := map[string]string{"_msg": "synthetic request ⚙\nquoted \"field\"", "id": fmt.Sprint(id),
			"app": "checkout", "zone": fmt.Sprintf("z%d", id%4), "_time": stamp(ns)}
		if id%7 == 0 {
			row["extra.flag"] = "yes"
		}
		buf.Write(encode(row))
		buf.WriteByte('\n')
		row["_stream"] = fmt.Sprintf(`{app=%q,zone=%q}`, row["app"], row["zone"])
		index[string(encode(row))]++
	}
	for i := range 4096 {
		ns := 5 * (i / 2048)
		add(&source, left, i, ns)
		if i%97 == 0 {
			add(&source, left, i, ns)
			add(&source, left, i, ns)
		}
		if i%3 == 0 {
			add(&dest, right, i, ns)
		}
		if i%257 == 0 {
			for range 4 {
				add(&dest, right, i, ns)
			}
		}
	}
	// Identical visible fields at a distinct nanosecond are separate rows.
	for i := range 7 {
		add(&dest, right, i, 1)
	}
	sentinel := map[string]int{}
	add(&source, sentinel, -10, -1)
	add(&source, sentinel, -11, 10)
	var outside bytes.Buffer
	expectedOutside := map[string]int{}
	add(&outside, expectedOutside, -1, -1)
	add(&outside, expectedOutside, -2, 10)
	dest.Write(outside.Bytes())
	post(t, client, src, sourceTenant, input, ndjson, source.Bytes())
	post(t, client, src, sourceTenant, "/internal/force_flush", ndjson, nil)
	post(t, client, dst, targetTenant, input, ndjson, dest.Bytes())
	post(t, client, dst, "8:11", input, ndjson, outside.Bytes())
	total := func(m map[string]int) int {
		n := 0
		for _, count := range m {
			n += count
		}
		return n
	}
	expected := maps.Clone(right)
	for key, n := range left {
		expected[key] = max(expected[key], n)
	}
	missing, extra := total(expected)-total(right), total(expected)-total(left)
	run := func(want int, flags ...string) result {
		t.Helper()
		args := []string{"-source", src, "-destination", dst, "-source-tenant", sourceTenant, "-destination-tenant", targetTenant,
			"-start", stamp(0), "-end", stamp(10), "-window", "5ns", "-temp-dir", dir, "-state", filepath.Join(dir, "job.json"),
			"-batch-rows", "127", "-index-rows", "128", "-json"}
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, filepath.Join(dir, "ovmigrate"), append(args, flags...)...)
		cmd.Env = []string{"TZ=UTC", "HOME=" + dir}
		cmd.Dir = dir
		var out, diag bytes.Buffer
		cmd.Stdout, cmd.Stderr = &out, &diag
		err := cmd.Run()
		var exit *exec.ExitError
		status := 0
		if errors.As(err, &exit) {
			status = exit.ExitCode()
		} else if err != nil {
			t.Fatal(err)
		}
		if status != want {
			t.Fatalf("%v exit %d wanted %d: %s", flags, status, want, diag.String())
		}
		lines := bytes.Split(bytes.TrimSpace(out.Bytes()), []byte{'\n'})
		var r result
		if len(lines) != 3 || json.Unmarshal(lines[len(lines)-1], &r) != nil || r.Type != "summary" || !r.Complete || r.Windows != 2 || r.Source != total(left) || r.Excess != extra || r.Equal {
			t.Fatalf("%v invalid summary: %+v", flags, r)
		}
		for _, line := range lines[:2] {
			var page struct {
				Before struct {
					Spill bool `json:"used_disk_index"`
				}
			}
			if json.Unmarshal(line, &page) != nil || !page.Before.Spill {
				t.Fatal("expected disk inventory on each window")
			}
		}
		if bytes.Contains(out.Bytes(), []byte("synthetic request")) {
			t.Fatal("raw rows in audit stream")
		}
		return r
	}
	if r := run(0, "-reconcile"); r.Covered || r.Missing != missing || r.Target != total(right) || r.Acknowledged != 0 {
		t.Fatalf("wrong plan: %+v", r)
	}
	if _, err := os.Stat(filepath.Join(dir, "job.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("preview left a checkpoint")
	}
	run(2, "-reconcile", "-verify")
	if r := run(0, "-reconcile", "-write"); !r.Covered || r.Missing != 0 || r.Target != total(expected) || r.Acknowledged != missing {
		t.Fatalf("wrong recovery: %+v", r)
	}
	client.CloseIdleConnections()
	stop()
	destination(t, dir, addr)
	if r := run(0, "-reconcile", "-write", "-resume"); !r.Covered || r.Acknowledged != 0 {
		t.Fatalf("resumed write: %+v", r)
	}
	run(0, "-reconcile", "-verify")
	run(2, "-verify")
	read := func(tenant string) map[string]int {
		v := url.Values{"query": {"*"}, "start": {stamp(-2)}, "end": {stamp(11)}}
		b := post(t, client, dst, tenant, "/select/logsql/query", "application/x-www-form-urlencoded", []byte(v.Encode()))
		got := map[string]int{}
		for line := range bytes.SplitSeq(bytes.TrimSpace(b), []byte{'\n'}) {
			var row map[string]string
			if err := json.Unmarshal(line, &row); err != nil || row["_stream_id"] == "" {
				t.Fatal("invalid stored row")
			}
			delete(row, "_stream_id")
			got[string(encode(row))]++
		}
		return got
	}
	finalCount := total(expected)
	maps.Copy(expected, expectedOutside)
	if !maps.Equal(read(targetTenant), expected) || !maps.Equal(read("8:11"), expectedOutside) {
		t.Fatal("independent row comparison failed after restart")
	}
	t.Logf("source=%d initially_present=%d missing=%d preserved_extras=%d final=%d", total(left), total(right), missing, extra, finalCount)
}
