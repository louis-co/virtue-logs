package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

func nativeReferenceHTTP(t *testing.T, client *http.Client, url string, tenant logdata.Tenant, raw []byte, compressed bool, want int) []byte {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), "POST", url, bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	tenant.SetHeaders(req.Header)
	if compressed {
		req.Header.Set("Content-Encoding", "zstd")
		req.Header.Set("Content-Type", "application/octet-stream")
	} else {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil || resp.StatusCode != want {
		t.Fatalf("%s: status %d, want %d, read error %v: %.200s", req.URL.Path, resp.StatusCode, want, err, body)
	}
	return body
}

// This direction checks our encoder against a released storage binary.
func TestNativeReferenceReceiver(t *testing.T) {
	base, client := testoracle.Start(t)
	header := logdata.Tenant{Account: 9, Project: 4}
	sender := logdata.Tenant{Account: 12, Project: 34}
	other := logdata.Tenant{Account: 5, Project: 8}
	ts := time.Now().Add(-time.Minute).UTC().Truncate(time.Second).Add(123456789 * time.Nanosecond).UnixNano()
	var rows []byte
	longHost := strings.Repeat("猫", 50)
	labels := "{env=\"canary\",host=\"" + longHost + "\"}"
	for i, id := range []logdata.Tenant{sender, other} {
		var err error
		rows, err = AppendNativeV1(rows, id, logdata.Row{Time: ts + int64(i), Fields: map[string]string{
			"_msg": []string{"event-A", "event-B"}[i], "_stream": labels, "env": "canary", "host": []string{"shadow", longHost}[i], "line": "hello\nworld",
		}})
		if err != nil {
			t.Fatal(err)
		}
	}
	body := nativeCompress(t, rows)
	for _, path := range []string{nativePath, nativeMultiPath} {
		nativeReferenceHTTP(t, client, base+path, header, body, true, 200)
	}
	nativeReferenceHTTP(t, client, base+"/insert/native", header, body, true, 400)
	nativeReferenceHTTP(t, client, base+"/internal/force_flush", header, nil, false, 200)
	for id, n := range map[logdata.Tenant]int{sender: 1, other: 1, header: 2, {}: 0} {
		resp := nativeReferenceHTTP(t, client, base+"/select/logsql/query", id, []byte("query=*"), false, 200)
		seen := map[string]bool{}
		for _, line := range bytes.Split(resp, []byte{'\n'}) {
			if len(line) == 0 {
				continue
			}
			var row map[string]string
			if err := json.Unmarshal(line, &row); err != nil {
				t.Fatal(err)
			}
			msg := row["_msg"]
			want := ts
			host, stream := "shadow", "{env=\"canary\",host=\"shadow\"}"
			if msg == "event-B" {
				want++
				host, stream = longHost, labels
			} else if msg != "event-A" {
				t.Fatal(msg)
			}
			systemFields(t, row, map[string]string{"_time": logdata.FormatTime(want), "_stream": stream, "host": host, "env": "canary", "line": "hello\nworld"})
			if seen[msg] {
				t.Fatal("unexpected duplicate", msg)
			}
			seen[msg] = true
		}
		if len(seen) != n || id == sender && !seen["event-A"] || id == other && !seen["event-B"] {
			t.Fatalf("tenant %v: %v", id, seen)
		}
	}
}

func nativeReferenceAgent(t *testing.T, target string) (string, *http.Client) {
	t.Helper()
	binary := os.Getenv("OPEN_VLOGS_TEST_VLAGENT_BINARY")
	if binary == "" {
		t.Skip("set OPEN_VLOGS_TEST_VLAGENT_BINARY to a local vlagent executable")
	}
	exe, err := filepath.Abs(binary)
	if err != nil {
		t.Fatal(err)
	}
	socket, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := socket.Addr().String()
	if err := socket.Close(); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, exe,
		"-httpListenAddr="+addr, "-tmpDataPath="+dir, "-loggerLevel=WARN",
		"-remoteWrite.flushInterval=100ms", "-remoteWrite.queues=1",
		"-remoteWrite.url="+target+"/insert/native", "-remoteWrite.headers=AccountID:7^^ProjectID:4",
		"-remoteWrite.url="+target+"/insert/multitenant/native", "-remoteWrite.headers=",
		"-remoteWrite.url="+target+"/insert/jsonline?_stream_fields=host", "-remoteWrite.headers=AccountID:5^^ProjectID:3",
		"-remoteWrite.format=native,native,jsonline",
	)
	cmd.Dir = dir
	cmd.Env = []string{"HOME=" + dir, "TZ=UTC"}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { _ = cmd.Wait(); close(done) }()
	t.Cleanup(func() {
		_ = cmd.Process.Signal(os.Interrupt)
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			_ = cmd.Process.Kill()
			<-done
		}
	})
	client := &http.Client{Transport: &http.Transport{}, Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	t.Cleanup(client.CloseIdleConnections)
	base := "http://" + addr
	timeout := time.After(10 * time.Second)
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-done:
			t.Fatalf("vlagent stopped during startup: %v", cmd.ProcessState)
		case <-timeout:
			t.Fatal("vlagent startup timed out")
		case <-tick.C:
			if res, err := client.Get(base + "/health"); err == nil {
				res.Body.Close()
				if res.StatusCode == http.StatusOK {
					return base, client
				}
			}
		}
	}
}

// This direction checks our HTTP handlers against an actual sender,
// simultaneously using single-tenant, mixed-tenant and JSONL routes.
func TestNativeReferenceSender(t *testing.T) {
	s, events := systemReceiver(t)
	mux := http.NewServeMux()
	s.RegisterNative(mux)
	s.RegisterJSON(mux)
	receiver := httptest.NewServer(mux)
	t.Cleanup(receiver.Close)
	base, client := nativeReferenceAgent(t, receiver.URL)
	incoming := []logdata.Tenant{{Account: 12, Project: 34}, {Account: 11, Project: 99}}
	expected := map[logdata.Tenant]map[string]bool{
		{Account: 7, Project: 4}: {"event-A": true, "event-B": true},
		{Account: 5, Project: 3}: {"event-A": true, "event-B": true},
		incoming[0]:              {"event-A": true}, incoming[1]: {"event-B": true},
	}
	for i, tenant := range incoming {
		data := []byte("{\"_time\":\"2026-01-02T03:04:05.123456789Z\",\"_msg\":\"" + []string{"event-A", "event-B"}[i] + "\",\"host\":\"edge\",\"service\":\"demo\"}\n")
		nativeReferenceHTTP(t, client, base+"/insert/jsonline?_stream_fields=host", tenant, data, false, 200)
	}
	for range 6 {
		e := systemNext(t, events)
		msg := e.Fields["_msg"]
		if !expected[e.Tenant][msg] {
			t.Fatalf("unexpected delivery %v %s", e.Tenant, msg)
		}
		delete(expected[e.Tenant], msg)
		systemFields(t, e.Fields, map[string]string{"_stream": "{host=\"edge\"}", "service": "demo", "host": "edge", "_time": "2026-01-02T03:04:05.123456789Z"})
	}
}
