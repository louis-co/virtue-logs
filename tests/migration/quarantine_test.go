package migration_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
)

// A file smaller than the input limit expands past the JSON receiver's
// line limit. Exercise the two shipped executables and the offline recovery
// steps rather than substituting an accepting mock for the exact-write sink.
func TestAgentQuarantineRecovery(t *testing.T) {
	if testing.Short() {
		t.Skip("runs two binaries and reopens their state")
	}
	dir := t.TempDir()
	build := exec.CommandContext(t.Context(), "go", "build", "-mod=readonly", "-o", dir, "./cmd/open-vlogs", "./cmd/ovagent")
	build.Dir = filepath.Join("..", "..")
	build.Env = append(os.Environ(), "GOPROXY=off")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v %.300s", err, out)
	}
	addr := mirrorPort(t)
	base := "http://" + addr
	stopDB := destination(t, dir, addr)
	relay := mirrorPort(t)
	client := &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{}}
	defer client.CloseIdleConnections()
	file := filepath.Join(dir, "sample.log")
	event := strings.Repeat("\x01", 192<<10)
	if err := os.WriteFile(file, []byte("before\n"+event+"\nafter\n"), 0600); err != nil {
		t.Fatal(err)
	}
	start := func(held bool) func() {
		t.Helper()
		cmd := exec.Command(filepath.Join(dir, "ovagent"), "-tmpDataPath="+filepath.Join(dir, "state"), "-httpListenAddr="+relay, "-remoteWrite.url="+base, "-remoteWrite.fileQuarantineMaxBytes=1MiB", "-fileCollector.glob="+file, "-fileCollector.tenantID=7:9")
		cmd.Dir = dir
		cmd.Env = []string{"TZ=UTC", "HOME=" + dir}
		var log bytes.Buffer
		cmd.Stderr = &log
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		running := true
		stop := func() {
			if !running {
				return
			}
			running = false
			_ = cmd.Process.Signal(os.Interrupt)
			select {
			case err := <-done:
				var exit *exec.ExitError
				if held {
					if !errors.As(err, &exit) || exit.ExitCode() != 1 || !strings.Contains(log.String(), "undelivered file records") {
						t.Fatalf("unreported quarantine at exit: %v %.300s", err, log.String())
					}
				} else if err != nil {
					t.Fatalf("stopping: %v %.300s", err, log.String())
				}
			case <-time.After(8 * time.Second):
				_ = cmd.Process.Kill()
				<-done
				t.Fatal("agent did not shut down")
			}
		}
		t.Cleanup(stop)
		want, status := "ovagent_quarantine_rows 0", 200
		if held {
			want, status = "ovagent_quarantine_rows 1", 503
		}
		for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); {
			select {
			case err := <-done:
				running = false
				t.Fatalf("startup %v %.350s", err, log.String())
			default:
			}
			if res, err := client.Get("http://" + relay + "/metrics"); err == nil {
				b, _ := io.ReadAll(io.LimitReader(res.Body, 1<<20))
				res.Body.Close()
				if bytes.Contains(b, []byte(want)) {
					ready, err := client.Get("http://" + relay + "/ready")
					if err != nil {
						t.Fatal(err)
					}
					ready.Body.Close()
					if ready.StatusCode == status {
						return stop
					}
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatal("expected held row gauge and readiness")
		return nil
	}
	check := func(held int) {
		t.Helper()
		data := post(t, client, base, "7:9", "/select/logsql/query", "application/x-www-form-urlencoded", []byte("query=*"))
		got := map[string]int{}
		dec := json.NewDecoder(bytes.NewReader(data))
		for dec.More() {
			var row map[string]string
			if err := dec.Decode(&row); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(row["_stream"], "sample.log") {
				t.Fatal("missing file stream")
			}
			got[row["_msg"]]++
		}
		if got["before"] != 1 || got["after"] != 1 || got[event] != held || len(got) != 2+held {
			t.Fatalf("expected distinct neighbors and %d large events, got %d distinct messages", held, len(got))
		}
		if data := post(t, client, base, "0:0", "/select/logsql/query", "application/x-www-form-urlencoded", []byte("query=*")); len(bytes.TrimSpace(data)) != 0 {
			t.Fatal("event went to wrong tenant")
		}
	}
	start(true)()
	check(0)
	start(true)()
	check(0)
	paths, err := filepath.Glob(filepath.Join(dir, "state", "vlagent-remotewrite-data", ".ovagent-quarantine-v1", "7-9-*.native"))
	if err != nil || len(paths) != 1 {
		t.Fatalf("missing or duplicate native record: %v", err)
	}
	raw, err := os.ReadFile(paths[0])
	if err != nil {
		t.Fatal(err)
	}
	for n, b := range [][]byte{nil, raw} {
		req, err := http.NewRequestWithContext(t.Context(), "POST", base+"/insert/native?version=v1&preserve_stream_labels=1", bytes.NewReader(b))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("AccountID", "7")
		req.Header.Set("ProjectID", "9")
		req.Header.Set("Content-Type", "application/octet-stream")
		req.Header.Set(ingest.NativeExactHeader, "7:9")
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		size, err := io.Copy(io.Discard, res.Body)
		res.Body.Close()
		if err != nil || size != 0 || res.StatusCode != 200 || res.Header.Get(ingest.NativeExactHeader) != "7:9" || res.Header.Get(ingest.NativePreserveHeader) != "1" || res.Header.Get(ingest.NativeExactDurabilityHeader) != "sync" || res.Header.Get("X-Open-VLogs-Ingested") != fmt.Sprint(n) || res.Header.Get("X-Open-VLogs-Skipped") != "0" {
			t.Fatalf("missing receipt for %d rows: %d %v", n, res.StatusCode, res.Header)
		}
	}
	check(1)
	stopDB()
	destination(t, dir, addr)
	check(1)
	if err := os.Remove(paths[0]); err != nil {
		t.Fatal(err)
	}
	start(false)()
	check(1)
}
