// Package architecture exercises foreign Linux server binaries under qemu-user.
// See docs/architecture-checks.md for the opt-in fixture layout.
package architecture

import (
	"bytes"
	"debug/buildinfo"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

type target struct{ arch, emulator string }

func (cpu target) binary(t *testing.T, dir string) string {
	t.Helper()
	path := filepath.Join(dir, "server-"+cpu.arch)
	info, err := buildinfo.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"GOOS": "linux", "GOARCH": cpu.arch, "CGO_ENABLED": "0"}
	switch cpu.arch {
	case "arm":
		want["GOARM"] = "5"
	case "armv7":
		want["GOARCH"], want["GOARM"] = "arm", "7"
	case "386":
		want["GO386"] = "sse2"
	case "amd64":
		want["GOAMD64"] = "v1"
	}
	for _, setting := range info.Settings {
		if v, ok := want[setting.Key]; ok && setting.Value == v {
			delete(want, setting.Key)
		}
	}
	if len(want) > 0 {
		t.Fatalf("%s: missing build settings %v", path, want)
	}
	return path
}

func TestForeignLinux(t *testing.T) {
	dir := os.Getenv("OPEN_VLOGS_TEST_QEMU_DIR")
	if dir == "" {
		t.Skip("set OPEN_VLOGS_TEST_QEMU_DIR to the Linux fixture directory")
	}
	big := target{"s390x", "qemu-s390x"}
	little := target{"386", "qemu-i386"}
	for _, writer := range []target{little, big, {"arm", "qemu-arm"}, {"armv7", "qemu-arm"}, {"amd64", "qemu-x86_64"}} {
		t.Run(writer.arch, func(t *testing.T) {
			reader := big
			if writer == big {
				reader = little
			}
			// Anchor every row to yesterday, even when a run crosses midnight.
			base := time.Now().UTC().Truncate(24 * time.Hour).Add(-12*time.Hour + 123456789)
			data := t.TempDir()
			s := launch(t, dir, writer, data)
			batch, single, want := fixture(t, base)
			s.ingest(t, batch, 513)
			s.ingest(t, single, 1)
			s.check(t, base, want)
			s.stop(t, true)

			// Prove the restart needs the WAL. Save the pre-recovery state
			// so an opposite-endian reader can independently replay it.
			partition := filepath.Join(data, "partitions", base.Format("20060102"))
			wal := read(t, filepath.Join(partition, "active.wal"))
			frames := wal
			for _, magic := range []string{"OWL3", "OWL2"} {
				if len(frames) < 16 || string(frames[:4]) != magic {
					t.Fatalf("missing %s transaction", magic)
				}
				n := 16 + int64(binary.LittleEndian.Uint32(frames[4:8]))
				if n > int64(len(frames)) {
					t.Fatalf("short %s transaction", magic)
				}
				frames = frames[n:]
			}
			if len(frames) != 0 {
				t.Fatalf("unexpected WAL tail: %d bytes", len(frames))
			}
			parts(t, partition, false)
			copyDir := t.TempDir()
			if err := os.CopyFS(copyDir, os.DirFS(data)); err != nil {
				t.Fatal(err)
			}
			t.Logf("SIGKILL: OWL3 + OWL2, %d bytes, no parts", len(wal))
			s = launch(t, dir, writer, data)
			s.check(t, base, want)
			s.stop(t, false)
			t.Logf("%s -> %s WAL verified", writer.arch, writer.arch)
			parts(t, partition, true)
			if len(read(t, filepath.Join(partition, "active.wal"))) != 0 {
				t.Fatal("expected empty WAL after graceful shutdown")
			}
			for _, step := range []struct {
				cpu          target
				path, source string
			}{{writer, data, "OVL7"}, {reader, data, "OVL7"}, {reader, copyDir, "WAL"}} {
				s = launch(t, dir, step.cpu, step.path)
				s.check(t, base, want)
				s.stop(t, false)
				t.Logf("%s -> %s %s verified", writer.arch, step.cpu.arch, step.source)
			}
		})
	}
}

func read(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func parts(t *testing.T, partition string, want bool) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(partition, "*.ovl"))
	if err != nil || (len(files) > 0) != want {
		t.Fatalf("unexpected parts: %v, %v", files, err)
	}
	for _, path := range files {
		if !bytes.HasSuffix(read(t, path), []byte("OVL7")) {
			t.Fatalf("unexpected part format: %s", path)
		}
	}
}

type server struct {
	cmd    *exec.Cmd
	base   string
	client *http.Client
}

func launch(t *testing.T, dir string, cpu target, data string) *server {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	args := []string{}
	switch cpu.arch {
	case "arm":
		args = append(args, "-cpu", "arm926")
	case "armv7":
		args = append(args, "-cpu", "cortex-a15")
	}
	args = append(args, cpu.binary(t, dir),
		"-httpListenAddr="+addr, "-storageDataPath="+data,
		"-storage.durability=sync", "-inmemoryDataFlushInterval=1h")
	cmd := exec.CommandContext(t.Context(), cpu.emulator, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	s := &server{cmd, "http://" + addr, &http.Client{Transport: &http.Transport{}, Timeout: 10 * time.Second}}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
		s.client.CloseIdleConnections()
	})
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); {
		resp, err := s.client.Get(s.base + "/health")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return s
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("%s failed to become healthy", cpu.arch)
	return nil
}

func (s *server) stop(t *testing.T, crash bool) {
	t.Helper()
	s.client.CloseIdleConnections()
	sig := syscall.SIGTERM
	if crash {
		sig = syscall.SIGKILL
	}
	if err := s.cmd.Process.Signal(sig); err != nil {
		t.Fatal(err)
	}
	timeout := time.AfterFunc(15*time.Second, func() { _ = s.cmd.Process.Kill() })
	defer timeout.Stop()
	err := s.cmd.Wait()
	if crash {
		if s.cmd.ProcessState.Sys().(syscall.WaitStatus).Signal() != sig {
			t.Fatalf("expected SIGKILL: %v", err)
		}
	} else if err != nil {
		t.Fatal(err)
	}
}

func (s *server) ingest(t *testing.T, input string, count int) {
	t.Helper()
	h, _ := s.post(t, "/insert/jsonline?_stream_fields=app", "application/stream+json", input)
	if h.Get("X-Open-VLogs-Ingested") != strconv.Itoa(count) || h.Get("X-Open-VLogs-Skipped") != "0" {
		t.Fatalf("unexpected ingest acknowledgment: %v", h)
	}
}

func (s *server) post(t *testing.T, path, typ, body string) (http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), "POST", s.base+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", typ)
	req.Header.Set("AccountID", "7")
	req.Header.Set("ProjectID", "9")
	resp, err := s.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != 200 || resp.Trailer.Get("X-Open-VLogs-Error") != "" {
		t.Fatalf("%s: %v %s %v %.256s", path, err, resp.Status, resp.Trailer, b)
	}
	return resp.Header, b
}

type row struct {
	Time    string `json:"_time"`
	Message string `json:"_msg"`
	App     string `json:"app"`
	Number  string `json:"number"`
	Stream  string `json:"_stream,omitempty"`
}

func fixture(t *testing.T, base time.Time) (string, string, map[row]int) {
	var body, single strings.Builder
	want := make(map[row]int)
	enc := json.NewEncoder(&body)
	for i := 511; i >= -2; i-- {
		n := max(0, i)
		r := row{
			Time:    base.Add(time.Duration(n)).Format(time.RFC3339Nano),
			Message: "synthetic ⚙\n\"request\"",
			App:     fmt.Sprintf("app%d", n%4),
			Number:  strconv.FormatInt(1<<40+int64(n), 10),
		}
		input := r
		if i == -2 {
			// The last duplicate arrives separately, with an equivalent UTC offset.
			input.Time = base.In(time.FixedZone("east", 3600)).Format(time.RFC3339Nano)
			enc = json.NewEncoder(&single)
		}
		if err := enc.Encode(input); err != nil {
			t.Fatal(err)
		}
		r.Stream = fmt.Sprintf(`{app="%s"}`, r.App)
		want[r]++
	}
	return body.String(), single.String(), want
}

func (s *server) check(t *testing.T, base time.Time, want map[row]int) {
	t.Helper()
	for _, width := range []time.Duration{512 * time.Nanosecond, time.Nanosecond} {
		params := url.Values{"query": {"*"}, "start": {base.Format(time.RFC3339Nano)}, "end": {base.Add(width).Format(time.RFC3339Nano)}}
		_, body := s.post(t, "/select/logsql/query", "application/x-www-form-urlencoded", params.Encode())
		dec := json.NewDecoder(bytes.NewReader(body))
		got := make(map[row]int)
		for {
			var r row
			err := dec.Decode(&r)
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			got[r]++
		}
		for r, count := range want {
			if width == time.Nanosecond && r.Time != base.Format(time.RFC3339Nano) {
				continue
			}
			if got[r] != count {
				t.Fatalf("%v window: %+v got %d, want %d; response %.256s", width, r, got[r], count, body)
			}
			delete(got, r)
		}
		for r := range got {
			t.Fatalf("%v window: unexpected row %+v", width, r)
		}
	}
}
