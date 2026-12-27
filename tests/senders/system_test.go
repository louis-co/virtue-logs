package senders

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/store"
)

// The platform-specific cases need a dynamic syslog listener and a standard
// HTTP endpoint backed by the same store. Keep the data in a private directory.
func receiver(t *testing.T, clock func() time.Time) (*ingest.Server, string) {
	t.Helper()
	if clock == nil {
		clock = time.Now
	}
	db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true, Now: clock})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	mux := http.NewServeMux()
	srv := &ingest.Server{Write: db.Write, Now: clock}
	srv.RegisterJSON(mux)
	srv.RegisterTelemetry(mux)
	srv.RegisterJournal(mux)
	(&search.Server{Source: db, Now: clock}).Register(mux)
	httpd := httptest.NewServer(mux)
	t.Cleanup(httpd.Close)
	return srv, httpd.URL
}

// Capture one connection, capped at 64 KiB. Forward the original bytes to
// the real receiver so that a framing error cannot pass as a parsing success.
func observeTCP(t *testing.T, target string) (string, <-chan []byte) {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	done := make(chan []byte, 1)
	go func() {
		defer close(done)
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(15 * time.Second))
		dst, err := net.DialTimeout("tcp4", target, 2*time.Second)
		if err != nil {
			return
		}
		defer dst.Close()
		_ = dst.SetWriteDeadline(time.Now().Add(15 * time.Second))
		var buf bytes.Buffer
		_, _ = io.Copy(io.MultiWriter(dst, &buf), io.LimitReader(conn, 64<<10))
		done <- buf.Bytes()
	}()
	return strconv.Itoa(ln.Addr().(*net.TCPAddr).Port), done
}

func TestReleasedSyslog(t *testing.T) {
	for _, tc := range []struct{ output, env, file, format string }{
		{"omfwd", "RSYSLOG", "rsyslog.conf", "rfc5424"},
		{"network", "SYSLOG_NG", "syslog-ng.conf", "rfc3164"},
		{"syslog", "SYSLOG_NG", "syslog-ng.conf", "rfc5424"},
	} {
		t.Run(tc.output, func(t *testing.T) {
			prefix := "OPEN_VLOGS_TEST_" + tc.env
			bin := os.Getenv(prefix)
			if bin == "" {
				t.Skip("set " + prefix + " to a local collector executable")
			}
			dir := t.TempDir()
			input := (sender{}).input(t, dir)
			srv, base := receiver(t, nil)
			ln, err := srv.ListenSyslog(t.Context(), ingest.SyslogConfig{
				Addr: "127.0.0.1:0", Network: "tcp", Timezone: time.UTC, UseRemoteIP: true,
				Tenant: logdata.Tenant{Account: 71, Project: 20},
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := ln.Close(); err != nil {
					t.Error(err)
				}
			})
			port, wire := observeTCP(t, ln.Addr().String())
			cfg := strings.NewReplacer("@INPUT@", input, "@WORK@", dir, "@PORT@", port, "@OUTPUT@", tc.output).Replace(read(t, tc.file))
			name := write(t, dir, tc.file, cfg)
			args := []string{"-n", "-i", dir + "/rsyslog.pid", "-f", name}
			mods := os.Getenv(prefix + "_MODULES")
			if tc.env == "RSYSLOG" {
				if mods != "" {
					args = append(args, "-M", path(t, mods))
				}
			} else {
				args = []string{"-F", "-e", "--no-caps", "--no-module-discovery", "-c", "test.ctl", "-R", dir + "/test.persist", "-p", dir + "/test.pid", "-f", name}
				if mods != "" {
					args = append(args, "--module-path="+path(t, mods))
				}
			}
			var env []string
			if lib := os.Getenv("OPEN_VLOGS_TEST_SYSLOG_LIBS"); lib != "" {
				env = append(env, "DYLD_LIBRARY_PATH="+path(t, lib))
			}
			started := time.Now()
			p := start(t, dir, bin, args, env...)
			var logs []map[string]string
			for time.Since(started) < 10*time.Second {
				p.check(t)
				logs = rows(t, base, "20")
				if len(logs) >= events {
					break
				}
				time.Sleep(50 * time.Millisecond)
			}
			// rsyslogd ignores SIGINT outside debug mode.
			if tc.env == "RSYSLOG" {
				_ = p.cmd.Process.Signal(syscall.SIGTERM)
			}
			p.stop()
			var raw []byte
			select {
			case raw = <-wire:
			case <-time.After(time.Second):
				t.Fatalf("no complete syslog stream: %s", p.log())
			}
			if len(logs) != events || len(rows(t, base, "")) != 0 {
				t.Fatalf("expected %d isolated rows, got %d; wire %.180q; %s", events, len(logs), raw, p.log())
			}
			checkFrames(t, raw, tc.output == "syslog")
			ids := map[string]bool{}
			for _, row := range logs {
				if row["remote_ip"] != "127.0.0.1" || row["hostname"] != "edge-lab" || row["app_name"] != "checkout" ||
					row["format"] != tc.format || row["level"] != "error" || row["priority"] != "131" || !strings.Contains(row["_stream"], `app_name="checkout"`) {
					t.Fatalf("unexpected syslog row %#v; wire %.140q", row, raw)
				}
				stamp, err := time.Parse(time.RFC3339Nano, row["_time"])
				if err != nil || stamp.Before(started.Add(-time.Second)) || stamp.After(time.Now().Add(time.Second)) {
					t.Fatalf("timestamp %q: %v", row["_time"], err)
				}
				ids[tailEventID(t, row["_msg"])] = true
			}
			for i := 1; i <= events; i++ {
				if !ids[fmt.Sprintf("order-%d", i)] {
					t.Errorf("missing order-%d", i)
				}
			}
			t.Logf("%d TCP bytes, %d %s events", len(raw), len(logs), tc.format)
		})
	}
}

func checkFrames(t *testing.T, raw []byte, counted bool) {
	t.Helper()
	for i := 0; i < events; i++ {
		if counted {
			prefix, rest, ok := bytes.Cut(raw, []byte(" "))
			n, err := strconv.Atoi(string(prefix))
			if !ok || err != nil || n < 6 || n > len(rest) || !bytes.HasPrefix(rest[:n], []byte("<131>1 ")) {
				t.Fatalf("bad octet frame %.120q", raw)
			}
			raw = rest[n:]
		} else {
			line, rest, ok := bytes.Cut(raw, []byte("\n"))
			if !ok || !bytes.HasPrefix(line, []byte("<131>")) {
				t.Fatalf("bad line frame %.120q", raw)
			}
			raw = rest
		}
	}
	if len(raw) != 0 {
		t.Fatalf("trailing stream bytes %.120q", raw)
	}
}
