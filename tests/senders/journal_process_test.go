package senders

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const journalMachine = "de330000000000000000000000000024"
const journalStream = `{_HOSTNAME="checkout-box",_MACHINE_ID="` + journalMachine + `",_SYSTEMD_UNIT="checkout.service"}`

func runJournalTool(t *testing.T, dir, exe string, args ...string) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, path(t, exe), args...)
	cmd.Dir = dir
	cmd.Env = append(environment(dir), "SYSTEMD_COLORS=0", "SYSTEMD_LOG_TARGET=console")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	data, err := cmd.Output()
	if err != nil {
		t.Fatalf("%s: %v: %.600s", filepath.Base(exe), err, stderr.String())
	}
	return data
}

func syntheticJournal(t *testing.T, dir, remote string, start time.Time, offset int, messages []string) string {
	t.Helper()
	var buf bytes.Buffer
	for j, msg := range messages {
		i := offset + j
		fmt.Fprintf(&buf, "__REALTIME_TIMESTAMP=%d\n__MONOTONIC_TIMESTAMP=%d\n_BOOT_ID=25f00000000000000000000000000001\n_MACHINE_ID=%s\n_HOSTNAME=checkout-box\n_SYSTEMD_UNIT=checkout.service\nPRIORITY=3\nEVENT_ID=%d\n", start.UnixMicro()+int64(i), 100+i, journalMachine, i+1)
		if strings.Contains(msg, "\n") {
			buf.WriteString("MESSAGE\n")
			buf.Write(binary.LittleEndian.AppendUint64(nil, uint64(len(msg))))
			buf.WriteString(msg)
		} else {
			buf.WriteString("MESSAGE=" + msg)
		}
		buf.WriteString("\n\n")
	}
	input := write(t, dir, "synthetic.export", buf.String())
	file := filepath.Join(dir, "synthetic.journal")
	runJournalTool(t, dir, remote, "--split-mode=none", "--output="+file, input)
	if st, err := os.Stat(file); err != nil || !st.Mode().IsRegular() || st.Size() == 0 {
		t.Fatal("missing synthetic journal", err)
	}
	return file
}

func checkJournalRows(t *testing.T, origin, project, stream string, start time.Time, messages []string) string {
	t.Helper()
	got := rows(t, origin, project)
	if len(got) != len(messages) {
		t.Fatalf("expected %d records in project %s, got %d: %v", len(messages), project, len(got), got)
	}
	if leaked := rows(t, origin, ""); len(leaked) != 0 {
		t.Fatalf("unexpected default tenant rows: %v", leaked)
	}
	var lastCursor string
	seen := map[int]bool{}
	for _, row := range got {
		id, err := strconv.Atoi(row["EVENT_ID"])
		if err != nil || id < 1 || id > len(messages) || seen[id] || row["_msg"] != messages[id-1] || row["_time"] != start.Add(time.Duration(id-1)*time.Microsecond).Format(time.RFC3339Nano) || row["_stream"] != stream || row["PRIORITY"] != "3" {
			t.Fatalf("unexpected or repeated journal record: %v", row)
		}
		if stream == journalStream && (row["level"] != "error" || row["__REALTIME_TIMESTAMP"] != "") {
			t.Fatal(row)
		}
		if project == "31" && row["__CURSOR"] != "" || project == "33" && row["__CURSOR"] == "" {
			t.Fatalf("unexpected cursor metadata in project %s: %v", project, row)
		}
		seen[id] = true
		if id == len(messages) {
			lastCursor = row["__CURSOR"]
		}
	}
	return lastCursor
}

// Restrict every journal reader to an explicit synthetic file. Never discover
// journals on the host. No daemon, system configuration or privileges needed.
func TestReleasedJournal(t *testing.T) {
	remote := os.Getenv("OPEN_VLOGS_TEST_JOURNAL_REMOTE")
	serverBin := os.Getenv("OPEN_VLOGS_TEST_SERVER")
	upload := os.Getenv("OPEN_VLOGS_TEST_JOURNAL_UPLOAD")
	ctl := os.Getenv("OPEN_VLOGS_TEST_JOURNALCTL")
	if remote == "" || serverBin == "" || upload == "" && ctl == "" {
		t.Skip("set OPEN_VLOGS_TEST_SERVER, OPEN_VLOGS_TEST_JOURNAL_REMOTE and OPEN_VLOGS_TEST_JOURNAL_UPLOAD or OPEN_VLOGS_TEST_JOURNALCTL")
	}
	dir := t.TempDir()
	start := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)
	messages := []string{"app online", "checkout failed\nretrying ✓", "queued=3", "ending ☀"}
	file := syntheticJournal(t, dir, remote, start, 0, messages)
	origin, _ := server(t, serverBin)
	if upload != "" {
		t.Run("upload", func(t *testing.T) {
			dest, err := url.Parse(origin)
			if err != nil {
				t.Fatal(err)
			}
			var posts, chunked atomic.Int32
			proxy := httputil.NewSingleHostReverseProxy(dest)
			proxy.Transport = local.Transport
			proxy.ModifyResponse = func(r *http.Response) error {
				if r.StatusCode != 200 || r.Header.Get("Accept-Encoding") != "zstd" {
					t.Errorf("ingest status %d, zstd offer %q", r.StatusCode, r.Header.Get("Accept-Encoding"))
				}
				return nil
			}
			gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "POST" || r.URL.Path != "/insert/journald/upload" || r.Header.Get("Content-Type") != "application/vnd.fdo.journal" {
					t.Errorf("unexpected journal upload %s %s %q", r.Method, r.URL.Path, r.Header.Get("Content-Type"))
					http.Error(w, "unexpected upload", 400)
					return
				}
				posts.Add(1)
				if slices.Contains(r.TransferEncoding, "chunked") {
					chunked.Add(1)
				}
				r.Header.Set("AccountID", "71")
				r.Header.Set("ProjectID", "31")
				proxy.ServeHTTP(w, r)
			}))
			defer gateway.Close()
			runJournalTool(t, dir, upload, "--file="+file, "--follow=no", "--url="+gateway.URL+"/insert/journald")
			if posts.Load() == 0 {
				t.Fatal("no journal upload")
			}
			t.Logf("journal uploads=%d chunked=%d", posts.Load(), chunked.Load())
			checkJournalRows(t, origin, "31", journalStream, start, messages)
		})
	}
	if ctl != "" {
		t.Run("json", func(t *testing.T) {
			data := runJournalTool(t, dir, ctl, "--file="+file, "--no-pager", "--all", "--output=json")
			req, err := http.NewRequestWithContext(t.Context(), "POST", origin+"/insert/jsonline?_msg_field=MESSAGE&_time_field=__REALTIME_TIMESTAMP&_stream_fields=_SYSTEMD_UNIT", bytes.NewReader(data))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("AccountID", "71")
			req.Header.Set("ProjectID", "32")
			req.Header.Set("Content-Type", "application/x-ndjson")
			r, err := local.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Body.Close()
			detail, _ := io.ReadAll(io.LimitReader(r.Body, 250))
			if r.StatusCode != 200 || r.Header.Get("X-Open-VLogs-Ingested") != strconv.Itoa(len(messages)) {
				t.Fatal(r.Status, string(detail))
			}
			checkJournalRows(t, origin, "32", `{_SYSTEMD_UNIT="checkout.service"}`, start, messages)
		})
	}
}
