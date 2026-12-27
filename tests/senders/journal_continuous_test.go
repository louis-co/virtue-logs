package senders

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestReleasedJournalContinuous(t *testing.T) {
	remote := os.Getenv("OPEN_VLOGS_TEST_JOURNAL_REMOTE")
	serverBin := os.Getenv("OPEN_VLOGS_TEST_SERVER")
	upload := os.Getenv("OPEN_VLOGS_TEST_JOURNAL_UPLOAD")
	ctl := os.Getenv("OPEN_VLOGS_TEST_JOURNALCTL")
	if remote == "" || serverBin == "" || upload == "" || ctl == "" {
		t.Skip("set OPEN_VLOGS_TEST_SERVER, OPEN_VLOGS_TEST_JOURNAL_REMOTE, OPEN_VLOGS_TEST_JOURNAL_UPLOAD and OPEN_VLOGS_TEST_JOURNALCTL")
	}

	origin, _ := server(t, serverBin, "-journald.tenantID=71:33", "-journald.includeEntryMetadata")
	dir := t.TempDir()
	journals := filepath.Join(dir, "journals")
	if err := os.Mkdir(journals, 0700); err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(dir, "upload.state")
	epoch := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)
	var messages []string
	// Publish complete files atomically. Keep every older file in the watched
	// directory so that restarting from the beginning would duplicate rows.
	publish := func(batch ...string) {
		t.Helper()
		file := syntheticJournal(t, dir, remote, epoch, len(messages), batch)
		if err := os.Rename(file, filepath.Join(journals, fmt.Sprintf("batch-%d.journal", len(messages)))); err != nil {
			t.Fatal(err)
		}
		messages = append(messages, batch...)
	}
	launch := func(base string, extra ...string) *process {
		t.Helper()
		args := []string{"--directory=" + journals, "--follow=yes", "--save-state=" + state, "--url=" + base + "/insert/journald"}
		return start(t, t.TempDir(), upload, append(args, extra...), "SYSTEMD_COLORS=0", "SYSTEMD_LOG_TARGET=console")
	}
	var saved []byte
	checkpoint := func(p *process) string {
		t.Helper()
		// A visible row can precede the HTTP response and cursor rename.
		for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); {
			p.check(t)
			data, err := os.ReadFile(state)
			if err == nil && len(data) > 0 && !bytes.Equal(data, saved) {
				saved = data
				return checkJournalRows(t, origin, "33", journalStream, epoch, messages)
			}
			time.Sleep(30 * time.Millisecond)
		}
		t.Fatalf("no new checkpoint for %d messages: %s", len(messages), p.log())
		return ""
	}

	publish("online", "order 1\nqueued ✓")
	first := launch(origin)
	checkpoint(first)
	publish("order 2\nin progress", "ready")
	last := checkpoint(first)
	first.stop()

	// Observe native --save-state restart behavior before any write. The
	// failure endpoint is deliberately disconnected from Open VLogs.
	publish("order 3\nretrying ☀", "recovered")
	rejected := make(chan []string, 1)
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
		if err != nil || r.Method != "POST" || r.URL.Path != "/insert/journald/upload" {
			t.Errorf("bad journal restart request: %s %s: %v", r.Method, r.URL.Path, err)
		}
		var ids []string
		for line := range strings.SplitSeq(string(body), "\n") {
			if id, ok := strings.CutPrefix(line, "EVENT_ID="); ok {
				ids = append(ids, id)
			}
		}
		select {
		case rejected <- ids:
		default:
			t.Error("unexpected repeated upload after rejection")
		}
		http.Error(w, "synthetic pre-write failure", http.StatusServiceUnavailable)
	}))
	t.Cleanup(gateway.Close)
	failed := launch(gateway.URL)
	select {
	case <-failed.done:
	case <-time.After(15 * time.Second):
		t.Fatalf("sender did not exit on 503: %s", failed.log())
	}
	if failed.cmd.ProcessState.ExitCode() <= 0 || !strings.Contains(failed.log(), "503") {
		t.Fatalf("expected sender failure on 503: %v %s", failed.cmd.ProcessState, failed.log())
	}
	if data, err := os.ReadFile(state); err != nil || !bytes.Equal(data, saved) {
		t.Fatalf("sender checkpoint missing or changed after rejection: %v", err)
	}
	checkJournalRows(t, origin, "33", journalStream, epoch, messages[:4])

	var resume []string
	select {
	case ids := <-rejected:
		t.Logf("native --save-state restart attempted IDs %v before 503", ids)
		switch {
		case slices.Equal(ids, []string{"5", "6"}):
			// This uploader already resumes strictly after the saved entry.
		case slices.Equal(ids, []string{"4", "5", "6"}):
			// Some uploaders include the saved entry. Resolve the first unseen
			// cursor with journalctl, without editing the sender's private state.
			data := runJournalTool(t, dir, ctl, "--directory="+journals, "--no-pager", "--output=json", "--after-cursor="+last)
			var next struct {
				Cursor string `json:"__CURSOR"`
				ID     string `json:"EVENT_ID"`
			}
			if err := json.NewDecoder(bytes.NewReader(data)).Decode(&next); err != nil || next.ID != "5" || next.Cursor == "" {
				t.Fatalf("expected first unread journal entry 5: %+v, %v", next, err)
			}
			t.Log("resuming with --cursor at first unread entry from journalctl --after-cursor")
			resume = []string{"--cursor=" + next.Cursor}
		default:
			t.Fatalf("unexpected cursor continuation: %v", ids)
		}
	default:
		t.Fatal("no rejected upload")
	}

	restarted := launch(origin, resume...)
	checkpoint(restarted)
	publish("after restart", "done\n✓")
	checkpoint(restarted)
	restarted.stop()
	checkJournalRows(t, origin, "33", journalStream, epoch, messages)
}
