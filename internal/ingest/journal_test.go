package ingest

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

type systemEvent struct {
	logdata.Tenant
	logdata.Row
}

func systemReceiver(t *testing.T) (*Server, <-chan systemEvent) {
	t.Helper()
	events := make(chan systemEvent, 64)
	s := &Server{Now: func() time.Time { return time.Date(2026, 1, 2, 4, 5, 6, 123456789, time.UTC) }}
	s.Write = func(ctx context.Context, tenant logdata.Tenant, rows []logdata.Row) error {
		for _, row := range rows {
			select {
			case events <- systemEvent{tenant, row}:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	return s, events
}

func systemNext(t *testing.T, events <-chan systemEvent) systemEvent {
	t.Helper()
	select {
	case e := <-events:
		return e
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for a received log")
		return systemEvent{}
	}
}

func systemFields(t *testing.T, got, want map[string]string, absent ...string) {
	t.Helper()
	for k, v := range want {
		if actual, ok := got[k]; !ok || actual != v {
			t.Errorf("%s = %q, want %q. Row: %v", k, actual, v, got)
		}
	}
	for _, k := range absent {
		if _, ok := got[k]; ok {
			t.Errorf("unexpected field %s in %v", k, got)
		}
	}
}

const journalMIME = "application/vnd.fdo.journal"

func journalServer(t *testing.T, s *Server) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	s.RegisterJournal(mux)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server
}

func journalPost(t *testing.T, server *httptest.Server, payload []byte, extra map[string]string, status int) http.Header {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+"/insert/journald/upload", bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", journalMIME)
	for k, v := range extra {
		req.Header.Set(k, v)
	}
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != status {
		t.Fatalf("journal response %d %s (%v), want status %d", resp.StatusCode, body, err, status)
	}
	return resp.Header
}

func TestJournalExportOnWire(t *testing.T) {
	s, events := systemReceiver(t)
	s.Journal.UseRemoteIP = true
	server := journalServer(t, s)
	data, err := os.ReadFile("testdata/journal-export.bin")
	if err != nil {
		t.Fatal(err)
	}
	h := journalPost(t, server, data, map[string]string{"AccountID": "42", "ProjectID": "9"}, 200)
	if h.Get("Accept-Encoding") != "zstd" || h.Get("X-Open-VLogs-Ingested") != "2" {
		t.Fatal(h)
	}
	e := systemNext(t, events)
	if e.Time != 1798200000123456000 || e.Tenant != (logdata.Tenant{Account: 42, Project: 9}) {
		t.Fatal(e)
	}
	systemFields(t, e.Fields, map[string]string{
		"_msg": "GET /catalog?lang=de failed", "level": "error", "PRIORITY": "3",
		"_PID": "3274", "CODE_LINE": "143", "remote_ip": "127.0.0.1",
		"_stream": "{_HOSTNAME=\"edge-03\",_MACHINE_ID=\"fa07bce07be041a5999be20d927c0e66\",_SYSTEMD_UNIT=\"catalog.service\"}",
	}, "MESSAGE", "__CURSOR", "__REALTIME_TIMESTAMP", "__MONOTONIC_TIMESTAMP", "__SEQNUM")
	e = systemNext(t, events)
	if e.Time != 1798200000123457000 {
		t.Fatal(e.Time)
	}
	systemFields(t, e.Fields, map[string]string{
		"_msg": "fan warning – 79 °C\n\nsensor 2\x00ramp=slow", "level": "warning", "_SENSOR": "thermal_zone1",
	}, "_SYSTEMD_UNIT")
}

func TestJournalOverridesAndCompression(t *testing.T) {
	s, events := systemReceiver(t)
	s.Journal = JournalConfig{IncludeEntryMetadata: true, Tenant: logdata.Tenant{Account: 12, Project: 34}, IgnoreFields: []string{"DROP*"}}
	server := journalServer(t, s)
	data := []byte("MESSAGE=initial\nMESSAGE=last\n__CURSOR=s=xyz\n__REALTIME_TIMESTAMP=1798200000555333\n_SOURCE_REALTIME_TIMESTAMP=1798200000333555\n_HOSTNAME=worker-7\n_SYSTEMD_UNIT=web.service\nDROP_THIS=ignore\nBAD.NAME=skip\n1INVALID=skip\nPRIORITY=6\n\n")
	journalPost(t, server, data, nil, 200)
	e := systemNext(t, events)
	if e.Tenant != s.Journal.Tenant || e.Time != 1798200000555333000 {
		t.Fatal(e)
	}
	systemFields(t, e.Fields, map[string]string{"_msg": "last", "__CURSOR": "s=xyz", "level": "info"}, "DROP_THIS", "BAD.NAME", "1INVALID")
	enc, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer enc.Close()
	journalPost(t, server, enc.EncodeAll(data, nil), map[string]string{
		"Content-Encoding": "zstd", "AccountID": "7", "VL-Time-Field": "_SOURCE_REALTIME_TIMESTAMP",
		"VL-Stream-Fields": "_HOSTNAME", "VL-Ignore-Fields": "DROP*,PRIORITY",
	}, 200)
	e = systemNext(t, events)
	if e.Tenant != (logdata.Tenant{Account: 7}) || e.Time != 1798200000333555000 {
		t.Fatal(e)
	}
	systemFields(t, e.Fields, map[string]string{
		"_stream": "{_HOSTNAME=\"worker-7\"}", "__REALTIME_TIMESTAMP": "1798200000555333", "level": "info",
	}, "_SOURCE_REALTIME_TIMESTAMP", "PRIORITY", "DROP_THIS")
}

func TestJournalStreamingPublishesBeforeEOF(t *testing.T) {
	s, events := systemReceiver(t)
	server := journalServer(t, s)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	reader, writer := io.Pipe()
	defer writer.Close()
	req, err := http.NewRequestWithContext(ctx, "POST", server.URL+"/insert/journald/upload", reader)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", journalMIME)
	done := make(chan error, 1)
	go func() {
		resp, err := server.Client().Do(req)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode != 200 {
				err = fmt.Errorf("unexpected response %d", resp.StatusCode)
			}
		}
		done <- err
	}()
	chunks := []string{"MESSAGE=alpha\n__REALTIME_TIMESTAMP=invalid\n\nMESS", "AGE=beta\n__REALTIME_TIMESTAMP=invalid\n\n"}
	for i, msg := range []string{"alpha", "beta"} {
		if _, err := io.WriteString(writer, chunks[i]); err != nil {
			t.Fatal(err)
		}
		e := systemNext(t, events)
		if e.Fields["_msg"] != msg || e.Time != s.Clock().UnixNano() {
			t.Fatal(e)
		}
	}
	writer.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestJournalMalformedAndBoundedEntries(t *testing.T) {
	s, events := systemReceiver(t)
	s.MaxLineBytes = 100
	server := journalServer(t, s)
	bin := func(n uint64, payload string) []byte {
		header := binary.LittleEndian.AppendUint64([]byte("MESSAGE\n"), n)
		return append(header, payload...)
	}
	for _, bad := range [][]byte{
		[]byte("MESSAGE\n\x01"), bin(10, "short"), bin(math.MaxUint64, "x"), bin(3, "abcX\n"),
		[]byte("MESSAGE=" + strings.Repeat("x", 100)), []byte(strings.Repeat("F=xy\n", 21)),
	} {
		journalPost(t, server, bad, nil, 400)
	}
	journalPost(t, server, []byte("MESSAGE=wrong mime"), map[string]string{"Content-Type": "text/plain"}, 400)
	if got := len(events); got != 0 {
		t.Fatalf("stored %d malformed entries", got)
	}
	h := journalPost(t, server, []byte("MESSAGE=good\n\nMESSAGE\n\x01"), nil, 400)
	if h.Get("X-Open-VLogs-Ingested") != "1" || systemNext(t, events).Fields["_msg"] != "good" {
		t.Fatal(h)
	}
	journalPost(t, server, []byte("MESSAGE=unterminated"), nil, 200)
	if systemNext(t, events).Fields["_msg"] != "unterminated" {
		t.Fatal("dropped final text field at EOF")
	}
}

func TestJournalLongLinesAndLevels(t *testing.T) {
	s, events := systemReceiver(t)
	s.MaxLineBytes = 65536
	server := journalServer(t, s)
	large := strings.Repeat("🙂", 12000)
	levels := []string{"emerg", "alert", "critical", "error", "warning", "notice", "info", "debug", "8"}
	for i, level := range levels {
		journalPost(t, server, []byte(fmt.Sprintf("PRIORITY=%d\nMESSAGE=%s\n\n", i, large)), nil, 200)
		e := systemNext(t, events)
		if e.Fields["_msg"] != large || e.Fields["level"] != level {
			t.Errorf("priority %d => %s, message length %d", i, e.Fields["level"], len(e.Fields["_msg"]))
		}
	}
}

func TestJournalStorageFailure(t *testing.T) {
	s, _ := systemReceiver(t)
	s.Write = func(context.Context, logdata.Tenant, []logdata.Row) error { return errors.New("offline") }
	journalPost(t, journalServer(t, s), []byte("MESSAGE=retry\n\n"), nil, 503)
}

func FuzzJournalEntry(f *testing.F) {
	f.Add([]byte("A=value\n\nMESSAGE=ok\n"))
	f.Add(binary.LittleEndian.AppendUint64([]byte("MESSAGE\n"), math.MaxUint64))
	f.Add([]byte("MESSAGE\n\x04\x00\x00\x00\x00\x00\x00\x00x\n\ny\n\n"))
	f.Fuzz(func(t *testing.T, data []byte) {
		in := bufio.NewReaderSize(bytes.NewReader(data), 32)
		for i := 0; i <= len(data); i++ {
			if _, err := journalEntry(in, 2048); err != nil {
				return
			}
		}
		t.Fatal("parser made no progress")
	})
}
