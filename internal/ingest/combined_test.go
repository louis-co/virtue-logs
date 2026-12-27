package ingest_test

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
)

// TestCombinedSenders intentionally uses a real HTTP server, a TCP sender and
// a directory reopened on disk. An adapter returning 2xx is not evidence that
// records reached the correct tenant or survived a restart.
func TestCombinedSenders(t *testing.T) {
	root := t.TempDir()
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	options := store.Options{Now: func() time.Time { return now }, DisableBackground: true}
	tenant := logdata.Tenant{Account: 17, Project: 3}
	db, err := store.Open(root, options)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s := &ingest.Server{Write: db.Write, Now: options.Now}
	mux := http.NewServeMux()
	s.RegisterJSON(mux)
	s.RegisterTelemetry(mux)
	s.RegisterJournal(mux)
	ts := httptest.NewServer(mux)
	defer ts.Close()
	synthetics := []struct{ path, media, data string }{
		{"/insert/jsonline?_msg_field=message&_stream_fields=service", "application/stream+json", `{"message":"jsonline","service":"checkout","trace":"ab123","_time":1798200000000000001}`},
		{"/insert/elasticsearch/_bulk?_msg_field=message&_time_field=@timestamp", "application/x-ndjson", `{"create":{"_index":"filebeat"}}
{"message":"elastic","@timestamp":"2026-12-25T12:00:00.000000002Z","trace":"ab123"}
`},
		{"/insert/loki/api/v1/push", "application/json", `{"streams":[{"stream":{"app":"checkout"},"values":[["1798200000000000003","loki",{"trace":"ab123"}]]}]}`},
		{"/insert/opentelemetry/v1/logs", "application/json", `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"timeUnixNano":"1798200000000000004","body":{"stringValue":"otlp"},"attributes":[{"key":"trace","value":{"stringValue":"ab123"}}]}]}]}]}`},
		{"/insert/datadog/api/v2/logs", "application/json", `[{"message":"datadog","ddtags":"trace:ab123","timestamp":1798200000000}]`},
		{"/services/collector/event", "application/json", `{"time":1798200000,"host":"api","event":"splunk","trace":"ab123"}`},
		{"/insert/journald/upload", "application/vnd.fdo.journal", "__REALTIME_TIMESTAMP=1798200000000000\n_HOSTNAME=api\nMESSAGE=journal\ntrace=ab123\n\n"},
	}
	for _, in := range synthetics {
		req, err := http.NewRequestWithContext(t.Context(), "POST", ts.URL+in.path, strings.NewReader(in.data))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", in.media)
		tenant.SetHeaders(req.Header)
		res, err := ts.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		data, _ := io.ReadAll(res.Body)
		res.Body.Close()
		if res.StatusCode >= 300 || res.Header.Get("X-Open-VLogs-Ingested") != "1" {
			t.Fatalf("%s: %d, %s, %v", in.path, res.StatusCode, data, res.Header)
		}
	}
	socket, err := s.ListenSyslog(t.Context(), ingest.SyslogConfig{Network: "tcp", Addr: "127.0.0.1:0", Tenant: tenant})
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close()
	conn, err := net.DialTimeout("tcp", socket.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = fmt.Fprint(conn, "<14>1 2026-12-25T12:00:00Z api cart 23 - - syslog\n"); err != nil {
		t.Fatal(err)
	}
	conn.Close()
	deadline := time.Now().Add(3 * time.Second)
	for db.Status().Rows != 8 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if err = socket.Close(); err != nil {
		t.Fatal(err)
	}
	ts.Close()
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = store.Open(root, options)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ids, err := db.Tenants(t.Context(), 0, 0)
	if err != nil || !slices.Equal(ids, []logdata.Tenant{tenant}) {
		t.Fatal(ids, err)
	}
	var got []string
	err = db.Scan(t.Context(), tenant, store.ScanOptions{}, func(rows []logdata.Row) error {
		for _, r := range rows {
			got = append(got, r.Fields["_msg"])
			if r.Time < now.UnixNano() || r.Time > now.UnixNano()+4 {
				t.Errorf("timestamp lost: %v", r)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(got)
	if !slices.Equal(got, []string{"datadog", "elastic", "journal", "jsonline", "loki", "otlp", "splunk", "syslog"}) {
		t.Fatalf("restored messages %q", got)
	}
	if err := db.Scan(t.Context(), logdata.Tenant{}, store.ScanOptions{}, func(rows []logdata.Row) error { t.Fatal("cross-tenant leakage"); return nil }); err != nil {
		t.Fatal(err)
	}
}
