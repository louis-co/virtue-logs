package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/app"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
	"github.com/louis-co/open-vlogs/internal/testoracle"
	collector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	logs "go.opentelemetry.io/proto/otlp/logs/v1"
	resource "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/protobuf/proto"
)

func TestReadBridgeMode(t *testing.T) {
	const source = "-readBridge.victoriaLogs=http://127.0.0.1:19430"
	for _, flag := range []string{"-storageNode=localhost", "-delete.enable", "-internaldelete.enable", "-select.disable", "-select.disablePublic", "-demo", "-readBridge.openVLogs=http://127.0.0.1:19430/", "-readBridge.victoriaLogs=", "-readBridge.openVLogs=localhost", "-storageNode.tlsInsecureSkipVerify"} {
		o, err := parseOptions(source, flag)
		if err != nil {
			t.Fatal(err)
		}
		if b, err := o.nodes.openBridge(&o.config); err == nil {
			b.Close()
			t.Fatal("unexpected bridge with", flag)
		}
	}
	o, err := parseOptions(source)
	if err != nil {
		t.Fatal(err)
	}
	b, err := o.nodes.openBridge(&o.config)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if o.config.Cluster != nil || o.config.DB != nil || !o.config.DisableInsert || !o.config.DisableRPCInsert || !o.config.DisableRPCSelect || o.config.Search.Source != b {
		t.Fatal("expected search-only mode")
	}
	o.access.Username, o.access.Password = "", ""
	a, err := app.New(o.config)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	for _, path := range []string{"/insert/jsonline", "/insert/native", "/internal/force_flush", "/delete/run_task", "/internal/rpc/insert", "/internal/rpc/select/scan", "/internal/rpc/delete/run_task", "/api/cluster/probe"} {
		w := httptest.NewRecorder()
		a.ServeHTTP(w, httptest.NewRequest("POST", path, nil))
		if w.Code != 404 && w.Code != 405 {
			t.Errorf("unexpected %s status %d", path, w.Code)
		}
	}
	for _, path := range []string{"/select/logsql/tail?query=*", "/select/tenant_ids", "/select/logsql/query?query=*"} {
		w := httptest.NewRecorder()
		a.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != 400 {
			t.Errorf("%s status %d: %s", path, w.Code, w.Body)
		}
	}
}

func startTestBridge(t *testing.T, client *http.Client, args ...string) string {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	root := filepath.Join(t.TempDir(), "must-not-exist")
	o, err := parseOptions(append(args, "-httpListenAddr="+addr, "-storageDataPath="+root)...)
	if err != nil {
		t.Fatal(err)
	}
	o.access.Username, o.access.Password = "", ""
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- o.run(ctx); close(done) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
		if _, err := os.Stat(root); !errors.Is(err, os.ErrNotExist) {
			t.Error("bridge opened local storage")
		}
	})
	base := "http://" + addr
	deadline := time.After(5 * time.Second)
	for {
		if res, err := client.Get(base + "/health"); err == nil {
			res.Body.Close()
			if res.StatusCode == 200 {
				return base
			}
		}
		select {
		case err := <-done:
			t.Fatal("bridge exited", err)
		case <-deadline:
			t.Fatal("bridge did not start")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// Run the real frontend against disjoint Open VLogs and standalone release
// data, including a resource/record label collision and equal timestamps.
func TestReadBridgeReference(t *testing.T) {
	vl, client := testoracle.Start(t)
	db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	api, err := app.New(app.Config{DB: db})
	if err != nil {
		t.Fatal(err)
	}
	defer api.Close()
	ov := httptest.NewServer(api)
	defer ov.Close()
	id := logdata.Tenant{Account: 17, Project: 23}
	start := time.Now().UTC().Truncate(time.Second).Add(-time.Minute + 123456789).UnixNano()
	stamp := func(n int64) string { return logdata.FormatTime(start + n) }
	post := func(base, path, ct string, data []byte, tenant logdata.Tenant) {
		t.Helper()
		r, err := http.NewRequestWithContext(t.Context(), "POST", base+path, bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		tenant.SetHeaders(r.Header)
		r.Header.Set("Content-Type", ct)
		res, err := client.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if res.StatusCode/100 != 2 {
			t.Fatal(path, res.StatusCode)
		}
	}
	const insert = "/insert/jsonline?_stream_fields=service,private"
	row := func(ns int64, msg, team string) string {
		return fmt.Sprintf(`{"_time":%q,"_msg":%q,"team":%q,"service":"api","private":"masked"}`+"\n", stamp(ns), msg, team)
	}
	post(vl, insert, "application/stream+json", []byte(row(-1, "before", "blue")+row(0, "old", "blue")+row(0, "old", "blue")+row(1, "excluded", "red")+row(3, "after", "blue")), id)
	post(ov.URL, insert, "application/stream+json", []byte(row(2, "new", "blue")+row(1, "excluded", "red")), id)
	for _, base := range []string{vl, ov.URL} {
		post(base, insert, "application/stream+json", []byte(row(0, "wrong tenant", "blue")), logdata.Tenant{})
	}
	attribute := func(v string) *common.KeyValue {
		return &common.KeyValue{Key: "service.name", Value: &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: v}}}
	}
	record := &logs.LogRecord{TimeUnixNano: uint64(start + 1), Body: &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: "collision"}}, Attributes: []*common.KeyValue{attribute("record")}}
	group := &logs.ResourceLogs{Resource: &resource.Resource{Attributes: []*common.KeyValue{attribute("resource")}}, ScopeLogs: []*logs.ScopeLogs{{LogRecords: []*logs.LogRecord{record}}}}
	data, err := proto.Marshal(&collector.ExportLogsServiceRequest{ResourceLogs: []*logs.ResourceLogs{group}})
	if err != nil {
		t.Fatal(err)
	}
	post(vl, "/insert/opentelemetry/v1/logs", "application/x-protobuf", data, id)
	post(vl, "/internal/force_flush", "application/stream+json", nil, id)

	policy := filepath.Join(t.TempDir(), "policy.json")
	reader, admin := rand.Text(), rand.Text()
	t.Setenv("OV_BRIDGE_TEST_READ", reader)
	t.Setenv("OV_BRIDGE_TEST_ADMIN", admin)
	if err := os.WriteFile(policy, []byte(`[
		{"token_env":"OV_BRIDGE_TEST_READ","read":true,"tenant":{"account_id":17,"project_id":23},"filters":["team:blue"],"hide":["private"]},
		{"token_env":"OV_BRIDGE_TEST_ADMIN","admin":true}
	]`), 0600); err != nil {
		t.Fatal(err)
	}
	base := startTestBridge(t, client, "-readBridge.openVLogs="+ov.URL, "-readBridge.victoriaLogs="+vl, "-auth.file="+policy)
	query := func(token, q string, lo, hi int64, extra url.Values) []map[string]string {
		t.Helper()
		if extra == nil {
			extra = url.Values{}
		}
		extra.Set("query", q)
		extra.Set("start", stamp(lo))
		extra.Set("end", stamp(hi))
		r, err := http.NewRequestWithContext(t.Context(), "POST", base+"/select/logsql/query", strings.NewReader(extra.Encode()))
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		r.Header.Set("Authorization", "Bearer "+token)
		if token == reader {
			(logdata.Tenant{}).SetHeaders(r.Header)
		} else {
			id.SetHeaders(r.Header)
		}
		res, err := client.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		body, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != 200 || res.Header.Get("VL-Partial-Response") != "false" || res.Trailer.Get("X-Open-VLogs-Error") != "" || res.Header.Get("X-Open-VLogs-Tenant") != id.String() {
			t.Fatalf("%s: HTTP %d %s (%v)", q, res.StatusCode, body, err)
		}
		if token == reader && (bytes.Contains(body, []byte("masked")) || bytes.Contains(body, []byte("private"))) {
			t.Fatal("hidden value returned")
		}
		var rows []map[string]string
		d := json.NewDecoder(bytes.NewReader(body))
		for d.More() {
			var row map[string]string
			if err := d.Decode(&row); err != nil {
				t.Fatal(err)
			}
			rows = append(rows, row)
		}
		return rows
	}
	rows := query(reader, "* | sort by (_time)", 0, 3, nil)
	if len(rows) != 3 || rows[0]["_time"] != stamp(0) || rows[1]["_msg"] != "old" || rows[2]["_msg"] != "new" || rows[2]["_time"] != stamp(2) {
		t.Fatal(rows)
	}
	for _, r := range rows {
		if r["_stream"] != `{service="api"}` || r["_stream_id"] != logdata.StreamID(id, r["_stream"]) {
			t.Fatal(r)
		}
	}
	if got := query(reader, "* | stats by (service) count() as n", 0, 3, nil); len(got) != 1 || got[0]["n"] != "3" || got[0]["service"] != "api" {
		t.Fatal(got)
	}
	if got := query(reader, "private:masked", 0, 3, nil); len(got) != 0 {
		t.Fatal(got)
	}
	if got := query(reader, "* | stats count() as n", 0, 3, url.Values{"extra_filters": {"_msg:old"}}); len(got) != 1 || got[0]["n"] != "2" {
		t.Fatal(got)
	}
	if got := query(admin, "*", 1, 2, url.Values{"extra_stream_filters": {`{"service.name":"resource"}`}}); len(got) != 1 || got[0]["service.name"] != "record" || got[0]["_msg"] != "collision" || got[0]["_time"] != stamp(1) {
		t.Fatal(got)
	}
	if got := query(admin, "*", 4, 5, nil); len(got) != 0 {
		t.Fatal(got)
	}
}

// The ordinary HTTP status must report a failure even when callers allow
// partial results and a limit pipe would have stopped after the first row.
func TestReadBridgeHTTPCompletion(t *testing.T) {
	for _, code := range []int{200, 502, 504} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/select/logsql/query" || r.Header.Get("Authorization") != "" {
					t.Error("unexpected request")
				}
				if code == 504 {
					http.Error(w, "backend unavailable", 504)
					return
				}
				id := logdata.Tenant{}
				id.SetHeaders(w.Header())
				w.Header().Set("VL-Partial-Response", "false")
				w.Header().Set("Content-Type", "application/stream+json")
				switch r.FormValue("query") {
				case "* | stats count() as bridge_count":
					fmt.Fprintln(w, `{"bridge_count":"1"}`)
				case "*":
					w.Header().Set("Trailer", "X-Open-VLogs-Error")
					fmt.Fprintf(w, `{"_msg":"first","_time":"2026-01-01T00:00:00Z","_stream":"{}","_stream_id":%q}`+"\n", logdata.StreamID(id, "{}"))
					if code == 502 {
						w.Header().Set("X-Open-VLogs-Error", "incomplete")
					}
				default:
					t.Error("forwarded user expression")
				}
			}))
			defer endpoint.Close()
			o, err := parseOptions("-readBridge.victoriaLogs=" + endpoint.URL)
			if err != nil {
				t.Fatal(err)
			}
			o.access.Username, o.access.Password = "", ""
			b, err := o.nodes.openBridge(&o.config)
			if err != nil {
				t.Fatal(err)
			}
			defer b.Close()
			a, err := app.New(o.config)
			if err != nil {
				t.Fatal(err)
			}
			defer a.Close()
			q := url.Values{"query": {"* | limit 1"}, "start": {"2026-01-01T00:00:00Z"}, "end": {"2026-01-01T00:00:01Z"}, "allow_partial_response": {"true"}}
			req := httptest.NewRequest("GET", "/select/logsql/query?"+q.Encode(), nil)
			req.Header.Set("Authorization", "Bearer "+rand.Text())
			w := httptest.NewRecorder()
			a.ServeHTTP(w, req)
			if w.Code != code || strings.Contains(w.Body.String(), "first") != (code == 200) {
				t.Fatalf("expected HTTP %d, got %d %s", code, w.Code, w.Body)
			}
		})
	}
}
