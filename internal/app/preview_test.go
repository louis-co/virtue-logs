package app

import (
	"encoding/json"
	"maps"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

const previewPath = "/api/ingest/preview/"

func TestPreviewIsIsolated(t *testing.T) {
	at := time.Now().UTC().Truncate(time.Second).Add(-time.Minute)
	s := &ingest.Server{Now: func() time.Time { return at }, DefaultMsg: "no message", Debug: func(logdata.Tenant, logdata.Row) { t.Fatal("logged preview data") }}
	a := database(t, Config{Ingest: s})
	id := logdata.Tenant{Account: 42, Project: 5}
	type result struct {
		Tenant          string
		Parsed, Skipped int
		Rows            []map[string]string
	}
	opts := "?_msg_field=message&_stream_fields=host,service&ignore_fields=private&extra_fields=env=test"
	body := `{"message":"hello","host":"worker","service":"queue","private":"omit","nested":{"line":3}}`
	req := request{method: "POST", tenant: id, path: previewPath + "jsonline" + opts, body: body}
	w := req.call(t, a, 200)
	var preview result
	if err := json.Unmarshal(w.Body.Bytes(), &preview); err != nil || preview.Parsed != 1 || preview.Skipped != 0 || len(preview.Rows) != 1 || preview.Tenant != "42:5" || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatal(w.Body.String(), err)
	}
	row := maps.Clone(preview.Rows[0])
	if row["_time"] != logdata.FormatTime(at.UnixNano()) || row["_msg"] != "hello" || row["nested.line"] != "3" || row["env"] != "test" || row["_stream"] != `{host="worker",service="queue"}` || row["private"] != "" || row["_stream_id"] == "" {
		t.Fatal(row)
	}
	req.body = strings.Repeat(body+"\n", 1040) + "malformed\n"
	w = req.call(t, a, 200)
	if err := json.Unmarshal(w.Body.Bytes(), &preview); err != nil || preview.Parsed != 1040 || preview.Skipped != 1 || len(preview.Rows) != 10 {
		t.Fatal(preview.Parsed, preview.Skipped, err)
	}
	req.path = previewPath + "syslog"
	req.body = "<14>1 - mail app - - - message one\n<14>1 - mail app - - - message two\n"
	w = req.call(t, a, 200)
	if err := json.Unmarshal(w.Body.Bytes(), &preview); err != nil || preview.Parsed != 2 || preview.Rows[0]["hostname"] != "mail" || preview.Rows[1]["_msg"] != "message two" {
		t.Fatal(w.Body.String(), err)
	}
	if len(s.Metrics()) != 0 || a.cfg.DB.Status().Rows != 0 {
		t.Fatal("preview changed live ingestion metrics or stored rows", s.Metrics())
	}
	req.path = lineURL + opts
	req.body = body
	req.call(t, a, 200)
	text := request{path: queryURL + url.QueryEscape("*"), tenant: id}.call(t, a, 200).Body.String()
	var actual map[string]string
	if err := json.Unmarshal([]byte(text), &actual); err != nil || !maps.Equal(actual, row) {
		t.Fatalf("decoded row differs from readback: %v vs %v (%v)", row, actual, err)
	}
}

func TestPreviewAccessAndLimits(t *testing.T) {
	access := &Access{users: []Identity{{token: "admin-test", Admin: true}, {token: "tenant-test", Read: true, Write: true}}}
	a := database(t, Config{Access: access})
	req := request{method: "POST", path: previewPath + "jsonline", body: `{"_msg":"test"}`}
	req.call(t, a, 401)
	req.auth = "tenant-test"
	req.call(t, a, 403)
	req.auth = "admin-test"
	req.call(t, a, 200)
	req.method = "GET"
	req.call(t, a, 405)
	req.method = "POST"
	req.path = previewPath + "arbitrary"
	req.call(t, a, 404)
	req.path = previewPath + "jsonline?debug=1"
	req.call(t, a, 400)
	req.path = previewPath + "jsonline"
	req.headers = map[string]string{"Content-Encoding": "gzip"}
	req.call(t, a, 415)
	req.headers = nil
	req.body = strings.Repeat("x", 256<<10+1)
	req.call(t, a, 413)
	req.body = "malformed"
	req.call(t, a, 400)
	req.body = ""
	req.call(t, a, 400)
	for _, name := range []string{"native", "opentelemetry", "elasticsearch", "splunk", "datadog", "journald", "loki"} {
		req.path = previewPath + name
		req.body = "malformed"
		w := req.call(t, a, 400)
		if w.Header().Get("Content-Type") != "application/json" {
			t.Fatal(name, w.Body.String())
		}
	}
	if a.cfg.DB.Status().Rows != 0 {
		t.Fatal("wrote records on preview error")
	}
	denied := database(t, Config{DisableInsert: true})
	req.path = previewPath + "jsonline"
	req.call(t, denied, 404)
}

func TestPreviewChecksLocalTimeWindow(t *testing.T) {
	a := database(t, Config{})
	now := time.Now().UTC()
	body := ""
	for _, day := range []int{-30, 0, 30} {
		body += "{\"_msg\":\"time test\",\"_time\":\"" + now.AddDate(0, 0, day).Format(time.RFC3339Nano) + "\"}\n"
	}
	req := request{method: "POST", path: previewPath + "jsonline", body: body}
	var info struct {
		Parsed int
		Window *struct{ Expired, Future int } `json:"time_window"`
	}
	for _, target := range []*node{frontend(t, Config{}, leaf(t, Config{})), {app: a}} {
		response := req.call(t, target.app, 200)
		if err := json.Unmarshal(response.Body.Bytes(), &info); err != nil || info.Parsed != 3 {
			t.Fatal(response.Body.String())
		}
		if target.app.cfg.Cluster != nil {
			if info.Window != nil {
				t.Fatal("guessed remote storage policy")
			}
		} else if info.Window == nil || info.Window.Expired != 1 || info.Window.Future != 1 {
			t.Fatal(response.Body.String())
		}
	}
	st := a.cfg.DB.Status()
	if st.Rows != 0 || st.Expired != 0 || st.Future != 0 {
		t.Fatal(st)
	}
}

func TestOTLPPreviewReportsOverwrittenFields(t *testing.T) {
	data, err := os.ReadFile("../ingest/testdata/telemetry/collisions.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, prefix := range []bool{false, true} {
		s := &ingest.Server{OpenTelemetryConsistentPrefix: prefix}
		a := database(t, Config{Ingest: s})
		req := request{method: "POST", path: previewPath + "opentelemetry", body: string(data), headers: map[string]string{"Content-Type": "application/json"}}
		w := req.call(t, a, 200)
		var out struct {
			Collisions       []string
			Parsed           int
			ConsistentPrefix bool `json:"consistent_prefix"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		want := []string{"level", "region", "service.name", "stage"}
		if prefix {
			want = []string{"log.attribute.stage", "resource.attribute.region"}
		}
		slices.Sort(out.Collisions)
		if out.Parsed != 4 || out.ConsistentPrefix != prefix || !slices.Equal(out.Collisions, want) || len(s.Metrics()) != 0 || get(t, a, queryURL+"*") != "" {
			t.Fatal(out, s.Metrics())
		}
	}
}
