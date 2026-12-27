package app

import (
	"context"
	"crypto/rand"
	"encoding/json"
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

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
	collector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	logs "go.opentelemetry.io/proto/otlp/logs/v1"
	resource "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func database(t *testing.T, cfg Config) *App {
	t.Helper()
	db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	cfg.DB = db
	a, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := a.Close(); err != nil {
			t.Error(err)
		}
	})
	return a
}

type request struct {
	path, body, method, auth string
	headers                  map[string]string
	tenant                   logdata.Tenant
}

func (x request) call(t *testing.T, a *App, code int) *httptest.ResponseRecorder {
	t.Helper()
	m := x.method
	if m == "" {
		m = http.MethodGet
	}
	r := httptest.NewRequest(m, x.path, strings.NewReader(x.body))
	if x.auth != "" {
		r.Header.Set("Authorization", "Bearer "+x.auth)
	}
	if x.tenant != (logdata.Tenant{}) {
		x.tenant.SetHeaders(r.Header)
	}
	for k, v := range x.headers {
		r.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	a.ServeHTTP(w, r)
	if w.Code != code {
		t.Fatalf("%s %s: got %d, want %d: %.300s", m, strings.Split(x.path, "?")[0], w.Code, code, w.Body.String())
	}
	return w
}
func get(t *testing.T, a *App, p string) string {
	return request{path: p}.call(t, a, 200).Body.String()
}

const queryURL = "/select/logsql/query?query="
const lineURL = "/insert/jsonline"

func TestEmbeddedAndIsolated(t *testing.T) {
	a := database(t, Config{Demo: true})
	if u := (request{path: "/"}).call(t, a, 307).Header().Get("Location"); u != "/select/vmui/?sample=1" {
		t.Fatal(u)
	}
	html := request{path: "/select/vmui/"}.call(t, a, 200)
	if !strings.Contains(html.Body.String(), "Log explorer") || !strings.Contains(html.Header().Get("Content-Security-Policy"), "connect-src 'self'") {
		t.Fatal("missing explorer or policy")
	}
	for _, asset := range []string{"app.js", "style.css", "ui.js", "geist.woff2", "mark.svg"} {
		if len(get(t, a, "/select/vmui/"+asset)) < 100 {
			t.Fatal(asset)
		}
	}
	if info := get(t, a, "/select/buildinfo"); !strings.Contains(info, Version) || !strings.Contains(info, "Open VLogs") {
		t.Fatal(info)
	}
	request{path: lineURL, method: "POST", body: jsonEvent("mine")}.call(t, a, 200)
	const q = queryURL + "*&limit=1"
	w := request{path: q, headers: map[string]string{"X-Open-VLogs-Workspace": "sample"}}.call(t, a, 200)
	if !strings.Contains(w.Body.String(), `"synthetic":"true"`) || w.Header().Get("X-Open-VLogs-Workspace") != "sample" {
		t.Error(w.Body)
	}
	if got := get(t, a, q); !strings.Contains(got, "mine") || strings.Contains(got, "synthetic") {
		t.Error(got)
	}
	request{path: lineURL, method: "POST", body: jsonEvent("never write this"), headers: map[string]string{"X-Open-VLogs-Workspace": "sample"}}.call(t, a, 400)
	if a.cfg.DB.Status().Rows != 1 {
		t.Fatal("sample altered production data")
	}
	if got := get(t, a, "/metrics"); !strings.Contains(got, "vl_storage_rows 1\n") || !strings.Contains(got, "vl_rows_ingested_total{type=\"jsonline\"} 1\n") {
		t.Error(got)
	}
}
func jsonEvent(msg string) string {
	raw, _ := json.Marshal(map[string]string{"_msg": msg, "team": "foreign", "secret.code": "masked"})
	return string(raw)
}
func TestRolesAndCSRF(t *testing.T) {
	for _, c := range []Config{{DisableInsert: true}, {DisableSelect: true}, {}} {
		a := database(t, c)
		if c.DisableInsert {
			request{path: lineURL, method: "POST"}.call(t, a, 404)
		}
		if c.DisableSelect {
			request{path: queryURL + "*"}.call(t, a, 404)
			request{path: "/"}.call(t, a, 404)
		}
		request{path: "/delete/run_task", method: "POST"}.call(t, a, 404)
		request{path: "/internal/force_flush", method: "POST", headers: map[string]string{"Sec-Fetch-Site": "cross-site"}}.call(t, a, 403)
	}
}
func TestPartitionsSnapshotsAndTenantDelete(t *testing.T) {
	a := database(t, Config{EnableDelete: true})
	foreign := logdata.Tenant{Account: 1}
	for _, tenant := range []logdata.Tenant{{}, foreign} {
		request{path: lineURL, tenant: tenant, method: "POST", body: jsonEvent("keep") + "\n" + jsonEvent("erase") + "\n"}.call(t, a, 200)
	}
	post := func(path string, code int) string {
		return request{method: "POST", path: "/internal/" + path}.call(t, a, code).Body.String()
	}
	post("force_flush", 200)
	post("force_merge?partition_prefix=not-a-date", 400)
	var snapshots, days []string
	if err := json.Unmarshal([]byte(post("partition/snapshot/create", 200)), &snapshots); err != nil || len(snapshots) == 0 {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(post("partition/list", 200)), &days); err != nil || len(days) == 0 {
		t.Fatal(err)
	}
	for _, day := range days {
		post("partition/detach?name="+day, 200)
	}
	if got := get(t, a, queryURL+"*"); got != "" {
		t.Fatal(got)
	}
	for _, day := range days {
		post("partition/attach?name="+day, 200)
	}
	post("partition/attach?name=..", 400)
	post("partition/snapshot/delete?path=..", 400)
	request{path: "/delete/run_task?filter=*%20%7C%20limit%201", method: "POST"}.call(t, a, 400)
	w := request{path: "/delete/run_task?filter=erase", method: "POST"}.call(t, a, 200)
	if !strings.Contains(w.Body.String(), "task_id") {
		t.Fatal(w.Body)
	}
	waitForDeletes(t, a, logdata.Tenant{})
	if got := get(t, a, queryURL+"*"); !strings.Contains(got, "keep") || strings.Contains(got, "erase") {
		t.Fatal(got)
	}
	if got := (request{path: queryURL + "*", tenant: foreign}).call(t, a, 200).Body.String(); !strings.Contains(got, "erase") {
		t.Fatal(got)
	}
	for _, name := range snapshots {
		post("partition/snapshot/delete?path="+url.QueryEscape(name), 204)
	}
	if listed := post("partition/snapshot/list", 200); strings.TrimSpace(listed) != "[]" {
		t.Fatal(listed)
	}
	if listed := get(t, a, "/delete/active_tasks"); strings.TrimSpace(listed) != "[]" {
		t.Fatal(listed)
	}
}

func testPolicy(t *testing.T) (*Access, string, string, string) {
	t.Helper()
	read, write, admin := rand.Text(), rand.Text(), rand.Text()
	t.Setenv("OV_TEST_READ", read)
	t.Setenv("OV_TEST_WRITE", write)
	t.Setenv("OV_TEST_ADMIN", admin)
	f := filepath.Join(t.TempDir(), "policy.json")
	data := `[
	  {"token_env":"OV_TEST_READ","read":true,"tenant":{"account_id":9,"project_id":2},"filters":["team:blue"],"hide":["secret.*"]},
	  {"token_env":"OV_TEST_WRITE","write":true,"tenant":{"account_id":9,"project_id":2},"extra_fields":{"team":"blue"}},
	  {"token_env":"OV_TEST_ADMIN","admin":true}
	]`
	if err := os.WriteFile(f, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	ac := &Access{}
	if err := ac.Load(f); err != nil {
		t.Fatal(err)
	}
	return ac, read, write, admin
}
func TestPolicy(t *testing.T) {
	ac, read, write, admin := testPolicy(t)
	a := database(t, Config{Access: ac, EnableDelete: true})
	pinned := logdata.Tenant{Account: 9, Project: 2}
	other := logdata.Tenant{Account: 6, Project: 1}
	get(t, a, "/health")
	request{path: queryURL + "*"}.call(t, a, 401)
	request{path: queryURL + "*", auth: write}.call(t, a, 403)
	request{path: lineURL, method: "POST", auth: read}.call(t, a, 403)
	for _, path := range []string{"/metrics", "/flags", "/internal/force_flush", "/delete/active_tasks", "/select/tenant_ids"} {
		request{path: path, auth: read}.call(t, a, 403)
	}
	request{path: "/select/buildinfo", auth: read}.call(t, a, 200)
	for _, q := range []string{"ignore_fields=t*", "_time_field=team", "_msg_field=team", "decolorize_fields=team"} {
		request{path: lineURL + "?" + q, auth: write, method: "POST", body: jsonEvent("masked")}.call(t, a, 403)
	}
	request{path: lineURL + "?_stream_fields=team,secret.code&extra_fields=team%3Dwrong&debug=1", method: "POST", auth: write, tenant: other, body: jsonEvent("permitted")}.call(t, a, 200)
	request{path: lineURL, method: "POST", auth: admin, tenant: pinned, body: jsonEvent("unauthorized")}.call(t, a, 200)
	request{path: lineURL, method: "POST", auth: admin, tenant: other, body: jsonEvent("offsite")}.call(t, a, 200)
	for _, q := range []string{"*", "* | union (*)", "permitted | stream_context before 2 after 2", "options(ignore_global_time_filter=true) *"} {
		got := request{path: queryURL + url.QueryEscape(q), auth: read, tenant: other}.call(t, a, 200).Body.String()
		for _, denied := range []string{"wrong", "offsite", "masked", "secret.code", "foreign", "unauthorized"} {
			if strings.Contains(got, denied) {
				t.Errorf("disclosed %s", denied)
			}
		}
		if !strings.Contains(got, "permitted") || !strings.Contains(got, "blue") {
			t.Error("authorized row missing")
		}
	}
	if got := (request{path: "/api/workspace", auth: read}).call(t, a, 200).Body.String(); strings.Contains(got, "storage") || !strings.Contains(got, "\"account_id\":9") {
		t.Error(got)
	}
	if got := (request{path: queryURL + "*", tenant: pinned, auth: admin}).call(t, a, 200).Body.String(); !strings.Contains(got, "unauthorized") || !strings.Contains(got, "masked") {
		t.Error("administrator cannot see own tenant")
	}
}
func TestBasicAndEndpointKeys(t *testing.T) {
	key := rand.Text()
	ac := &Access{Username: "tester", Password: rand.Text(), EndpointKeys: map[string]string{"/metrics": key}}
	a := database(t, Config{Access: ac, Flags: map[string]string{"httpAuth.password": key, "tlsKeyFile": key, "partitionAuthKey": key, "retentionPeriod": "10d"}})
	request{path: "/metrics"}.call(t, a, 403)
	get(t, a, "/metrics?authKey="+url.QueryEscape(key))
	r := httptest.NewRequest("GET", "/flags", nil)
	r.SetBasicAuth(ac.Username, ac.Password)
	w := httptest.NewRecorder()
	a.ServeHTTP(w, r)
	if got := w.Body.String(); w.Code != 200 || strings.Contains(got, key) || !strings.Contains(got, "10d") {
		t.Error("flags must redact credentials")
	}
}
func TestOTLPPolicy(t *testing.T) {
	ac, read, write, _ := testPolicy(t)
	a := database(t, Config{Access: ac, Ingest: &ingest.Server{}})
	l := bufconn.Listen(1 << 20)
	g := grpc.NewServer(grpc.UnaryInterceptor(ac.UnaryInterceptor()))
	a.cfg.Ingest.RegisterGRPC(g)
	go g.Serve(l)
	defer g.Stop()
	cc, err := grpc.NewClient("passthrough:///memory", grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return l.Dial() }), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	service := collector.NewLogsServiceClient(cc)
	value := func(s string) *common.AnyValue {
		return &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: s}}
	}
	req := &collector.ExportLogsServiceRequest{ResourceLogs: []*logs.ResourceLogs{{Resource: &resource.Resource{Attributes: []*common.KeyValue{{Key: "team", Value: value("injected")}}}, ScopeLogs: []*logs.ScopeLogs{{LogRecords: []*logs.LogRecord{{Body: value("otlp")}}}}}}}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for _, tc := range []struct {
		token string
		code  codes.Code
	}{{"", codes.Unauthenticated}, {read, codes.PermissionDenied}, {write, codes.OK}} {
		md := metadata.Pairs("authorization", "Bearer "+tc.token, "accountid", "1", "projectid", "8", "vl-debug", "1")
		_, err := service.Export(metadata.NewOutgoingContext(ctx, md), req)
		if status.Code(err) != tc.code {
			t.Fatal(err)
		}
	}
	w := request{path: queryURL + "*", auth: read}.call(t, a, 200)
	got, _ := io.ReadAll(w.Result().Body)
	if !strings.Contains(string(got), "otlp") || strings.Contains(string(got), "injected") {
		t.Fatalf("unexpected normalized OTLP result: %s", got)
	}
}

func TestEffectiveTenantPreflight(t *testing.T) {
	ac, _, writer, _ := testPolicy(t)
	a := database(t, Config{Access: ac})
	r := request{path: "/insert/native?version=v1&preserve_stream_labels=1", auth: writer, method: "POST", tenant: logdata.Tenant{Account: 7, Project: 11}}
	w := r.call(t, a, 200)
	h := w.Header()
	if h.Get("AccountID") != "9" || h.Get("ProjectID") != "2" || h.Get("X-Open-VLogs-Ingested") != "0" || h.Get("X-Open-VLogs-Preserve-Stream-Labels") != "1" {
		t.Fatal(h)
	}
	r.path = "/insert/multitenant/native?version=v1"
	r.call(t, a, 403)
	if a.cfg.DB.Status().Rows != 0 {
		t.Fatal("a preflight must not write data")
	}
}

func TestRequiredFieldsRepeatedListOptions(t *testing.T) {
	ac, _, write, _ := testPolicy(t)
	a := database(t, Config{Access: ac})
	for _, option := range []string{"ignore_fields", "_msg_field", "_time_field", "decolorize_fields"} {
		header := "VL-" + strings.ReplaceAll(strings.TrimPrefix(option, "_"), "_", "-")
		for _, source := range []string{"headers", "url", "overridden"} {
			t.Run(option+"/"+source, func(t *testing.T) {
				path := lineURL
				want := http.StatusForbidden
				switch source {
				case "url":
					path += "?" + option + "=other&" + option + "=te*"
				case "overridden":
					path += "?" + option + "=other"
					want = 200
				}
				req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(jsonEvent("masked")))
				req.Header.Set("Authorization", "Bearer "+write)
				req.Header.Add(header, "other")
				if source != "url" {
					req.Header.Add(header, "unused, team")
				}
				rec := httptest.NewRecorder()
				a.ServeHTTP(rec, req)
				if rec.Code != want {
					t.Fatalf("got %d, want %d: %s", rec.Code, want, rec.Body)
				}
			})
		}
	}
}

func TestHistoricalQueryScope(t *testing.T) {
	ac, read, _, admin := testPolicy(t)
	ac.users = append(ac.users, Identity{Read: true, Tenant: logdata.Tenant{Account: 19}, token: "simulated-tenant-reader"})
	a := database(t, Config{Access: ac})
	for _, tc := range []struct{ auth, opts, tenant, scope string }{
		{admin, "", "7:8", "full"},
		{admin, "&extra_filters=*", "7:8", "restricted"},
		{admin, "&extra_stream_filters=%7Bapp%3D%22api%22%7D", "7:8", "restricted"},
		{admin, "&hidden_fields_filters=msg", "7:8", "restricted"},
		{read, "", "9:2", "restricted"},
		{"simulated-tenant-reader", "", "19:0", "full"},
	} {
		w := request{path: queryURL + "*" + tc.opts, auth: tc.auth, tenant: logdata.Tenant{Account: 7, Project: 8}}.call(t, a, 200)
		if w.Header().Get("X-Open-VLogs-Tenant") != tc.tenant || w.Header().Get("X-Open-VLogs-Query-Scope") != tc.scope || w.Header().Get("VL-Partial-Response") != "false" {
			t.Errorf("wrong scope: %s", w.Header())
		}
	}
}
