package cluster

import (
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"math"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
)

const vlDeleteTenant = `[{"account_id":258,"project_id":7}]`

func vlDeleteRequest(t *testing.T, token, id, filter string) *http.Request {
	t.Helper()
	var b bytes.Buffer
	mw := multipart.NewWriter(&b)
	for _, pair := range [][2]string{{"version", "v2"}, {"filter", filter}, {"task_id", id}, {"timestamp", id}, {"tenant_ids", vlDeleteTenant}} {
		if err := mw.WriteField(pair[0], pair[1]); err != nil {
			t.Fatal(err)
		}
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("POST", rpcRoot+"delete/run_task", &b)
	r.Header.Set("Content-Type", mw.FormDataContentType())
	r.Header.Set("Authorization", "Bearer "+token)
	return r
}

// Exercise the grammar without a database. No rejected expression is ever
// submitted to an actual storage node or an upstream delete endpoint.
func TestVictoriaDeleteGrammar(t *testing.T) {
	id := strconv.FormatInt(time.Now().UnixNano(), 10)
	token := rand.Text()
	const (
		start  = "2026-12-25T00:00:00Z"
		end    = "2026-12-25T01:00:00Z"
		window = "_time:[" + start + "," + end + ") "
		term   = "job_id:=red"
	)
	parse := func(filter string) (vlDeleteTask, bool) { return parseVLDelete(vlDeleteRequest(t, token, id, filter)) }
	q, ok := parse(window + term)
	if !ok || q.end-q.start != int64(time.Hour) {
		t.Fatal("bad 1-hour interval")
	}
	q, ok = parse("_time:[2026-12-25T00:00:00.1Z,2026-12-25T00:00:00.100000001Z) " + term)
	if !ok || q.end-q.start != 1 {
		t.Fatal("lost nanosecond precision")
	}
	for _, filter := range []string{"", "*", term, "_time:5m " + term, "_time:now " + term, term + " " + window,
		window + term + " or host:=red", window + term + " host:=red", window + term + " | limit 1", window + term + " #x",
		window + window + term, window + term + "\n", window + " AND " + term, window + term + "\x00", window + term + "\xff",
		strings.Replace(window, ")", "]", 1) + term, strings.Replace(window, "[", "(", 1) + term,
		strings.Replace(window, end, start, 1) + term, strings.Replace(window, end, "2026-12-25T01:00:00.000000001Z", 1) + term,
		strings.Replace(window, end, "2026-12-24T23:59:59Z", 1) + term,
		strings.Replace(window, start, "1970-01-01T00:00:00Z", 1) + term,
		strings.Replace(window, start, "2026-12-25T00:00:00.0000000001Z", 1) + term,
		strings.Replace(window, start, "2026-12-25T00:00:00+00:00", 1) + term,
		strings.ReplaceAll(window, "2026", "2611") + term, strings.ReplaceAll(window, "12-25", "02-31") + term,
	} {
		if _, ok := parse(filter); ok {
			t.Errorf("accepted %q", filter)
		}
	}
	for _, suffix := range []string{"", "*", "host:*", "host:red", "host:=red*", "host:!=red", "!host:=red", "host:=~red", "host:=",
		"host:=\"\"", "host:=\"red\"", "_time:=red", "_msg:=red", "_stream:=red", "_stream_id:=red", "a.b:=red", "(host:=red)",
		"host:in(* | fields f)", "host:=red,blue", "host:=red%20or", strings.Repeat("a", 65) + ":=red", "host:=" + strings.Repeat("a", 129),
	} {
		if _, ok := parse(window + suffix); ok {
			t.Errorf("accepted suffix %q", suffix)
		}
	}
}

func TestVictoriaDeleteAdmission(t *testing.T) {
	dir := t.TempDir()
	db, err := store.Open(dir, store.Options{DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	now := time.Now().UnixNano()
	id := strconv.FormatInt(now, 10)
	token := rand.Text()
	tenant := logdata.Tenant{Account: 258, Project: 7}
	row := vlDiscoveryRow(tenant, now, "must survive refusals")
	filter := "_time:[" + logdata.FormatTime(now) + "," + logdata.FormatTime(now+1) + ") host:=worker"
	seed := func() {
		t.Helper()
		if err := db.WriteStrict(t.Context(), tenant, []logdata.Row{row}); err != nil {
			t.Fatal(err)
		}
	}
	seed()
	auth := func(r *http.Request) bool { return r.Header.Get("Authorization") == "Bearer "+token }
	if NewVictoriaDelete(nil, auth) != nil || NewVictoriaDelete(db, nil) != nil {
		t.Fatal("handler without storage or policy")
	}
	handler := NewVictoriaDelete(db, auth)
	good := func() *http.Request { return vlDeleteRequest(t, token, id, filter) }
	check := func(r *http.Request, code int) {
		t.Helper()
		w := httptest.NewRecorder()
		handler(w, r)
		if w.Code != code || w.Header().Get("Cache-Control") != "no-store" || w.Header().Get("X-Open-VLogs-Retryable") != "" ||
			strings.Contains(w.Body.String(), token) || strings.Contains(w.Body.String(), id) || strings.Contains(w.Body.String(), "worker") ||
			strings.Contains(w.Body.String(), "account_id") || code == 200 && (w.Body.Len() != 0 || w.Header().Get("Content-Length") != "0") {
			t.Fatalf("got HTTP %d, expected %d with safe headers and body", w.Code, code)
		}
	}
	r := good()
	r.Header.Del("Authorization")
	check(r, 403)
	r = good()
	r.Header.Add("Authorization", "Bearer "+token)
	check(r, 403)
	check(vlDeleteRequest(t, rand.Text(), id, filter), 403)
	for _, name := range []string{"AccountID", "ProjectID", "X-Scope-OrgID", "VL-Extra-Filters", "X-Open-VLogs-Workspace", versionHeader, hopHeader, "Content-Type", "Content-Encoding", "Content-Length", "Cookie", "X-Override"} {
		r = good()
		r.Header.Add(name, "invalid")
		check(r, 400)
	}
	for _, edit := range []func(*http.Request){
		func(r *http.Request) { r.URL.RawQuery = "filter=" + token },
		func(r *http.Request) { r.URL.ForceQuery = true },
		func(r *http.Request) { r.URL.RawPath = "/internal/rpc/delete/%72un_task" },
		func(r *http.Request) { r.Method = "GET" },
		func(r *http.Request) { r.TransferEncoding = []string{"chunked"} },
		func(r *http.Request) { r.Trailer = http.Header{"Tenant": {"258"}} },
		func(r *http.Request) { r.ContentLength = -1 },
		func(r *http.Request) { r.ContentLength-- },
		func(r *http.Request) { r.Header.Set("Content-Type", r.Header.Get("Content-Type")+"; x=1") },
		func(r *http.Request) { r.Body = io.NopCloser(io.LimitReader(r.Body, r.ContentLength-1)) },
	} {
		r = good()
		edit(r)
		check(r, 400)
	}
	check(vlDeleteRequest(t, token, id, strings.Repeat("a", vlDeleteBytes)), 413)
	for _, bad := range []string{"", "0", "1", "-1", "+" + id, "0" + id, "9223372036854775808", strconv.FormatInt(now+int64(6*time.Minute), 10), strconv.FormatInt(now-int64(6*time.Minute), 10)} {
		check(vlDeleteRequest(t, token, bad, filter), 400)
	}
	replace := func(old, new string) {
		t.Helper()
		r := good()
		b, err := io.ReadAll(r.Body)
		if err != nil || !bytes.Contains(b, []byte(old)) {
			t.Fatal("bad fixture")
		}
		body := strings.Replace(string(b), old, new, 1)
		r.Body = io.NopCloser(strings.NewReader(body))
		r.ContentLength = int64(len(body))
		check(r, 400)
	}
	for _, bad := range []string{"[]", "null", "[null]", `[{"project_id":7}]`, `[{"account_id":258}]`, `[{"account_id":0,"project_id":7}]`,
		`[{"account_id":258,"project_id":0}]`, `[{"account_id":258,"project_id":7,"project_id":7}]`,
		`[{"account_id":258,"project_id":7,"extra":1}]`, `[{"account_id":4294967296,"project_id":7}]`,
		`[{"account_id":258,"project_id":7},{"account_id":258,"project_id":8}]`, vlDeleteTenant + " ", vlDeleteTenant + "[]"} {
		replace(vlDeleteTenant, bad)
	}
	replace("v2", "v1")
	replace(id, strconv.FormatInt(now+1, 10))
	replace(`name="timestamp"`, `name="task_id"`)
	replace(`name="tenant_ids"`, `name="unknown"`)
	replace(`name="filter"`, `name="filter"; filename="file"`)
	replace(`name="filter"`, "name=\"filter\"\r\nContent-Transfer-Encoding: quoted-printable")
	replace("--", "preamble--")
	replace("--\r\n", "--\r\nepilogue")
	replace(filter, filter+"\n")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	check(good().WithContext(ctx), 504)

	// A synchronous pipe write proves the first caller holds the slot.
	reader, writer := io.Pipe()
	r = good()
	r.Body = reader
	done := make(chan int, 1)
	go func() { w := httptest.NewRecorder(); handler(w, r); done <- w.Code }()
	if _, err := writer.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	check(good(), 429)
	writer.Close()
	if <-done != 400 {
		t.Fatal("accepted truncated request")
	}
	if st := db.Status(); st.Pending != 1 || st.Parts != 0 || st.Merges != 0 {
		t.Fatal("refusal touched storage")
	}
	vlDeleteRows(t, db, tenant, []logdata.Row{row})
	check(good(), 200)
	vlDeleteRows(t, db, tenant, nil)
	seed()
	check(good(), 409)
	check(vlDeleteRequest(t, token, strconv.FormatInt(now-1, 10), filter), 409)
	vlDeleteRows(t, db, tenant, []logdata.Row{row})
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	// A replacement handler on a reopened directory must reject the
	// acknowledged ID, protecting events added after that task.
	reopened, err := store.Open(dir, store.Options{DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	db = reopened
	handler = NewVictoriaDelete(db, auth)
	check(good(), 409)
	vlDeleteRows(t, db, tenant, []logdata.Row{row})
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	// A storage error must not permit the same ID back into storage.
	id = strconv.FormatInt(now+1, 10)
	check(good(), 502)
	check(good(), 409)
	lowSpace, err := store.Open(dir, store.Options{DisableBackground: true, MinFreeBytes: math.MaxInt64})
	if err != nil {
		t.Fatal(err)
	}
	db = lowSpace
	handler = NewVictoriaDelete(db, auth)
	check(good(), 503)
	vlDeleteRows(t, db, tenant, []logdata.Row{row})
}

// The released client currently uses HTTP/1.1 even with TLS. Exercise Go's
// HTTP/2 header and body handling separately on the same registered path.
func TestVictoriaDeleteProtocols(t *testing.T) {
	db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	token := rand.Text()
	adapter := NewVictoriaDelete(db, func(r *http.Request) bool { return r.Header.Get("Authorization") == "Bearer "+token })
	now := time.Now()
	ns := now.UnixNano()
	tenant := logdata.Tenant{Account: 258, Project: 7}
	row := vlDiscoveryRow(tenant, ns, "one event")
	if err := db.WriteStrict(t.Context(), tenant, []logdata.Row{row}); err != nil {
		t.Fatal(err)
	}
	filter := "_time:[" + logdata.FormatTime(ns) + "," + logdata.FormatTime(ns+1) + ") host:=worker"
	good := func() *http.Request { return vlDeleteRequest(t, token, strconv.FormatInt(ns, 10), filter) }
	mux := http.NewServeMux()
	(&Server{Delete: DeleteLocal(db), VictoriaDelete: adapter}).Register(mux)
	for _, tc := range []struct {
		server *Server
		header string
		want   int
	}{
		{&Server{VictoriaDelete: adapter}, "", 404},
		{&Server{Delete: DeleteLocal(db)}, "", 426},
		{nil, versionHeader, 426},
		{nil, hopHeader, 426},
	} {
		h := mux
		if tc.server != nil {
			h = http.NewServeMux()
			tc.server.Register(h)
		}
		r := good()
		if tc.header != "" {
			r.Header.Set(tc.header, "1")
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.want {
			t.Fatalf("got HTTP %d, want %d", w.Code, tc.want)
		}
	}
	vlDeleteRows(t, db, tenant, []logdata.Row{row})
	edge := httptest.NewUnstartedServer(mux)
	edge.EnableHTTP2 = true
	edge.StartTLS()
	defer edge.Close()
	r := good()
	req, err := http.NewRequestWithContext(t.Context(), "POST", edge.URL+r.URL.Path, r.Body)
	if err != nil {
		t.Fatal(err)
	}
	req.ContentLength = r.ContentLength
	req.Header = r.Header
	res, err := edge.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.ProtoMajor != 2 || res.StatusCode != 200 || res.ContentLength != 0 {
		t.Fatalf("unexpected %s response %d, length %d", res.Proto, res.StatusCode, res.ContentLength)
	}
	vlDeleteRows(t, db, tenant, nil)
	// Prove that enabling the adapter doesn't intercept the native client.
	if err := db.WriteStrict(t.Context(), tenant, []logdata.Row{row}); err != nil {
		t.Fatal(err)
	}
	native := httptest.NewServer(mux)
	defer native.Close()
	n, err := connect(t, native).Delete(t.Context(), tenant, filter, now)
	if err != nil || n != 1 {
		t.Fatalf("native delete returned %d, %v", n, err)
	}
	vlDeleteRows(t, db, tenant, nil)
}

func TestVictoriaDeleteBusyRouting(t *testing.T) {
	const path = rpcRoot + "delete/run_task"
	for _, enabled := range []bool{false, true} {
		mux := http.NewServeMux()
		s := &Server{MaxConcurrent: 1, Delete: func(context.Context, logdata.Tenant, string, time.Time) (int64, error) {
			t.Fatal("busy request reached native deletion")
			return 0, nil
		}}
		// Issue both requests while this handler occupies the one slot.
		var checked bool
		s.VictoriaDiscovery = func(w http.ResponseWriter, r *http.Request) {
			check := func(req *http.Request, want string) {
				t.Helper()
				reply := httptest.NewRecorder()
				mux.ServeHTTP(reply, req)
				if reply.Code != http.StatusTooManyRequests || reply.Header().Get("X-Open-VLogs-Retryable") != want {
					t.Fatalf("enabled %v busy response %d retry %q want %q", enabled, reply.Code, reply.Header().Get("X-Open-VLogs-Retryable"), want)
				}
			}
			native := httptest.NewRequest("POST", path, nil)
			native.Header.Set("Content-Type", mime)
			native.Header.Set(versionHeader, wireVersion)
			native.Header.Set(hopHeader, "1")
			check(native, "1")
			if enabled {
				check(vlDeleteRequest(t, rand.Text(), strconv.FormatInt(time.Now().UnixNano(), 10), "invalid"), "")
			}
			checked = true
		}
		if enabled {
			s.VictoriaDelete = func(http.ResponseWriter, *http.Request) { t.Fatal("busy request reached VictoriaLogs deletion") }
		}
		s.Reader = &store.DB{}
		s.Register(mux)
		r := httptest.NewRequest("POST", rpcRoot+"select/tenant_ids", nil)
		r.Header.Set("Content-Type", "multipart/form-data; boundary=test")
		mux.ServeHTTP(httptest.NewRecorder(), r)
		if !checked {
			t.Fatal("did not occupy the slot")
		}
	}
}
