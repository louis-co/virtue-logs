package app

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func policyWrite(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path+".new", []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path+".new", path); err != nil {
		t.Fatal(err)
	}
}

func TestPolicyAtomicRotation(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "access.json")
	tokenFile := filepath.Join(dir, "reader")
	read1, read2, admin := rand.Text(), rand.Text(), rand.Text()
	t.Setenv("OV_POLICY_ADMIN", admin)
	policyWrite(t, tokenFile, read1+"\r\n")
	const adminEntry = `{"token_env":"OV_POLICY_ADMIN","admin":true}`
	const readerEntry = `{"token_file":"reader","read":true,"tenant":{"account_id":42}}`
	policyWrite(t, p, "["+adminEntry+","+readerEntry+"]")
	ac := &Access{}
	if err := ac.Load(p); err != nil {
		t.Fatal(err)
	}
	app := database(t, Config{Access: ac})
	reload := request{path: "/api/access/reload", method: "POST", auth: admin}
	request{path: "/api/access"}.call(t, app, 401)
	request{path: "/api/access", auth: read1}.call(t, app, 403)
	request{path: reload.path, method: "POST", auth: read1}.call(t, app, 403)
	request{path: reload.path, auth: admin}.call(t, app, 405)
	request{path: queryURL + "*", auth: read1}.call(t, app, 200)
	stale := ac.users[1].grant
	before := ac.status()
	if before.Generation != 1 || !before.LastSuccess || before.Identities != 2 || before.Reloads != 0 {
		t.Fatal(before)
	}
	policyWrite(t, p, "["+readerEntry+","+adminEntry+"]")
	reload.call(t, app, 200)
	if state := ac.status(); state.Generation != 1 || state.LoadedAt != before.LoadedAt || ac.users[0].grant != stale {
		t.Fatal("identical effective policy interrupted readers")
	}
	policyWrite(t, tokenFile, read2)
	policyWrite(t, p, "["+adminEntry+","+readerEntry+`,{"token_file":"missing","write":true}]`)
	reload.call(t, app, 400)
	request{path: queryURL + "*", auth: read1}.call(t, app, 200)
	request{path: queryURL + "*", auth: read2}.call(t, app, 401)
	if state := ac.status(); state.LastSuccess || state.Generation != 1 || state.Failures != 1 {
		t.Fatal(state)
	}
	policyWrite(t, p, "["+adminEntry+","+readerEntry+"]")
	response := reload.call(t, app, 200)
	if _, release := stale.bind(t.Context()); release != nil {
		release()
		t.Fatal("retired grant admitted late request")
	}
	request{path: queryURL + "*", auth: read1}.call(t, app, 401)
	w := request{path: queryURL + "*", auth: read2}.call(t, app, 200)
	if w.Header().Get("X-Open-VLogs-Tenant") != "42:0" {
		t.Fatal("rotated credential lost pin")
	}
	var state policyState
	if err := json.Unmarshal(response.Body.Bytes(), &state); err != nil || !state.LastSuccess || state.Generation != 2 || state.Identities != 2 || state.Reloads != 3 || state.Failures != 1 {
		t.Fatal(err, state)
	}
	metrics := request{path: "/metrics", auth: admin}.call(t, app, 200).Body.String()
	for _, line := range []string{"generation 2", "reloads_total 3", "reload_errors_total 1", "reload_successful 1"} {
		if !strings.Contains(metrics, "open_vlogs_access_"+line+"\n") {
			t.Error(line)
		}
	}
	st := request{path: "/api/access", auth: admin}.call(t, app, 200).Body.String()
	for _, private := range []string{read1, read2, admin, "OV_POLICY_ADMIN", tokenFile, dir} {
		if strings.Contains(st+metrics+response.Body.String(), private) {
			t.Fatal("private data leaked in status")
		}
	}
}

func TestPolicyInvalidUpdates(t *testing.T) {
	ac, read, _, _ := testPolicy(t)
	dir := t.TempDir()
	p := filepath.Join(dir, "policy.json")
	name := rand.Text()
	dummy := filepath.Join(dir, name)
	t.Setenv("OV_POLICY_MISSING", "")
	policyWrite(t, dummy, rand.Text())
	for i, entry := range []string{
		`null`, `[]`, `[null]`, `{}`, `[{"token_env":"OV_TEST_READ","read":true}]{}`,
		`[{"token_env":"OV_TEST_READ","read":true,"tenant":null}]`,
		`[{"token_env":"OV_TEST_READ","read":true,"tenant":{"account_id":null}}]`,
		`[{"token_env":"OV_TEST_READ","read":true,"tenant":{"account_id":4294967296}}]`,
		`[{"token_env":"OV_TEST_READ","read":true,"READ":false}]`,
		`[{"token_env":"OV_TEST_READ","read":true,"tenant":{"project_id":9,"project_id":0}}]`,
		`[{"token_env":"OV_TEST_READ","admin":true,"filters":["*"]}]`,
		`[{"token_env":"OV_TEST_READ","admin":true,"tenant":{"project_id":2}}]`,
		`[{"token_env":"OV_TEST_READ","read":true,"filters":["field:("]}]`,
		`[{"token_env":"OV_TEST_READ","read":true,"filters":["app:in(* | fields app)"]}]`,
		`[{"token_env":"OV_TEST_READ","read":true,"hide":[""]}]`,
		`[{"token_env":"OV_TEST_READ","write":true,"extra_fields":{"_msg":"required"}}]`,
		`[{"token_env":"OV_TEST_READ","read":true},{"token_env":"OV_TEST_READ","write":true}]`,
		`[{"token_env":"OV_TEST_READ","token_file":"` + name + `","read":true}]`,
		`[{"token_env":"OV_TEST_READ"}]`, `[{"read":true}]`,
		`[{"token_env":"OV_POLICY_MISSING","read":true}]`,
		`[{"token_file":"missing-` + name + `","read":true}]`,
		`[{"token_file":"` + name + `","read":true,"` + name + `":true}]`,
	} {
		policyWrite(t, p, entry)
		err := ac.Load(p)
		if err == nil {
			t.Fatalf("accepted invalid policy %d", i)
		}
		if strings.Contains(err.Error(), read) || strings.Contains(err.Error(), name) || strings.Contains(err.Error(), dir) {
			t.Fatal("leaked raw configuration")
		}
	}
	if err := ac.Reload(); err != nil || ac.status().Generation != 1 {
		t.Fatal("lost prior policy path", err)
	}
}

func TestSenderAuthorizationScopes(t *testing.T) {
	ac, _, writer, admin := testPolicy(t)
	a := database(t, Config{Access: ac})
	for _, p := range []string{"/api/v1/validate", "/insert/datadog/api/v1/validate"} {
		request{path: p, headers: map[string]string{"DD-API-KEY": writer}}.call(t, a, 200)
		request{path: p, auth: writer, headers: map[string]string{"DD-API-KEY": writer}}.call(t, a, 401)
		request{path: p, headers: map[string]string{"Authorization": "Splunk " + writer}}.call(t, a, 401)
	}
	for _, p := range []string{"/services/collector/health", "/insert/splunk/services/collector/health/1.0"} {
		request{path: p, headers: map[string]string{"Authorization": "Splunk " + writer}}.call(t, a, 200)
		request{path: p, headers: map[string]string{"DD-API-KEY": writer}}.call(t, a, 401)
	}
	for _, p := range []string{"/flags", "/api/access", queryURL + "*", lineURL, "/services/collector/../../flags"} {
		request{path: p, headers: map[string]string{"Authorization": "Splunk " + admin}}.call(t, a, 401)
		request{path: p, headers: map[string]string{"DD-API-KEY": admin}}.call(t, a, 401)
	}
	for k, v := range map[string]string{"DD-API-KEY": writer, "Authorization": "Bearer " + writer} {
		req := httptest.NewRequest("GET", "/api/v1/validate", nil)
		req.Header.Add(k, v)
		req.Header.Add(k, v)
		rec := httptest.NewRecorder()
		a.ServeHTTP(rec, req)
		if rec.Code != 401 {
			t.Fatalf("duplicate %s accepted", k)
		}
	}
}

func TestPolicyReloadTails(t *testing.T) {
	ac, read, _, admin := testPolicy(t)
	app := database(t, Config{Access: ac})
	srv := httptest.NewServer(app)
	defer srv.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	tail := func(token string) *http.Response {
		r, err := http.NewRequestWithContext(ctx, "GET", srv.URL+"/select/logsql/tail?query=*&offset=0s&refresh_interval=12ms", nil)
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set("AccountID", "9")
		r.Header.Set("ProjectID", "2")
		res, err := srv.Client().Do(r)
		if err != nil || res.StatusCode != 200 {
			t.Fatal("tail failed", err)
		}
		return res
	}
	limited, unaffected := tail(read), tail(admin)
	defer limited.Body.Close()
	defer unaffected.Body.Close()
	policyWrite(t, ac.file, `[{"token_env":"OV_TEST_READ","read":true,"tenant":{"account_id":9,"project_id":2},"filters":["team:red"]},{"token_env":"OV_TEST_ADMIN","admin":true}]`)
	if err := ac.Reload(); err != nil {
		t.Fatal(err)
	}
	data, _ := io.ReadAll(limited.Body)
	if ctx.Err() != nil || len(data) != 0 {
		t.Fatal("tail continued after policy changed", ctx.Err())
	}
	request{path: lineURL, method: "POST", auth: admin, headers: map[string]string{"AccountID": "9", "ProjectID": "2"}, body: `{"team":"blue","_msg":"for-admin"}`}.call(t, app, 200)
	line, err := bufio.NewReader(unaffected.Body).ReadString('\n')
	if err != nil || !strings.Contains(line, "for-admin") {
		t.Fatal("unaffected tail interrupted", err)
	}
	if w := (request{path: queryURL + "*", auth: read}).call(t, app, 200); w.Body.Len() != 0 {
		t.Fatal("old constraint remained active")
	}
}

func TestPolicyReloadGRPC(t *testing.T) {
	ac, _, writer, _ := testPolicy(t)
	intercept := ac.UnaryInterceptor()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	md := metadata.Pairs("authorization", "Bearer "+writer)
	requestCtx := metadata.NewIncomingContext(ctx, md)
	started, done := make(chan struct{}), make(chan error, 1)
	var info grpc.UnaryServerInfo
	go func() {
		_, err := intercept(requestCtx, nil, &info, func(ctx context.Context, req any) (any, error) {
			close(started)
			<-ctx.Done()
			return nil, ctx.Err()
		})
		done <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("OTLP handler did not start")
	}
	policyWrite(t, ac.file, `[{"token_env":"OV_TEST_ADMIN","admin":true}]`)
	if err := ac.Reload(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != context.Canceled || ctx.Err() != nil {
		t.Fatal("revoked OTLP operation still active", err)
	}
	for _, grant := range []metadata.MD{md, metadata.Pairs("dd-api-key", writer), metadata.Pairs("authorization", "Bearer "+writer, "authorization", "Bearer "+writer)} {
		_, err := intercept(metadata.NewIncomingContext(ctx, grant), nil, &info, func(context.Context, any) (any, error) { return nil, nil })
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("OTLP credential accepted: %v", err)
		}
	}
}

func TestPolicyConcurrentReload(t *testing.T) {
	ac, read, _, admin := testPolicy(t)
	a := database(t, Config{Access: ac})
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 6; i++ {
		wg.Go(func() {
			<-start
			for range 80 {
				for _, auth := range []string{"", read, admin} {
					r := httptest.NewRequest("GET", "/api/access", nil)
					if auth != "" {
						r.Header.Set("Authorization", "Bearer "+auth)
					}
					w := httptest.NewRecorder()
					a.ServeHTTP(w, r)
					want := map[string]int{"": 401, read: 403, admin: 200}[auth]
					if w.Code != want {
						t.Errorf("inconsistent access during reload, got %d, want %d", w.Code, want)
						return
					}
				}
			}
		})
	}
	close(start)
	for i := 0; i < 40; i++ {
		policyWrite(t, ac.file, fmt.Sprintf(`[{"token_env":"OV_TEST_ADMIN","admin":true},{"token_env":"OV_TEST_READ","read":true,"tenant":{"account_id":%d}}]`, i))
		if err := ac.Reload(); err != nil {
			t.Fatal(err)
		}
	}
	wg.Wait()
}

func TestPolicyProjectedVolume(t *testing.T) {
	dir := t.TempDir()
	before, after := rand.Text(), rand.Text()
	for target, token := range map[string]string{"v1": before, "v2": after} {
		if err := os.Mkdir(filepath.Join(dir, target), 0700); err != nil {
			t.Fatal(err)
		}
		policyWrite(t, filepath.Join(dir, target, "key"), token)
	}
	project := func(target string) {
		t.Helper()
		if err := os.Symlink(target, filepath.Join(dir, "next")); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(filepath.Join(dir, "next"), filepath.Join(dir, "current")); err != nil {
			t.Fatal(err)
		}
	}
	project("v1")
	p := filepath.Join(dir, "policy.json")
	policyWrite(t, p, `[{"token_file":"current/key","read":true}]`)
	ac := &Access{}
	if err := ac.Load(p); err != nil {
		t.Fatal(err)
	}
	files := policyInputs{}
	if err := files.track(filepath.Join(dir, "current", "key")); err != nil {
		t.Fatal(err)
	}
	if !files.unchanged() {
		t.Fatal("input changed without rotation")
	}
	project("v2")
	if files.unchanged() {
		t.Fatal("missed projected secret replacement")
	}
	if err := ac.Reload(); err != nil || ac.users[0].token != after {
		t.Fatal("rotation not applied", err)
	}
}
