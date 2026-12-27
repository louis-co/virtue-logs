package app

import (
	"crypto/rand"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/alertrules"
)

func TestRulesAndExternalProxyBoundaries(t *testing.T) {
	ac, reader, writer, admin := testPolicy(t)
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/proxy/vmalert/api/v1/rules" || r.URL.Query().Get("type") != "alert" {
			t.Error("incorrect proxy route", r.URL.Path)
		}
		for _, k := range []string{"Authorization", "Cookie", "X-Forwarded-For", "DD-API-KEY", "AccountID", "ProjectID", "X-Private"} {
			if r.Header.Get(k) != "" {
				t.Errorf("credential or scoped header forwarded: %s", k)
			}
		}
		w.Header().Set("Set-Cookie", "ignored=1")
		fmt.Fprint(w, "external")
	}))
	defer proxy.Close()
	f := filepath.Join(t.TempDir(), "rules.yml")
	const group = "groups:\n  - name: status-test\n    type: vlogs\n    rules:\n      - alert: Noisy\n        expr: '* | stats count() as n | filter n:>1'\n"
	write := func(s string) {
		t.Helper()
		if err := os.WriteFile(f, []byte(s), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(group)
	a := database(t, Config{Rules: alertrules.Config{Files: []string{f}}, AlertProxy: proxy.URL + "/proxy/", Access: ac})
	for _, path := range []string{"/api/rules/status", "/api/v1/rules", "/api/v1/alerts", "/select/vmalert/api/v1/rules"} {
		for _, auth := range []string{reader, writer} {
			request{path: path, auth: auth}.call(t, a, 403)
		}
	}
	for _, path := range []string{"/api/rules/status", "/api/v1/rules"} {
		if w := (request{path: path, auth: admin}).call(t, a, 200); !strings.Contains(w.Body.String(), "Noisy") {
			t.Error(w.Body)
		}
	}
	w := request{path: "/select/vmalert/api/v1/rules?type=alert", auth: admin, headers: map[string]string{"Cookie": "private=1", "DD-API-KEY": rand.Text(), "X-Private": "private", "AccountID": "1", "X-Forwarded-For": "127.0.0.1"}}.call(t, a, 200)
	if w.Body.String() != "external" || w.Header().Get("Set-Cookie") != "" {
		t.Fatal("invalid proxy response")
	}
	reload := request{path: "/api/rules/reload", auth: admin, method: "POST"}
	write("groups: [")
	reload.call(t, a, 400)
	if w := (request{path: "/api/rules/status", auth: admin}).call(t, a, 200); !strings.Contains(w.Body.String(), "Noisy") {
		t.Fatal("failed reload discarded active rule")
	}
	write(strings.Replace(group, "Noisy", "Quiet", 1))
	if w := reload.call(t, a, 200); !strings.Contains(w.Body.String(), "Quiet") {
		t.Fatal("valid reload not installed")
	}
	if body := (request{path: "/metrics", auth: admin}).call(t, a, 200).Body.String(); !strings.Contains(body, "open_vlogs_rules 1") {
		t.Fatal("missing rule metrics")
	}
}

func TestLocalRulesOnly(t *testing.T) {
	f := filepath.Join(t.TempDir(), "rules.yml")
	if err := os.WriteFile(f, []byte("groups:\n  - name: records\n    type: vlogs\n    rules:\n      - record: traffic\n        expr: '* | stats count() events'\n"), 0600); err != nil {
		t.Fatal(err)
	}
	a := database(t, Config{Rules: alertrules.Config{Files: []string{f}}})
	if got := get(t, a, "/select/vmalert/api/v1/rules"); !strings.Contains(got, "traffic") {
		t.Fatal(got)
	}
	if !strings.Contains(get(t, a, "/api/workspace"), "\"rules\":true") {
		t.Fatal("status missing")
	}
}
