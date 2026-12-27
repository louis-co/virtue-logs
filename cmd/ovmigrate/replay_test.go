package main

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReplayOptions(t *testing.T) {
	get := func(string) string { return "" }
	for _, arg := range []string{"-replay-queries=", "-replay-queries=b", "-write", "-write=false", "-resume", "-rebalance", "-verify", "-reconcile", "-check-mirror=http://private", "-start=private", "-window=1s", "-state=private", "-source-tenant=8:2", "-destination-tenant=8:2", "-version"} {
		if _, err := parse([]string{"-source=http://a", "-destination=http://b", "-replay-queries=a", arg}, get, nil); err == nil {
			t.Error("accepted", arg)
		}
	}
}

func TestReplayCommand(t *testing.T) {
	const doc = `{"tenant":"7:9","requests":[{"name":"private-name","api":"query","order":"ordered","query":"private-query","start":"2026-06-01T12:00:00Z","end":"2026-06-01T13:00:00Z","limit":20}]}`
	path := filepath.Join(t.TempDir(), "private-path")
	if err := os.WriteFile(path, []byte(doc), 0600); err != nil {
		t.Fatal(err)
	}
	server := func(scope string) *httptest.Server {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.FormValue("limit") != "20" || r.FormValue("timeout") != "3s" || r.FormValue("query") != "private-query" || r.Header.Get("Authorization") != "Bearer private-token" {
				t.Error("invalid form or auth")
			}
			h := w.Header()
			h.Set("Content-Type", "application/stream+json")
			h.Set("AccountID", "7")
			h.Set("ProjectID", "9")
			h.Set("VL-Partial-Response", "false")
			if scope != "" {
				h.Set("X-Open-VLogs-Query-Scope", scope)
				h.Set("X-Open-VLogs-Tenant", "7:9")
			}
			fmt.Fprintln(w, `{"_msg":"private-log"}`)
		}))
		t.Cleanup(s.Close)
		return s
	}
	src := server("")
	for _, scope := range []string{"", "restricted", "full"} {
		dst := server(scope)
		get := func(k string) string {
			return map[string]string{"OVMIGRATE_SOURCE_URL": src.URL, "OVMIGRATE_DESTINATION_URL": dst.URL, "OVMIGRATE_TIMEOUT": "3s", "OVMIGRATE_SOURCE_BEARER_TOKEN": "private-token", "OVMIGRATE_DESTINATION_BEARER_TOKEN": "private-token"}[k]
		}
		for _, json := range []bool{true, false} {
			var out, diag bytes.Buffer
			code := execute(t.Context(), []string{"-replay-queries", path, fmt.Sprintf("-json=%t", json)}, get, &out, &diag)
			combined := out.String() + diag.String()
			if strings.Contains(combined, "private") || strings.Contains(combined, src.URL) || strings.Contains(combined, dst.URL) {
				t.Fatal("private data leaked")
			}
			if scope == "full" {
				if code != 0 || diag.Len() != 0 || !strings.Contains(out.String(), "compared") {
					t.Fatal(code, &out, &diag)
				}
			} else if code != 1 || !strings.Contains(diag.String(), "request 1 destination") || !strings.Contains(out.String(), "false") {
				t.Fatal(code, &out, &diag)
			}
		}
	}
}
