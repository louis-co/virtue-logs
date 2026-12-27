package webui

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// Fragments stay in the browser. A VMUI bookmark must load the same
// self-contained app and relative modules even behind a stripping proxy.
func TestVMUIBookmarkAssets(t *testing.T) {
	mux := http.NewServeMux()
	Register(mux, false)
	server := httptest.NewServer(http.StripPrefix("/logs", mux))
	defer server.Close()
	base := server.URL + "/logs/select/vmui/"
	for _, tc := range []struct{ path, contains string }{
		{"#/overview", `src="app.js"`},
		{"#/?query=service%3Aauth&g0.range_input=5m", `id="query"`},
		{"app.js", `from "./vmui.js"`},
		{"vmui.js", "export function vmuiBookmark"},
	} {
		t.Run(tc.path, func(t *testing.T) {
			resp, err := server.Client().Get(base + tc.path)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			data, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Fatal(err)
			}
			if resp.StatusCode != http.StatusOK || !strings.Contains(string(data), tc.contains) {
				t.Fatalf("missing %q in %s", tc.contains, resp.Status)
			}
			if !strings.Contains(resp.Header.Get("Content-Security-Policy"), "connect-src 'self'") ||
				resp.Header.Get("Referrer-Policy") != "no-referrer" ||
				resp.Header.Get("X-Content-Type-Options") != "nosniff" {
				t.Fatalf("missing explorer protections: %v", resp.Header)
			}
		})
	}
}
