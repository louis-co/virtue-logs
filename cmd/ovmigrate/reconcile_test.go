package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestReconciliationReportsAndExitCodes(t *testing.T) {
	sourceRows := []string{"one", "one", "two"}
	destinationRows := []string{"one", "local", "local"}
	reader := func(rows []string) *httptest.Server {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.Path != "/select/logsql/query" {
				t.Errorf("unexpected request %s", r.URL.Path)
			}
			if err := r.ParseForm(); err != nil {
				t.Error(err)
			}
			w.Header().Set("Content-Type", "application/stream+json")
			w.Header().Set("AccountID", "7")
			w.Header().Set("ProjectID", "9")
			w.Header().Set("X-Open-VLogs-Tenant", "7:9")
			w.Header().Set("X-Open-VLogs-Query-Scope", "full")
			w.Header().Set("X-Open-VLogs-Durability", "sync")
			w.Header().Set("VL-Partial-Response", "false")
			if r.Form.Get("query") != "*" {
				fmt.Fprintf(w, `{"ovmigrate_count":"%d"}`, len(rows))
				return
			}
			for _, msg := range rows {
				fmt.Fprintf(w, `{"_time":"2026-06-01T12:00:00.123456789Z","_msg":%q,"_stream":"{}","_stream_id":"opaque"}`+"\n", msg)
			}
		}))
		t.Cleanup(s.Close)
		return s
	}
	src, dst, covered := reader(sourceRows), reader(destinationRows), reader(append(sourceRows, "local", "local"))
	run := func(dst *httptest.Server, want int, opts ...string) string {
		t.Helper()
		args := []string{"-source", src.URL, "-destination", dst.URL, "-source-tenant", "7:9", "-start", "1780315200123456789ns", "-end", "1780315200123456790ns"}
		var audit, diagnostic bytes.Buffer
		if code := execute(t.Context(), append(args, opts...), func(string) string { return "" }, &audit, &diagnostic); code != want {
			t.Fatalf("exit %d, want %d: %s", code, want, diagnostic.String())
		}
		if strings.Contains(audit.String(), "opaque") || strings.Contains(audit.String(), "_msg") {
			t.Error("audit disclosed a raw log")
		}
		return audit.String()
	}
	output := run(dst, 0, "-reconcile", "-require-source-scope", "-examples", "1")
	for _, text := range []string{"planned", "source=3 destination=3 missing=2 excess=2", "present=1 expected_destination=5", "missing row ", "excess row ", "covered=false equal=false", "source_scope=full destination_scope=full"} {
		if !strings.Contains(output, text) {
			t.Errorf("missing %q in %s", text, output)
		}
	}
	if strings.Count(output, "missing row ") != 1 || strings.Count(output, "excess row ") != 1 {
		t.Error("examples per side ignored")
	}
	run(dst, 2, "-reconcile", "-verify")
	run(covered, 2, "-verify")
	output = run(covered, 0, "-reconcile", "-verify", "-json", "-examples", "0")
	lines := strings.Split(strings.TrimSpace(output), "\n")
	var summary map[string]any
	if len(lines) != 2 || json.Unmarshal([]byte(lines[1]), &summary) != nil ||
		summary["mode"] != "reconcile-verify" || summary["complete"] != true || summary["equal"] != false || summary["covered"] != true ||
		summary["excess"] != float64(2) || summary["missing"] != float64(0) || strings.Contains(lines[0], "_examples") {
		t.Errorf("bad coverage report %s", output)
	}
	run(covered, 0, "-require-source-scope")
	run(covered, 2, "-require-source-scope", "-verify")
	run(dst, 1, "-reconcile", "-write", "-stage-limit", "0")
}
