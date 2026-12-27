package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/testoracle"
)

// Replay the actual command's flag parsing, HTTP client and output paths
// against a user-supplied release. Every event and tenant is synthetic.
func TestClientReferenceCompatibility(t *testing.T) {
	base, client := testoracle.Start(t)
	now := time.Now().Add(-2 * time.Minute).Unix()
	data := fmt.Sprintf(`{"_time":%d,"app":"cart","level":"error","_msg":"payment failed"}
{"_time":%d,"app":"mail","level":"info","_msg":"queued"}
{"_time":%d,"app":"cart","level":"info","_msg":"recovered"}
`, now, now+1, now+2)
	for _, path := range []string{"/insert/jsonline?_stream_fields=app", "/internal/force_flush"} {
		body := ""
		if strings.HasPrefix(path, "/insert/") {
			body = data
		}
		r, err := http.NewRequestWithContext(t.Context(), "POST", base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("AccountID", "7")
		r.Header.Set("ProjectID", "9")
		r.Header.Set("Content-Type", "application/stream+json")
		resp, err := client.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		reply, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		if err != nil || resp.StatusCode/100 != 2 {
			t.Fatalf("%s HTTP %d %q: %v", path, resp.StatusCode, reply, err)
		}
	}
	env := environment{"VLOGSCLI_URL": base + "/select/logsql/query", "VLOGSCLI_ACCOUNT_ID": "7", "VLOGSCLI_PROJECT_ID": "9"}
	for _, tc := range []struct{ format, want string }{
		{"json", "{\"_msg\":\"payment failed\"}\n"},
		{"pretty", "{\n  \"_msg\": \"payment failed\"\n}\n"},
		{"compact", "payment failed\n"},
		{"logfmt", "_msg=\"payment failed\"\n"},
		{"csv", "_msg\npayment failed\n"},
	} {
		code, out, diag := invoke(t, env, "", "-format", tc.format, "-since", "5m", "level:=error | fields _msg")
		if code != 0 || out != tc.want || diag != "" {
			t.Errorf("%s status %d, output %q, diagnostics %q", tc.format, code, out, diag)
		}
	}
	code, out, diag := invoke(t, env, "\\tail level:=error | fields _time,_msg;\n", "-tail.offset=0s", "-since=5m", "-timeout=5s", "-limit=1", "-format=compact")
	if code != 0 || !strings.HasSuffix(out, " payment failed\n") || diag != "" {
		t.Fatal(code, out, diag)
	}
	code, out, diag = invoke(t, env, "", "-histogram", "-format=json", "-group=app", "-step=1m", "-since=5m", "*")
	var result hitResponse
	if code != 0 || diag != "" || json.Unmarshal([]byte(out), &result) != nil || len(result.Hits) != 2 {
		t.Fatal(code, out, diag)
	}
	for _, series := range result.Hits {
		want := map[string]int64{"cart": 2, "mail": 1}[series.Fields["app"]]
		if want == 0 || series.Total != want {
			t.Errorf("unexpected histogram %+v", series)
		}
	}
	code, out, diag = invoke(t, env, "", "-projectID=0", "*")
	if code != 0 || out != "" || diag != "" {
		t.Fatal("unexpected cross-tenant rows", code, out, diag)
	}
}
