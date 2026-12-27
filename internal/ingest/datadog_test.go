package ingest

import (
	"strings"
	"testing"
)

func TestDatadogAgentAndLambda(t *testing.T) {
	const body = `[
		{"message":"cache refresh","hostname":"edge4","service":"dns","ddsource":"go","ddtags":"env:test,canary,build:v1:beta,service:old","timestamp":1798200000123},
		{"message":{"message":"handler finished","status":"warn","lambda":{"request_id":"req2","cold":false,"ordinal":9007199254740993,"elapsed":13.75}},"service":"function"},
		{"message":"{\"payload\":\"kept as text\"}","timestamp":0,"ddtags":"env:dev"}
	]`
	for _, base := range []string{"", "/insert/datadog"} {
		for _, encoding := range []string{"", "gzip", "deflate", "zstd"} {
			t.Run(base+"/"+encoding, func(t *testing.T) {
				h := newJSONReceiver(&Server{DatadogOptions: Options{StreamFields: []string{"service", "hostname"}, IgnoreFields: []string{"ddsource"}}})
				w := h.request(t, "GET", base+"/api/v1/validate", "", nil)
				if w.Code != 200 || w.Body.String() != `{"valid":true}` || len(h.rows) != 0 {
					t.Fatal(w.Code, w.Body.String(), h.rows)
				}
				w = h.request(t, "POST", base+"/api/v2/logs", "{}", map[string]string{"Content-Encoding": encoding})
				if w.Code != 202 || w.Body.String() != "{}" || len(h.rows) != 0 {
					t.Fatal("Datadog HTTP startup probe", w.Code, w.Body.String(), h.rows)
				}
				w = h.request(t, "POST", base+"/api/v2/logs", body, map[string]string{
					"Content-Encoding": encoding, "Content-Type": "application/json", "DD-Message-Timestamp": "1798200012001", "AccountID": "19", "ProjectID": "2",
				})
				if w.Code != 202 || w.Body.String() != "{}" || len(h.rows) != 3 || h.tenants[0].String() != "19:2" {
					t.Fatal(w.Code, w.Body.String(), h.rows, h.tenants)
				}
				jsonAssertFields(t, h.rows[0], map[string]string{"_msg": "cache refresh", "_time": "2026-12-25T12:00:00.123Z", "_stream": `{hostname="edge4",service="dns"}`, "env": "test", "canary": "no_label_value", "build": "v1:beta", "service": "dns"})
				for _, k := range []string{"message", "timestamp", "ddtags", "ddsource"} {
					if _, ok := h.rows[0].Fields[k]; ok {
						t.Errorf("unexpected %q in %+v", k, h.rows[0])
					}
				}
				jsonAssertFields(t, h.rows[1], map[string]string{"_msg": "handler finished", "_time": "2026-12-25T12:00:12.001Z", "_stream": `{service="function"}`, "request_id": "req2", "cold": "false", "elapsed": "13.75", "ordinal": "9007199254740993", "status": "warn"})
				jsonAssertFields(t, h.rows[2], map[string]string{"_msg": `{"payload":"kept as text"}`, "_time": "2026-12-25T12:00:12.001Z", "_stream": "{}", "env": "dev"})
			})
		}
	}
}

func TestDatadogOptionsAndRejections(t *testing.T) {
	h := newJSONReceiver(&Server{DatadogOptions: Options{StreamFields: []string{"hostname"}}})
	w := h.request(t, "POST", "/api/v2/logs?_stream_fields=service&ignore_fields=private*", `[{"service":"edge","message":"done","private.info":"ignored"}]`, nil)
	if w.Code != 202 || len(h.rows) != 1 {
		t.Fatal(w.Code, w.Body.String())
	}
	jsonAssertFields(t, h.rows[0], map[string]string{"_msg": "done", "_stream": `{service="edge"}`, "_time": "2026-12-25T12:00:00.000000789Z"})
	if _, ok := h.rows[0].Fields["private.info"]; ok {
		t.Fatal("ignored field stored")
	}
	for _, bad := range []string{
		`{"message":"missing array"}`, `[] trailing`, `[null]`, `[{"message":123}]`,
		`[{"message":{"lambda":[]}}]`, `[{"message":{"lambda":{"bad":{}}}}]`,
		`[{"ddtags":["a:b"]}]`, `[{"timestamp":1798200000.125}]`,
		`[{"timestamp":"1798200000123"}]`, `[{"timestamp":9223372036854775807}]`, `[{"status":400}]`,
	} {
		w = h.request(t, "POST", "/api/v2/logs", bad, nil)
		if w.Code != 400 || len(h.rows) != 1 {
			t.Fatalf("%q got %d %s", bad, w.Code, w.Body.String())
		}
	}
	w = h.request(t, "POST", "/api/v2/logs", `[{"message":"ignored"}]`, map[string]string{"DD-Message-Timestamp": "bad"})
	if w.Code != 400 || len(h.rows) != 1 {
		t.Fatal(w.Code, h.rows)
	}
	w = h.request(t, "POST", "/api/v2/logs", `[{"message":"first"},{"message":42},{"message":"last"}]`, nil)
	if w.Code != 400 || len(h.rows) != 2 || h.rows[1].Fields["_msg"] != "first" {
		t.Fatal(w.Code, h.rows)
	}
	limited := newJSONReceiver(&Server{DatadogMaxRequestSize: 128})
	w = limited.request(t, "POST", "/api/v2/logs", `[{"message":"`+strings.Repeat("a", 1024)+`"}]`, map[string]string{"Content-Encoding": "gzip"})
	if w.Code != 400 || len(limited.rows) != 0 {
		t.Fatal(w.Code, limited.rows)
	}
}

func TestDatadogNestedEventTime(t *testing.T) {
	h := newJSONReceiver(&Server{})
	w := h.request(t, "POST", "/api/v2/logs", `[
	  {"message":{"timestamp":1798200000123,"message":"function","lambda":{"request_id":"invoke-1"},"status":"info"}},
	  {"timestamp":1798200000456,"message":{"timestamp":1798200000123,"message":"priority"}},
	  {"message":{"timestamp":0,"message":"fallback"}}
	]`, map[string]string{"DD-Message-Timestamp": "1798200012999"})
	if w.Code != 202 || len(h.rows) != 3 {
		t.Fatal(w.Code, w.Body.String())
	}
	for i, want := range []string{"2026-12-25T12:00:00.123Z", "2026-12-25T12:00:00.456Z", "2026-12-25T12:00:12.999Z"} {
		jsonAssertFields(t, h.rows[i], map[string]string{"_time": want})
	}
	for _, bad := range []string{"9223372036854775807", "1798200000123.1", "null"} {
		res := h.request(t, "POST", "/api/v2/logs", `[{"message":{"message":"bad","timestamp":`+bad+`}}]`, nil)
		if res.Code != 400 || len(h.rows) != 3 {
			t.Fatal("invalid nested timestamp", res.Code)
		}
	}
}
