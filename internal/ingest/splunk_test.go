package ingest

import (
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func TestSplunkBatchedHEC(t *testing.T) {
	const body = `{"time":1798200000.125,"host":"node9","source":"docker","sourcetype":"container","event":{"line":"started","source":"stdout","tag":"api"}}{"time":1798200001,"host":"node9","source":"cron","event":"finished","fields":{"exit":0}}
{"event":{"message":"fallback","line":"line","log":"preferred","severity":"INFO"},"time":"2026-12-25T12:00:02.000000001Z"}
{"event":{"message":"last"},"host":"edge","time":"1798200003.125"}`
	for _, base := range []string{"", "/insert/splunk"} {
		for _, suffix := range []string{"/event", "/event/1.0", ""} {
			t.Run(base+suffix, func(t *testing.T) {
				h := newJSONReceiver(&Server{SplunkTenant: logdata.Tenant{Account: 23, Project: 7}})
				path := base + "/services/collector"
				w := h.request(t, "GET", path+"/health", "", nil)
				if w.Code != 200 || !strings.Contains(w.Body.String(), `"code":17`) {
					t.Fatal(w.Code, w.Body.String())
				}
				w = h.request(t, "POST", path+suffix, body, map[string]string{"Content-Type": "application/json", "Content-Encoding": "gzip"})
				if w.Code != 200 || w.Body.String() != `{"text":"Success","code":0}` || len(h.rows) != 4 || h.tenants[0].String() != "23:7" {
					t.Fatal(w.Code, w.Body.String(), h.rows, h.tenants)
				}
				jsonAssertFields(t, h.rows[0], map[string]string{"_msg": "started", "_time": "2026-12-25T12:00:00.125Z", "_stream": `{host="node9",source="docker",sourcetype="container"}`, "event.source": "stdout", "event.tag": "api"})
				jsonAssertFields(t, h.rows[1], map[string]string{"_msg": "finished", "_time": "2026-12-25T12:00:01Z", "_stream": `{host="node9",source="cron"}`, "fields.exit": "0"})
				jsonAssertFields(t, h.rows[2], map[string]string{"_msg": "preferred", "_time": "2026-12-25T12:00:02.000000001Z", "_stream": "{}", "event.line": "line", "event.message": "fallback"})
				jsonAssertFields(t, h.rows[3], map[string]string{"_msg": "last", "_time": "2026-12-25T12:00:03.125Z", "_stream": `{host="edge"}`})
			})
		}
	}
}

func TestSplunkHECOptions(t *testing.T) {
	h := newJSONReceiver(&Server{
		SplunkTenant:  logdata.Tenant{Account: 12, Project: 1},
		SplunkOptions: Options{MsgFields: []string{"event.details"}, StreamFields: []string{"region"}, TimeFields: []string{"at"}, IgnoreFields: []string{"secret*"}, PreserveJSONKeys: map[string]bool{"event.object": true}},
	})
	const body = `{"region":"eu","secret":"drop","host":"node","at":1798200001,"event":{"details":"short","object":{"id":"x"},"verbose":"long"}}`
	w := h.request(t, "POST", "/services/collector/event", body, nil)
	if w.Code != 200 || len(h.rows) != 1 || h.tenants[0].String() != "12:1" {
		t.Fatal(w.Code, w.Body.String())
	}
	jsonAssertFields(t, h.rows[0], map[string]string{"_msg": "short", "_time": "2026-12-25T12:00:01Z", "_stream": `{region="eu"}`, "event.object": `{"id":"x"}`})
	if _, ok := h.rows[0].Fields["secret"]; ok {
		t.Fatal("ignored field stored")
	}
	w = h.request(t, "POST", "/services/collector/event?_msg_field=event.verbose", body, map[string]string{"AccountID": "0", "ProjectID": "0", "VL-Stream-Fields": "host", "VL-Msg-Field": "bad"})
	if w.Code != 200 || len(h.rows) != 2 || h.tenants[1].String() != "0:0" {
		t.Fatal(w.Code, w.Body.String())
	}
	jsonAssertFields(t, h.rows[1], map[string]string{"_msg": "long", "_stream": `{host="node"}`})
}

func TestSplunkValidationAndRecovery(t *testing.T) {
	h := newJSONReceiver(&Server{SplunkMaxRequestSize: 128})
	for _, bad := range []string{`[{"event":"array"}]`, "bad", `{"event":"bad"`, "null", `{"event":"` + strings.Repeat("x", 200) + `"}`} {
		w := h.request(t, "POST", "/services/collector/event", bad, map[string]string{"Content-Encoding": "zstd"})
		if w.Code != 400 || len(h.rows) != 0 {
			t.Fatalf("%q got %d", bad, w.Code)
		}
	}
	w := h.request(t, "POST", "/services/collector/event", `{"event":"one"}{"event":"invalid","time":"bad"}{"event":"three"}`, nil)
	if w.Code != 200 || len(h.rows) != 2 || h.rows[1].Fields["_msg"] != "three" || w.Header().Get("X-Open-VLogs-Skipped") != "1" {
		t.Fatal(w.Code, h.rows, w.Header())
	}
	w = h.request(t, "GET", "/services/collector/event", "", nil)
	if w.Code != 405 {
		t.Fatal(w.Code)
	}
}

func TestSplunkRaw(t *testing.T) {
	h := newJSONReceiver(&Server{})
	const path = "/insert/splunk/services/collector/raw?host=edge&source=file&index=audit&sourcetype=access&time=1798200000.125"
	w := h.request(t, "POST", path, "missing channel", nil)
	if w.Code != 400 || !strings.Contains(w.Body.String(), `"code":10`) || len(h.rows) != 0 {
		t.Fatal(w.Code, w.Body.String())
	}
	const channel = "90d171c4-7975-4b1b-8a03-652416bc968d"
	w = h.request(t, "POST", path, "GET / HTTP/1.1\r\n{\"event\":\"literal\"}\n", map[string]string{"X-Splunk-Request-Channel": channel})
	if w.Code != 200 || len(h.rows) != 2 {
		t.Fatal(w.Code, h.rows)
	}
	jsonAssertFields(t, h.rows[0], map[string]string{"_msg": "GET / HTTP/1.1", "_stream": `{host="edge",source="file",sourcetype="access"}`, "index": "audit", "_time": "2026-12-25T12:00:00.125Z"})
	jsonAssertFields(t, h.rows[1], map[string]string{"_msg": `{"event":"literal"}`})
	w = h.request(t, "POST", "/services/collector/raw/1.0?channel="+channel, "tail", nil)
	if w.Code != 200 || len(h.rows) != 3 || h.rows[2].Fields["_msg"] != "tail" {
		t.Fatal(w.Code, h.rows)
	}
}

func TestDockerSplunkMixedFormats(t *testing.T) {
	input := `{"event":{"line":{"message":"structured","ticket":203},"source":"stdout","tag":"job"}}{"event":{"line":"literal","source":"stderr"}}{"event":{"line":{"msg":"nested"},"message":"priority"}}`
	for _, route := range []string{"/services/collector/event/1.0", "/insert/splunk/services/collector/event/1.0"} {
		h := newJSONReceiver(&Server{})
		w := h.request(t, "OPTIONS", route, "", nil)
		if w.Code != 200 || w.Body.Len() != 0 || len(h.rows) != 0 || w.Header().Get("Allow") != "POST, OPTIONS" {
			t.Fatal(w.Code, w.Body, w.Header())
		}
		w = h.request(t, "POST", route, input, map[string]string{"Content-Encoding": "gzip"})
		if w.Code != 200 || len(h.rows) != 3 || w.Header().Get("X-Open-VLogs-Ingested") != "3" {
			t.Fatal(w.Code, w.Body, len(h.rows))
		}
		jsonAssertFields(t, h.rows[0], map[string]string{"_msg": "structured", "event.line.ticket": "203", "event.tag": "job", "event.source": "stdout"})
		jsonAssertFields(t, h.rows[1], map[string]string{"_msg": "literal", "event.source": "stderr"})
		jsonAssertFields(t, h.rows[2], map[string]string{"_msg": "priority", "event.line.msg": "nested"})
		w = h.request(t, "POST", route+"?_msg_field=event.tag&ignore_fields=event.line.message", input, nil)
		if w.Code != 200 || len(h.rows) != 6 {
			t.Fatal(w.Code, len(h.rows))
		}
		jsonAssertFields(t, h.rows[3], map[string]string{"_msg": "job", "event.line.message": ""})
	}
}
