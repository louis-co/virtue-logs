package ingest

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestElasticCollectorStartup(t *testing.T) {
	h := newJSONReceiver(&Server{})
	for _, prefix := range []string{"/insert/elasticsearch", "/insert/opensearch"} {
		for _, suffix := range []string{"", "/", "/_license", "/_cluster/health", "/_index_template/filebeat", "/_ilm/policy/filebeat", "/_nodes/http", "/_rollup/job", "/_ingest/pipeline/access", "/_template/logstash", "/_component_template/agent", "/_bulk"} {
			for _, method := range []string{"GET", "HEAD"} {
				w := h.request(t, method, prefix+suffix, "", nil)
				if w.Code != 200 || w.Header().Get("X-Elastic-Product") != "Elasticsearch" || w.Header().Get("Content-Type") != "application/json" {
					t.Fatalf("%s %s got %d %v", method, suffix, w.Code, w.Header())
				}
				if method == "HEAD" {
					if w.Body.Len() != 0 {
						t.Fatalf("unexpected HEAD body for %s", suffix)
					}
					continue
				}
				if !json.Valid(w.Body.Bytes()) {
					t.Fatal(suffix, w.Body.String())
				}
				if suffix == "" && !strings.Contains(w.Body.String(), `"number":"8.9.0"`) {
					t.Fatal(w.Body.String())
				}
				if suffix == "/_license" && !strings.Contains(w.Body.String(), `"type":"oss"`) {
					t.Fatal(w.Body.String())
				}
			}
		}
	}
	for _, p := range []string{"/_ilm/policy/logstash", "/_index_template/filebeat", "/_ingest/pipeline/access"} {
		w := h.request(t, "PUT", "/insert/elasticsearch"+p, `{"settings":{}}`, nil)
		if w.Code != 200 || w.Body.String() != "{}" {
			t.Errorf("setup %s: %d %s", p, w.Code, w.Body.String())
		}
	}
	for _, p := range []string{"/_search", "/events/_doc", "/_delete_by_query", "/_ilm/policy-invalid"} {
		if w := h.request(t, "POST", "/insert/elasticsearch"+p, "{}", nil); w.Code < 400 {
			t.Errorf("acknowledged unknown path %s", p)
		}
	}
	if len(h.rows) != 0 {
		t.Fatal("setup requests generated logs")
	}
	custom := newJSONReceiver(&Server{ElasticVersion: "8.15.1"})
	if w := custom.request(t, "GET", "/insert/elasticsearch/", "", nil); !strings.Contains(w.Body.String(), "8.15.1") {
		t.Fatal(w.Body.String())
	}
}

func TestElasticBulkResponses(t *testing.T) {
	const body = `{"create":{"_index":"logs","_id":"11"}}
{"message":"a","@timestamp":1798200000.123456789,"host":{"name":"node-1"}}
{"index":{"_index":"logs","_id":"12"}}
{"message":"b","@timestamp":1798200001000123456}`
	for _, path := range []string{"/insert/elasticsearch/_bulk", "/insert/elasticsearch/logs/_bulk", "/insert/opensearch/_bulk", "/_bulk"} {
		h := newJSONReceiver(&Server{})
		w := h.request(t, "PUT", path+"?_msg_field=message&_time_field=@timestamp&_stream_fields=host.name", strings.ReplaceAll(body, "\n", "\r\n"), map[string]string{"Content-Encoding": "gzip"})
		var response struct {
			Took   int64
			Errors bool
			Items  []struct{ Create struct{ Status int } }
		}
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &response) != nil || response.Errors || response.Took < 0 || len(response.Items) != 2 || len(h.rows) != 2 {
			t.Fatal(w.Code, w.Body.String(), h.rows)
		}
		for _, action := range response.Items {
			if action.Create.Status != 201 {
				t.Fatal(action)
			}
		}
		jsonAssertFields(t, h.rows[0], map[string]string{"_msg": "a", "_time": "2026-12-25T12:00:00.123456789Z", "_stream": `{host.name="node-1"}`})
		jsonAssertFields(t, h.rows[1], map[string]string{"_msg": "b", "_time": "2026-12-25T12:00:01.000123456Z", "_stream": "{}"})
	}
}

func TestElasticStopsAtFirstError(t *testing.T) {
	const prefix = `{"create":{}}
{"_msg":"accepted"}
`
	for _, bad := range []string{
		`{"update":{}}
{"_msg":"unsupported"}`,
		`{"delete":{}}`,
		`{"index":{},"create":{}}`,
		`{"index":true}`,
		`{"index":{}}
{"_time":"bad time"}`,
		`{"index":{}}
not JSON`,
		`{"index":{}}
[]`,
		`{"create":{}}
` + strings.Repeat("A", 100),
	} {
		h := newJSONReceiver(&Server{MaxLineBytes: 64})
		w := h.request(t, "POST", "/insert/elasticsearch/_bulk", prefix+bad+"\n"+prefix, nil)
		if w.Code != 400 || len(h.rows) != 1 || !strings.Contains(w.Body.String(), "record 2") || w.Header().Get("X-Elastic-Product") != "Elasticsearch" || w.Header().Get("X-Open-VLogs-Skipped") != "1" {
			t.Fatalf("bad %q, got %d %v %s %+v", bad, w.Code, w.Header(), w.Body.String(), h.rows)
		}
	}
	h := newJSONReceiver(&Server{})
	w := h.request(t, "POST", "/insert/elasticsearch/_bulk", prefix+`{"create":{}}`, nil)
	if w.Code != 400 || len(h.rows) != 1 || !strings.Contains(w.Body.String(), "missing document") {
		t.Fatal(w.Code, w.Body.String())
	}
}

type elasticCountingWriter struct {
	h              http.Header
	largest, bytes int
}

func (w *elasticCountingWriter) Header() http.Header { return w.h }
func (w *elasticCountingWriter) WriteHeader(int)     {}
func (w *elasticCountingWriter) Write(data []byte) (int, error) {
	w.largest = max(w.largest, len(data))
	w.bytes += len(data)
	return len(data), nil
}

func TestElasticBulkReplyUsesBoundedWrites(t *testing.T) {
	h := newJSONReceiver(&Server{})
	body := strings.Repeat("{\"index\":{}}\n{\"_msg\":\"x\"}\n", 4096)
	w := &elasticCountingWriter{h: http.Header{}}
	h.mux.ServeHTTP(w, httptest.NewRequest("POST", "/insert/elasticsearch/_bulk", strings.NewReader(body)))
	if w.bytes < 100000 || w.largest > 32768 || len(h.rows) != 4096 {
		t.Fatal(w.bytes, w.largest, len(h.rows))
	}
}
