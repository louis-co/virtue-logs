package collector

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

// Exercise the actual sender adapters, persistent queue, remote encoders and
// receiving handlers. An obsolete implicit label must not be resurrected as
// the visible field, with the user's override moved to record.job.
func TestSenderOverridesRelay(t *testing.T) {
	var mu sync.Mutex
	delivered := map[string][]received{}
	receiver := ingest.Server{Write: func(ctx context.Context, tenant logdata.Tenant, rows []logdata.Row) error {
		mu.Lock()
		defer mu.Unlock()
		route := ctx.Value(routeKey{}).(string)
		for _, row := range rows {
			delivered[route] = append(delivered[route], received{tenant, row})
		}
		return nil
	}}
	mux := http.NewServeMux()
	receiver.RegisterNative(mux)
	receiver.RegisterJSON(mux)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mux.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), routeKey{}, r.URL.Path)))
	}))
	t.Cleanup(target.Close)
	q := openQueue(t, Config{Dir: t.TempDir(), Destinations: []Destination{
		{URL: target.URL + "/insert/jsonline"},
		{URL: target.URL + "/insert/native"},
	}})
	const sent, receipt = 1780315200123456789, 1780315200123457000
	sender := &ingest.Server{Write: q.Write, Now: func() time.Time { return time.Unix(0, receipt) }}
	handler, err := Handler(q, sender, Auth{})
	if err != nil {
		t.Fatal(err)
	}
	tenant := logdata.Tenant{Account: 3, Project: 8}
	const loki = `{"streams":[{"stream":{"job":"orig","zone":"eu"},"values":[["1780315200123456789","important line",{"message":"metadata"}]]}]}`
	const otlp = `{"resourceLogs":[{"resource":{"attributes":[{"key":"job","value":{"stringValue":"orig"}},{"key":"zone","value":{"stringValue":"eu"}}]},"scopeLogs":[{"logRecords":[{"timeUnixNano":"1780315200123456789","body":{"stringValue":"important line"},"attributes":[{"key":"job","value":{"stringValue":"shadow"}}]}]}]}]}`
	const doc = `{"ts":1780315200123456789,"_msg":"important line","zone":"eu","job":"override"}`
	const parsed = `{"streams":[{"stream":{"job":"orig","zone":"eu"},"values":[["1780315200123456789","{\"message\":\"json\"}",{"_msg":"meta"}]]}]}`
	resourceOnly := strings.Replace(otlp, `,"attributes":[{"key":"job","value":{"stringValue":"shadow"}}]`, "", 1)
	for _, tc := range []struct {
		name, path, body, stream, job, shadow, msg string
		stamp                                      int64
		fields                                     map[string]string
	}{
		{"receipt time", "/insert/jsonline?_time_field=ts&_stream_fields=zone", `{"_time":"bad","_msg":"important line","zone":"eu","job":"override"}`, `{zone="eu"}`, "override", "", "important line", receipt, nil},
		{"document time", "/insert/jsonline?_time_field=ts&_stream_fields=zone&extra_fields=ts=bad", doc, `{zone="eu"}`, "override", "", "important line", sent, map[string]string{"ts": "bad"}},
		{"bulk time", "/insert/elasticsearch/_bulk?_time_field=missing,ts&_stream_fields=zone&ignore_fields=ts", "{\"index\":{}}\n" + doc + "\n", `{zone="eu"}`, "override", "", "important line", sent, map[string]string{"ts": ""}},
		{"opaque Loki", "/insert/loki/api/v1/push?_msg_field=message&disable_message_parsing=1&extra_fields=job=override", loki, `{zone="eu"}`, "override", "", "important line", sent, map[string]string{"message": "metadata"}},
		{"explicit Loki message", "/insert/loki/api/v1/push?_msg_field=message", parsed, `{job="orig",zone="eu"}`, "orig", "", "meta", sent, map[string]string{"message": ""}},
		{"OTLP override", "/v1/logs?extra_fields=job=override", otlp, `{zone="eu"}`, "override", "", "important line", sent, nil},
		{"resource excluded", "/v1/logs?extra_fields=job=override&_msg_field=job,body", resourceOnly, `{zone="eu"}`, "override", "", "important line", sent, map[string]string{"body": ""}},
		{"attribute selected", "/v1/logs?extra_fields=job=override&_msg_field=job,body", otlp, `{zone="eu"}`, "override", "", "shadow", sent, map[string]string{"body": "important line"}},
		{"explicit labels", "/v1/logs?extra_fields=job=override&_stream_fields=job,zone", otlp, `{job="override",zone="eu"}`, "override", "", "important line", sent, nil},
		{"real collision", "/v1/logs", otlp, `{job="orig",zone="eu"}`, "orig", "shadow", "important line", sent, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest("POST", tc.path, strings.NewReader(tc.body))
			tenant.SetHeaders(r.Header)
			r.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			if w.Code/100 != 2 || w.Header().Get("X-Open-VLogs-Ingested") != "1" {
				t.Fatalf("relay HTTP %d %s", w.Code, w.Body.String())
			}
			drain(t, q)
			mu.Lock()
			defer mu.Unlock()
			for _, route := range []string{"/insert/jsonline", "/insert/native"} {
				events := delivered[route]
				if len(events) != 1 || events[0].tenant != tenant {
					t.Fatalf("%s: %+v", route, events)
				}
				row := events[0].row
				f := row.Fields
				if row.Time != tc.stamp || f["_time"] != logdata.FormatTime(tc.stamp) || f["_msg"] != tc.msg || f["zone"] != "eu" ||
					f["job"] != tc.job || f["record.job"] != tc.shadow || f["_stream"] != tc.stream ||
					f["_stream_id"] != logdata.StreamID(tenant, tc.stream) {
					t.Errorf("%s: %+v", route, row)
				}
				for k, want := range tc.fields {
					if f[k] != want {
						t.Errorf("%s: field %q = %q, want %q", route, k, f[k], want)
					}
				}
			}
			clear(delivered)
		})
	}
}
