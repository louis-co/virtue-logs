package ingest

import (
	"bytes"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"strconv"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

// Compare the shared wire contract using the installed release's HTTP API.
// Inputs are synthetic. The encoded bytes are from Grafana's Loki push
// package, Collector plogotlp, a Go SDK gzip exporter and a manual Loki JSON
// request. OTLP JSON and OTLP gRPC are extensions tested separately.
func TestLokiOTLPReferenceCompatibility(t *testing.T) {
	base, client := testoracle.Start(t)
	for i, c := range []struct {
		name, file, path, contentType string
		headers                       map[string]string
		status, count                 int
	}{
		{"loki snappy", "alloy-promtail.pb.snappy", lokiPath, telemetryProtoType, nil, 204, 3},
		{"loki explicit snappy", "alloy-promtail.pb.snappy", lokiPath, telemetryProtoType, map[string]string{"Content-Encoding": "snappy"}, 204, 3},
		{"loki prefixed", "alloy-promtail.pb.snappy", lokiPath, telemetryProtoType, map[string]string{"VL-Loki-Message-Fields-Prefix": "payload.", "VL-Msg-Field": "payload._msg"}, 204, 3},
		{"loki JSON", "loki-push.json", lokiPath, "application/json", nil, 204, 3},
		{"loki opaque JSON", "loki-push.json", lokiPath, "application/json", map[string]string{"VL-Loki-Disable-Message-Parsing": "1"}, 204, 3},
		{"collector protobuf", "collector.pb", otlpPath, telemetryProtoType, nil, 200, 3},
		{"collector selectors", "collector.pb", otlpPath, telemetryProtoType, map[string]string{"VL-Msg-Field": "msg,message,body", "VL-Stream-Fields": "k8s.namespace.name", "VL-Ignore-Fields": "blob"}, 200, 3},
		{"Go SDK gzip", "otel-go-sdk.pb.gz", otlpPath, telemetryProtoType, map[string]string{"Content-Encoding": "gzip"}, 200, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			tenant := logdata.Tenant{Account: uint32(i + 1), Project: 37}
			scope := map[string]string{"AccountID": strconv.Itoa(i + 1), "ProjectID": "37"}
			headers := maps.Clone(scope)
			headers["Content-Type"] = c.contentType
			maps.Copy(headers, c.headers)
			body := telemetryFixture(t, c.file)
			w, got := telemetryRequest(t, &Server{}, c.path, body, c.contentType, headers, c.status)
			if got.tenant != tenant || len(got.rows) != c.count {
				t.Fatalf("local tenant %v, received %d events", got.tenant, len(got.rows))
			}
			call := func(method, path string, body []byte, h map[string]string) (int, []byte) {
				t.Helper()
				req, err := http.NewRequestWithContext(t.Context(), method, base+path, bytes.NewReader(body))
				if err != nil {
					t.Fatal(err)
				}
				for name, value := range h {
					req.Header.Set(name, value)
				}
				res, err := client.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer res.Body.Close()
				data, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
				if err != nil {
					t.Fatal(err)
				}
				return res.StatusCode, data
			}
			code, resp := call("POST", c.path, body, headers)
			if code != w.Code || !bytes.Equal(resp, w.Body.Bytes()) {
				t.Fatalf("reference HTTP %d %q, local %d %q", code, resp, w.Code, w.Body.Bytes())
			}
			if code, data := call("POST", "/internal/force_flush", nil, nil); code/100 != 2 {
				t.Fatalf("flush HTTP %d %s", code, data)
			}
			code, data := call("GET", "/select/logsql/query?query=%2A", nil, scope)
			if code != 200 {
				t.Fatalf("query HTTP %d %s", code, data)
			}
			// Each fixture assigns a unique nanosecond timestamp per row.
			// Match by timestamp regardless of batch/stream read order.
			want := map[string]map[string]string{}
			dec := json.NewDecoder(bytes.NewReader(data))
			for dec.More() {
				var fields map[string]string
				if err := dec.Decode(&fields); err != nil {
					t.Fatal(err)
				}
				ts := fields["_time"]
				if ts == "" || want[ts] != nil {
					t.Fatalf("missing or repeated reference timestamp %q", ts)
				}
				if len(fields["_stream_id"]) != 48 {
					t.Fatalf("invalid reference stream ID for %s", ts)
				}
				delete(fields, "_stream_id")
				want[ts] = fields
			}
			if len(want) != c.count {
				t.Fatalf("reference returned %d events, expected %d", len(want), c.count)
			}
			for _, r := range got.rows {
				local := maps.Clone(r.Fields)
				ts := logdata.FormatTime(r.Time)
				if local["_stream_id"] != logdata.StreamID(tenant, local["_stream"]) {
					t.Fatalf("invalid local stream ID for %s", ts)
				}
				// The opaque ID is generated independently in each database.
				delete(local, "_stream_id")
				if !maps.Equal(local, want[ts]) {
					t.Errorf("event %s\nreference %v\nlocal %v", ts, want[ts], local)
				}
				delete(want, ts)
			}
			if len(want) != 0 {
				t.Fatalf("missing %d reference events", len(want))
			}
		})
	}
}
