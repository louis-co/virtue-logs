package ingest

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
	collector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	logs "go.opentelemetry.io/proto/otlp/logs/v1"
	resource "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func otlpText(v string) *common.AnyValue {
	return &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: v}}
}
func otlpStringAttr(k, v string) *common.KeyValue {
	return &common.KeyValue{Key: k, Value: otlpText(v)}
}
func otlpIntAttr(k string, v int64) *common.KeyValue {
	return &common.KeyValue{Key: k, Value: &common.AnyValue{Value: &common.AnyValue_IntValue{IntValue: v}}}
}

// Synthetic collector-shaped exports. The file-log shape mirrors the live
// receiver in tests/senders/config/otelcol.yaml. The mixed case reuses captured
// Collector records with arrays, structured bodies and shadowed attributes.
func otlpWorkload(t testing.TB, kind string, n int) *collector.ExportLogsServiceRequest {
	t.Helper()
	req := new(collector.ExportLogsServiceRequest)
	if kind == "Structured" {
		if err := proto.Unmarshal(telemetryFixture(t, "collector.pb"), req); err != nil {
			t.Fatal(err)
		}
		group := req.ResourceLogs[0]
		var samples []*logs.LogRecord
		for _, sl := range group.ScopeLogs {
			samples = append(samples, sl.LogRecords...)
		}
		group.ScopeLogs = group.ScopeLogs[:1]
		sl := group.ScopeLogs[0]
		sl.LogRecords = nil
		for i := range n {
			r := proto.Clone(samples[i%len(samples)]).(*logs.LogRecord)
			r.TimeUnixNano = uint64(telemetryTime) + uint64(i)
			sl.LogRecords = append(sl.LogRecords, r)
		}
		return req
	}
	for start := 0; start < n; start += 128 {
		index := start / 128
		res := &resource.Resource{Attributes: []*common.KeyValue{otlpStringAttr("service.name", fmt.Sprintf("checkout-%d", index))}}
		scope := &common.InstrumentationScope{Name: "otelcol/filelog", Version: "0.167.0"}
		if kind == "SDK" || kind == "Policy" {
			for _, kv := range [][2]string{
				{"service.version", "1.9"}, {"deployment.environment.name", "test"},
				{"cloud.region", "eu-central-1"}, {"k8s.namespace.name", "storefront"},
				{"k8s.pod.name", fmt.Sprintf("checkout-%d-7cc8f9", index)},
				{"host.name", fmt.Sprintf("node-%d", index)}, {"telemetry.sdk.language", "go"},
				{"telemetry.sdk.name", "opentelemetry"}, {"telemetry.sdk.version", "1.40.0"},
			} {
				res.Attributes = append(res.Attributes, otlpStringAttr(kv[0], kv[1]))
			}
			scope = &common.InstrumentationScope{Name: "storefront.checkout", Version: "2.5.0", Attributes: []*common.KeyValue{otlpStringAttr("library", "go")}}
		}
		sl := &logs.ScopeLogs{Scope: scope}
		req.ResourceLogs = append(req.ResourceLogs, &logs.ResourceLogs{Resource: res, ScopeLogs: []*logs.ScopeLogs{sl}})
		for i := start; i < min(start+128, n); i++ {
			id := strconv.Itoa(i)
			r := &logs.LogRecord{
				ObservedTimeUnixNano: uint64(telemetryTime) + uint64(i)*1009,
				Body:                 otlpText("checkout request " + id),
				Attributes:           []*common.KeyValue{otlpStringAttr("event_id", "order-"+id), otlpStringAttr("level", "error"), otlpIntAttr("http.status", 503)},
			}
			if kind == "SDK" || kind == "Policy" {
				r.TimeUnixNano = r.ObservedTimeUnixNano - 67
				r.SeverityNumber = logs.SeverityNumber_SEVERITY_NUMBER_INFO
				r.SeverityText = "INFO"
				r.TraceId = make([]byte, 16)
				r.SpanId = make([]byte, 8)
				binary.BigEndian.PutUint64(r.TraceId[8:], uint64(i+1))
				binary.BigEndian.PutUint64(r.SpanId, uint64(i+7))
				r.Attributes = append(r.Attributes,
					otlpIntAttr("customer.id", 9007199254740993+int64(i)),
					otlpStringAttr("http.request.method", "POST"),
					otlpStringAttr("url.path", "/orders/"+id),
					&common.KeyValue{Key: "retryable", Value: &common.AnyValue{Value: &common.AnyValue_BoolValue{BoolValue: i%10 == 0}}},
				)
			}
			sl.LogRecords = append(sl.LogRecords, r)
		}
	}
	return req
}

func otlpTestJSON(t testing.TB, req *collector.ExportLogsServiceRequest) []byte {
	t.Helper()
	data, err := (protojson.MarshalOptions{UseEnumNumbers: true}).Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	// OTLP JSON uses hex for these two IDs. Preserve other bytes fields
	// and all numeric spellings as emitted by the generated encoder.
	var obj map[string]any
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(&obj); err != nil {
		t.Fatal(err)
	}
	for i, g := range req.ResourceLogs {
		group := obj["resourceLogs"].([]any)[i].(map[string]any)
		for j, sl := range g.ScopeLogs {
			scope := group["scopeLogs"].([]any)[j].(map[string]any)
			for k, r := range sl.LogRecords {
				record := scope["logRecords"].([]any)[k].(map[string]any)
				if len(r.TraceId) > 0 {
					record["traceId"] = hex.EncodeToString(r.TraceId)
				}
				if len(r.SpanId) > 0 {
					record["spanId"] = hex.EncodeToString(r.SpanId)
				}
			}
		}
	}
	data, err = json.Marshal(obj)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func otlpMemoryClient(t testing.TB, s *Server, opts ...grpc.ServerOption) collector.LogsServiceClient {
	t.Helper()
	listener := bufconn.Listen(4 << 20)
	g := grpc.NewServer(opts...)
	s.RegisterGRPC(g)
	go func() { _ = g.Serve(listener) }()
	t.Cleanup(func() { g.Stop(); listener.Close() })
	conn, err := grpc.NewClient("passthrough:///otlp-benchmark", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return collector.NewLogsServiceClient(conn)
}

func BenchmarkOTLPReceiver(b *testing.B) {
	for _, kind := range []string{"Collector", "SDK", "Structured", "Policy", "Single"} {
		b.Run(kind, func(b *testing.B) {
			n := 512
			if kind == "Single" {
				n = 1
			}
			req := otlpWorkload(b, kind, n)
			methods := []string{"Export", "HTTPProto", "GRPC"}
			switch kind {
			case "Policy", "Single":
				methods = []string{"HTTPProto"}
			case "Collector", "SDK":
				methods = append(methods, "HTTPGzip", "HTTPJSON")
			}
			for _, method := range methods {
				b.Run(method, func(b *testing.B) {
					var total, packed atomic.Uint64
					tenant := logdata.Tenant{Account: 71, Project: 9}
					s := &Server{
						Write: func(_ context.Context, t logdata.Tenant, rows []logdata.Row) error {
							if t != tenant {
								return fmt.Errorf("unexpected tenant %v", t)
							}
							total.Add(uint64(len(rows)))
							return nil
						},
						WritePacked: func(_ context.Context, t logdata.Tenant, p *logdata.PackedRows) error {
							if t != tenant {
								return fmt.Errorf("unexpected tenant %v", t)
							}
							packed.Add(uint64(len(p.Rows)))
							total.Add(uint64(len(p.Rows)))
							return nil
						},
					}
					ctx := b.Context()
					header := make(http.Header)
					tenant.SetHeaders(header)
					md := metadata.Pairs("accountid", "71", "projectid", "9")
					if kind == "Collector" {
						header.Set("VL-Stream-Fields", "service.name")
						md.Set("vl-stream-fields", "service.name")
					}
					if kind == "Policy" {
						ctx = WithWritePolicy(ctx, tenant, map[string]string{"region": "pinned"})
						header.Set("VL-Ignore-Fields", "customer.id")
					}
					switch method {
					case "Export":
						svc := otlpLogsService{server: s}
						ctx = metadata.NewIncomingContext(ctx, md)
						for b.Loop() {
							resp, err := svc.Export(ctx, req)
							if err != nil || resp.PartialSuccess != nil {
								b.Fatalf("export: %v %v", resp, err)
							}
						}
					case "GRPC":
						client := otlpMemoryClient(b, s)
						ctx = metadata.NewOutgoingContext(ctx, md)
						if _, err := client.Export(ctx, &collector.ExportLogsServiceRequest{}); err != nil {
							b.Fatal(err)
						}
						for b.Loop() {
							resp, err := client.Export(ctx, req)
							if err != nil || resp.PartialSuccess != nil {
								b.Fatalf("RPC: %v %v", resp, err)
							}
						}
					default:
						mux := http.NewServeMux()
						s.RegisterTelemetry(mux)
						data, err := proto.Marshal(req)
						if err != nil {
							b.Fatal(err)
						}
						header.Set("Content-Type", telemetryProtoType)
						switch method {
						case "HTTPGzip":
							data = telemetryGzip(b, data)
							header.Set("Content-Encoding", "gzip")
						case "HTTPJSON":
							data = otlpTestJSON(b, req)
							header.Set("Content-Type", "application/json")
						}
						b.SetBytes(int64(len(data)))
						for b.Loop() {
							r := httptest.NewRequestWithContext(ctx, http.MethodPost, otlpPath, bytes.NewReader(data))
							r.Header = header.Clone()
							w := httptest.NewRecorder()
							mux.ServeHTTP(w, r)
							if w.Code != http.StatusOK || w.Header().Get("X-Open-VLogs-Ingested") != strconv.Itoa(n) {
								b.Fatalf("HTTP %d: %s", w.Code, w.Body.String())
							}
						}
					}
					if got, want := total.Load(), uint64(b.N)*uint64(n); got != want {
						b.Fatalf("got %d rows, expected %d", got, want)
					}
					b.ReportMetric(float64(total.Load())/b.Elapsed().Seconds(), "rows/s")
					b.ReportMetric(float64(packed.Load())/float64(total.Load())*100, "packed%")
					b.ReportAllocs()
				})
			}
		})
	}
}
