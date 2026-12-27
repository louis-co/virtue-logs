package ingest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	collector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	logs "go.opentelemetry.io/proto/otlp/logs/v1"
	resource "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type otlpTrial struct {
	request  *collector.ExportLogsServiceRequest
	protocol string
	headers  map[string]string
	prefix   bool
	failAt   int
	setup    func(*Server, context.Context) context.Context
}

type otlpOutcome struct {
	tenants    []logdata.Tenant
	writes     [][]logdata.Row
	debug      []logdata.Row
	clocks     int
	httpStatus int
	header     http.Header
	rpcStatus  codes.Code
	rejected   int64
	message    string
	metrics    Metrics
	flushCount uint64
}

func (tc otlpTrial) run(t *testing.T, enable bool) (otlpOutcome, []int) {
	t.Helper()
	var got otlpOutcome
	var captured []*logdata.PackedRows
	s := &Server{
		OpenTelemetryConsistentPrefix: tc.prefix,
		Now:                           func() time.Time { got.clocks++; return time.Unix(0, telemetryTime+int64(got.clocks)) },
		Debug:                         func(_ logdata.Tenant, r logdata.Row) { got.debug = append(got.debug, r) },
	}
	sink := func(t logdata.Tenant, rows []logdata.Row, p *logdata.PackedRows) error {
		got.tenants = append(got.tenants, t)
		got.writes = append(got.writes, rows)
		captured = append(captured, p)
		if tc.failAt == len(captured) {
			return errors.New("failed storage write")
		}
		return nil
	}
	s.Write = func(_ context.Context, t logdata.Tenant, rows []logdata.Row) error { return sink(t, rows, nil) }
	if enable {
		s.WritePacked = func(_ context.Context, t logdata.Tenant, p *logdata.PackedRows) error { return sink(t, nil, p) }
	}
	ctx := t.Context()
	if tc.setup != nil {
		ctx = tc.setup(s, ctx)
	}
	header := make(http.Header)
	logdata.Tenant{Account: 71, Project: 9}.SetHeaders(header)
	for k, v := range tc.headers {
		header.Set(k, v)
	}
	var resp *collector.ExportLogsServiceResponse
	switch tc.protocol {
	case "Export", "GRPC":
		md := metadata.MD{}
		for k, v := range header {
			md.Set(k, v...)
		}
		var err error
		if tc.protocol == "GRPC" {
			client := otlpMemoryClient(t, s)
			resp, err = client.Export(metadata.NewOutgoingContext(ctx, md), tc.request)
		} else {
			svc := otlpLogsService{server: s}
			resp, err = svc.Export(metadata.NewIncomingContext(ctx, md), tc.request)
		}
		got.rpcStatus = status.Code(err)
		if err != nil {
			got.message = status.Convert(err).Message()
		}
	default:
		header.Set("Content-Type", telemetryProtoType)
		data, err := proto.Marshal(tc.request)
		if err != nil {
			t.Fatal(err)
		}
		switch tc.protocol {
		case "HTTPGzip":
			data = telemetryGzip(t, data)
			header.Set("Content-Encoding", "gzip")
		case "HTTPJSON":
			data = otlpTestJSON(t, tc.request)
			header.Set("Content-Type", "application/json")
		case "HTTPProto":
		default:
			t.Fatal("unknown protocol")
		}
		w := httptest.NewRecorder()
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, otlpPath, bytes.NewReader(data))
		r.Header = header
		mux := http.NewServeMux()
		s.RegisterTelemetry(mux)
		mux.ServeHTTP(w, r)
		clear(data)
		got.header, got.httpStatus = w.Header(), w.Code
		if w.Code == http.StatusOK {
			resp = new(collector.ExportLogsServiceResponse)
			if tc.protocol == "HTTPJSON" {
				err = protojson.Unmarshal(w.Body.Bytes(), resp)
			} else {
				err = proto.Unmarshal(w.Body.Bytes(), resp)
			}
			if err != nil {
				t.Fatalf("invalid OTLP response: %v", err)
			}
		} else {
			got.message = w.Body.String()
		}
	}
	if x := resp.GetPartialSuccess(); x != nil {
		got.rejected = x.RejectedLogRecords
		got.message = x.ErrorMessage
	}
	got.metrics = s.Metrics()["opentelemetry"]
	got.flushCount, _ = s.FlushStats("opentelemetry")
	var sizes []int
	for i, p := range captured {
		if p != nil {
			got.writes[i] = verifyPackedBatch(t, got.tenants[i], p)
			sizes = append(sizes, len(p.Rows))
		}
	}
	return got, sizes
}

func (tc otlpTrial) compare(t *testing.T, packedSizes ...int) otlpOutcome {
	t.Helper()
	got, sizes := tc.equivalent(t)
	if !slices.Equal(sizes, packedSizes) {
		t.Fatalf("%s: got packed sizes %v want %v, counters %+v, reply %s", tc.protocol, sizes, packedSizes, got.metrics, got.message)
	}
	return got
}

func (tc otlpTrial) equivalent(t *testing.T) (otlpOutcome, []int) {
	t.Helper()
	want, _ := tc.run(t, false)
	got, sizes := tc.run(t, true)
	if len(got.writes) != len(want.writes) {
		t.Fatalf("changed write count %d want %d", len(got.writes), len(want.writes))
	}
	for i, rows := range got.writes {
		if len(rows) != len(want.writes[i]) {
			t.Fatalf("write %d length %d want %d", i, len(rows), len(want.writes[i]))
		}
		for j, a := range rows {
			b := want.writes[i][j]
			if a.Time != b.Time || !maps.Equal(a.Fields, b.Fields) {
				t.Fatalf("changed write %d row %d: %.1024v vs %.1024v", i, j, a, b)
			}
		}
	}
	saved := got.writes
	got.writes, want.writes = nil, nil
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("response or accounting differs: %+v vs %+v", got, want)
	}
	got.writes = saved
	return got, sizes
}

func TestOTLPPackedWire(t *testing.T) {
	for _, kind := range []string{"Collector", "SDK", "Structured"} {
		req := otlpWorkload(t, kind, 271)
		for _, transport := range []string{"HTTPProto", "HTTPGzip", "HTTPJSON", "GRPC"} {
			t.Run(kind+"/"+transport, func(t *testing.T) {
				tc := otlpTrial{request: req, protocol: transport}
				if kind == "Collector" {
					tc.headers = map[string]string{"VL-Stream-Fields": "service.name"}
				}
				got := tc.compare(t, 271)
				if got.metrics.Ingested != 271 || got.rejected != 0 {
					t.Fatalf("unexpected result %+v", got.metrics)
				}
			})
		}
	}
}

func TestOTLPPackedCaptured(t *testing.T) {
	for name, wire := range map[string][]byte{"collector": telemetryFixture(t, "collector.pb"), "collisions": collisionWire(t)} {
		req := new(collector.ExportLogsServiceRequest)
		if err := proto.Unmarshal(wire, req); err != nil {
			t.Fatal(err)
		}
		count := 3
		if name == "collisions" {
			count = 4
		}
		for _, prefix := range []bool{false, true} {
			for _, explicit := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/prefix=%t/selectors=%t", name, prefix, explicit), func(t *testing.T) {
					headers := collisionHeaders(prefix, explicit)
					delete(headers, "VL-Msg-Field")
					tc := otlpTrial{request: req, protocol: "HTTPProto", prefix: prefix, headers: headers}
					tc.compare(t, count)
				})
			}
		}
	}
}

func TestOTLPPackedPartial(t *testing.T) {
	req := otlpWorkload(t, "Collector", 7)
	sl := req.ResourceLogs[0].ScopeLogs[0]
	sl.LogRecords[1].TimeUnixNano = math.MaxUint64
	sl.LogRecords[2].Body = otlpText(strings.Repeat("x", 70))
	sl.LogRecords[3].Attributes = append(sl.LogRecords[3].Attributes, otlpStringAttr(strings.Repeat("x", 129), "v"))
	sl.LogRecords[4].Attributes = append(sl.LogRecords[4].Attributes, otlpStringAttr("empty", ""), otlpStringAttr("_stream_id", "foreign"))
	sl.LogRecords[5].TimeUnixNano = 0
	sl.LogRecords[5].ObservedTimeUnixNano = 0
	sl.LogRecords[5].Attributes = append(sl.LogRecords[5].Attributes, otlpStringAttr("_time", "bad"), otlpStringAttr("_stream", "bad"))
	bad := otlpStringAttr(strings.Repeat("a", 129), "v")
	req.ResourceLogs[0].ScopeLogs = append(req.ResourceLogs[0].ScopeLogs, &logs.ScopeLogs{Scope: &common.InstrumentationScope{Attributes: []*common.KeyValue{bad}}, LogRecords: []*logs.LogRecord{{}, {}}})
	req.ResourceLogs = append(req.ResourceLogs, &logs.ResourceLogs{Resource: &resource.Resource{Attributes: []*common.KeyValue{bad}}, ScopeLogs: []*logs.ScopeLogs{{LogRecords: []*logs.LogRecord{{}, {}}}}})
	for _, method := range []string{"HTTPProto", "HTTPJSON", "GRPC"} {
		t.Run(method, func(t *testing.T) {
			tc := otlpTrial{request: req, protocol: method, setup: func(s *Server, c context.Context) context.Context { s.MaxFields = 9; s.MaxLineBytes = 64; return c }}
			got := tc.compare(t, 3)
			if got.rejected != 8 || got.metrics.Invalid != 8 || got.metrics.Ingested != 3 || got.clocks != 1 {
				t.Fatalf("rejected %d, clocks %d, metrics %+v", got.rejected, got.clocks, got.metrics)
			}
		})
	}
}

func TestOTLPPackedControls(t *testing.T) {
	req := otlpWorkload(t, "Collector", 3)
	for _, header := range []string{"VL-Ignore-Fields", "VL-Decolorize-Fields", "VL-Preserve-Json-Keys", "VL-Extra-Fields", "VL-Msg-Field", "VL-Debug", "VL-Stream-Fields"} {
		t.Run(header, func(t *testing.T) {
			value := "level"
			switch header {
			case "VL-Extra-Fields":
				value = "service.name=extra"
			case "VL-Msg-Field":
				value = "body,message"
			case "VL-Debug":
				value = "1"
			case "VL-Stream-Fields":
				value = "_msg"
			}
			tc := otlpTrial{request: req, protocol: "HTTPProto", headers: map[string]string{header: value}}
			got := tc.compare(t)
			if got.metrics.Ingested+got.metrics.Debug != 3 {
				t.Fatalf("unexpected writes %+v", got.metrics)
			}
		})
	}
	tc := otlpTrial{request: req, protocol: "Export", setup: func(s *Server, c context.Context) context.Context {
		return WithWritePolicy(c, logdata.Tenant{Project: 35}, map[string]string{"service.name": "locked"})
	}}
	got := tc.compare(t)
	if got.tenants[0].Project != 35 || got.writes[0][0].Fields["service.name"] != "locked" {
		t.Fatal("missing policy")
	}
	tc.setup = func(s *Server, c context.Context) context.Context { s.ReportOTLPCollision = func(string) {}; return c }
	tc.compare(t)
	tc = otlpTrial{request: otlpWorkload(t, "Single", 1), protocol: "HTTPProto"}
	tc.compare(t)
}

func TestOTLPPackedBoundaries(t *testing.T) {
	req := otlpWorkload(t, "Collector", 2103)
	for _, method := range []string{"HTTPProto", "GRPC"} {
		t.Run(method, func(t *testing.T) {
			tc := otlpTrial{request: req, protocol: method}
			tc.compare(t, 1024, 1024, 55)
			tc.failAt = 2
			got := tc.compare(t, 1024, 1024)
			if got.metrics.Ingested != 1024 || got.metrics.Failures != 1024 || got.flushCount != 2 ||
				(got.httpStatus != http.StatusServiceUnavailable && got.rpcStatus != codes.Unavailable) {
				t.Fatalf("wrong failure counts %+v", got.metrics)
			}
		})
	}
	t.Run("normalized bytes", func(t *testing.T) {
		req := otlpWorkload(t, "Collector", 34)
		for _, r := range req.ResourceLogs[0].ScopeLogs[0].LogRecords {
			r.Body = otlpText(strings.Repeat("🚲", 32<<10))
		}
		otlpTrial{request: req, protocol: "HTTPProto"}.compare(t, 32, 2)
	})
	t.Run("name exhaustion", func(t *testing.T) {
		req := otlpWorkload(t, "Collector", 1029)
		count := 0
		for _, rl := range req.ResourceLogs {
			for _, r := range rl.ScopeLogs[0].LogRecords {
				if count < 1024 {
					for i := range 5 {
						r.Attributes = append(r.Attributes, otlpIntAttr(fmt.Sprintf("key%d", count*5+i), int64(count)))
					}
				}
				count++
			}
		}
		otlpTrial{request: req, protocol: "HTTPProto"}.compare(t, 5)
	})
}

func TestOTLPPackedChangingScopes(t *testing.T) {
	rng := rand.New(rand.NewPCG(15, 918))
	req := new(collector.ExportLogsServiceRequest)
	keys := []string{"_msg", "severity_number", "_time", "_stream", "_stream_id", "site", "service.name", "event_name", "scope.name", "http.status", "region", "x.y", "node=zone", "alt 名"}
	vals := []string{"", "a", "b", "🚲", "東京", "0", "1", "\"quotes\"", "x\ny"}
	attrs := func() []*common.KeyValue {
		var out []*common.KeyValue
		for range rng.IntN(16) {
			out = append(out, otlpStringAttr(keys[rng.IntN(len(keys))], vals[rng.IntN(len(vals))]))
		}
		return out
	}
	for range 16 {
		rl := &logs.ResourceLogs{Resource: &resource.Resource{Attributes: attrs()}}
		for range 6 {
			sl := &logs.ScopeLogs{Scope: &common.InstrumentationScope{Attributes: attrs()}}
			for range 23 {
				r := &logs.LogRecord{Attributes: attrs(), SeverityNumber: logs.SeverityNumber(rng.IntN(28))}
				if rng.IntN(3) == 1 {
					r.EventName = vals[rng.IntN(len(vals))]
				}
				if rng.IntN(3) == 1 {
					r.Body = otlpText(vals[rng.IntN(len(vals))])
				}
				sl.LogRecords = append(sl.LogRecords, r)
			}
			rl.ScopeLogs = append(rl.ScopeLogs, sl)
		}
		req.ResourceLogs = append(req.ResourceLogs, rl)
	}
	for _, prefix := range []bool{false, true} {
		for _, explicit := range []bool{false, true} {
			tc := otlpTrial{request: req, protocol: "Export", prefix: prefix}
			if explicit {
				tc.headers = map[string]string{"VL-Stream-Fields": "service.name,scope.name,site,region,node=zone,service.name"}
			}
			tc.compare(t, 1024, 1024, 160)
		}
	}
}

func TestOTLPPackedRowLimits(t *testing.T) {
	req := otlpWorkload(t, "Collector", 5)
	records := req.ResourceLogs[0].ScopeLogs[0].LogRecords
	records[0].Attributes = append(records[0].Attributes, otlpStringAttr("_msg", "overwritten"), otlpStringAttr("_stream_id", "forged"))
	records[1].Attributes = append(records[1].Attributes, otlpStringAttr("blob", strings.Repeat("a", 2<<20)))
	records[2].Attributes = append(records[2].Attributes, otlpStringAttr("ø", "empty"), otlpStringAttr("ø", ""))
	records[3].Attributes = append(records[3].Attributes, otlpStringAttr("n", "value"), otlpStringAttr("n", "last"))
	records[3].Body = otlpText("")
	records[4].ObservedTimeUnixNano = 0
	tc := otlpTrial{request: req, protocol: "Export", setup: func(s *Server, c context.Context) context.Context {
		s.DefaultMsg = "missing 📝"
		return c
	}}
	got := tc.compare(t, 4)
	if got.metrics.Invalid != 1 || got.rejected != 1 || got.writes[0][2].Fields["_msg"] != "missing 📝" || got.clocks != 1 {
		t.Fatalf("wrong normalized limit or default: %+v, rejected %d, clocks %d", got.metrics, got.rejected, got.clocks)
	}
	// A direct Go call can contain invalid UTF-8 even though the two wire
	// decoders would reject it. The ordinary path performs replacement.
	records[3].Body = otlpText("invalid:\xff")
	got = tc.compare(t)
	if got.writes[0][2].Fields["_msg"] != "invalid:�" {
		t.Fatal("invalid UTF-8 wasn't normalized")
	}
}

func TestOTLPPackedScopeReset(t *testing.T) {
	req := otlpWorkload(t, "Collector", 4)
	group := req.ResourceLogs[0]
	sl := group.ScopeLogs[0]
	for _, name := range []string{"_time", "_stream", "_stream_id", "_msg", "trace_id", "status", "service.name"} {
		group.Resource.Attributes = append(group.Resource.Attributes, otlpStringAttr(name, "base"))
	}
	sl.LogRecords[0].Body = nil
	sl.LogRecords[1].Body = otlpText("")
	sl.LogRecords[1].Attributes = append(sl.LogRecords[1].Attributes, otlpStringAttr("service.name", ""), otlpStringAttr("status", "shadow"))
	sl.LogRecords[2].EventName = "checkout.failed"
	sl.LogRecords[3].EventName = "checkout.failed"
	for _, headers := range []map[string]string{nil, {"VL-Stream-Fields": "service.name,status"}, {"VL-Time-Field": "status"}} {
		tc := otlpTrial{request: req, protocol: "HTTPProto", headers: headers}
		got := tc.compare(t, 4)
		if got.writes[0][0].Fields["_msg"] != "base" || got.writes[0][1].Fields["_msg"] != missingMessage ||
			got.writes[0][2].Fields["status"] != "base" {
			t.Fatal("resource attribute override leaked between records")
		}
	}
}
