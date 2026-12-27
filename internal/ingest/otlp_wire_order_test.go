package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/testoracle"
	collector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// Marshal would move the body (field 5) ahead of every attribute (field 6).
// Include both orders and a body interleaved with repeated attributes.
func otlpOrderWire(key string, scalar bool) []byte {
	field := func(n protowire.Number, p []byte) []byte {
		return protowire.AppendBytes(protowire.AppendTag(nil, n, protowire.BytesType), p)
	}
	pair := func(value string) []byte { return append(field(1, []byte(key)), field(2, field(1, []byte(value)))...) }
	body := field(5, field(6, field(1, pair("B"))))
	if scalar {
		body = field(5, field(1, []byte("B")))
	}
	first, last := field(6, pair("A")), field(6, pair("C"))
	var resource, scope []byte
	for i, fields := range [][][]byte{{body, first}, {first, body}, {body, first, last}, {first, body, last}, {first, last, body}} {
		record := protowire.AppendFixed64(protowire.AppendTag(nil, 1, protowire.Fixed64Type), uint64(telemetryTime)+uint64(i))
		for _, f := range fields {
			record = append(record, f...)
		}
		scope = append(scope, field(2, record)...)
		if i == 1 {
			resource = append(resource, field(2, scope)...)
			scope = nil
		}
	}
	return field(1, append(resource, field(2, scope)...))
}

type otlpOrderCase struct {
	key       string
	selectKey bool
}

var otlpOrderCases = []otlpOrderCase{{"job", true}, {"job", false}, {"body", true}, {"_msg", false}}

func (tc otlpOrderCase) wire() []byte {
	return otlpOrderWire(tc.key, tc.key == "body" || tc.key == "_msg")
}

func (tc otlpOrderCase) path() string {
	if tc.selectKey {
		return otlpPath + "?_msg_field=" + tc.key
	}
	return otlpPath
}

func (tc otlpOrderCase) local(t *testing.T, packed bool) []logdata.Row {
	t.Helper()
	s := &Server{}
	var batch *logdata.PackedRows
	if packed {
		s.WritePacked = func(_ context.Context, _ logdata.Tenant, p *logdata.PackedRows) error {
			batch = p
			return nil
		}
	}
	wire := tc.wire()
	w, got := telemetryRequest(t, s, tc.path(), wire, telemetryProtoType, nil, 200)
	if w.Body.Len() != 0 || w.Header().Get("X-Open-VLogs-Ingested") != "5" || (batch != nil) != (packed && !tc.selectKey) {
		t.Fatalf("%s: unexpected response %s, headers %v, packed %t", tc.path(), w.Body.String(), w.Header(), batch != nil)
	}
	rows := got.rows
	if batch != nil {
		rows = append(rows, verifyPackedBatch(t, logdata.Tenant{}, batch)...)
	}
	if len(rows) != 5 {
		t.Fatalf("got %d rows", len(rows))
	}
	for i, r := range rows {
		last := []string{"A", "B", "C", "C", "B"}[i]
		want := map[string]string{"_time": logdata.FormatTime(telemetryTime + int64(i)), "_msg": missingMessage}
		want[tc.key] = last
		if tc.selectKey {
			want["_msg"] = []string{"B", "A", "B", "A", "A"}[i]
		}
		telemetryFields(t, r, want)
	}
	return rows
}

func TestOTLPWireOrder(t *testing.T) {
	for _, tc := range otlpOrderCases {
		want := tc.local(t, false)
		for i, row := range tc.local(t, true) {
			if !maps.Equal(row.Fields, want[i].Fields) {
				t.Errorf("%s row %d: got %v, want %v", tc.path(), i, row.Fields, want[i].Fields)
			}
		}
	}
}

func TestOTLPWireOrderReference(t *testing.T) {
	base, client := testoracle.Start(t)
	for i, tc := range otlpOrderCases {
		call := func(path string, data []byte) []byte {
			t.Helper()
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+path, bytes.NewReader(data))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", telemetryProtoType)
			req.Header.Set("AccountID", strconv.Itoa(i+1))
			res, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			reply, err := io.ReadAll(io.LimitReader(res.Body, 1<<16))
			if err != nil || res.StatusCode != 200 {
				t.Fatalf("HTTP %d: %v %s", res.StatusCode, err, reply)
			}
			return reply
		}
		if reply := call(tc.path(), tc.wire()); len(reply) != 0 {
			t.Fatalf("unexpected OTLP response %q", reply)
		}
		call("/internal/force_flush", nil)
		data := call("/select/logsql/query?query=%2A", nil)
		// Like TestOTLPCollisionReference, compare the last-key-wins
		// projection and ignore database-specific opaque stream IDs.
		dec := json.NewDecoder(bytes.NewReader(data))
		want := map[string]map[string]string{}
		for dec.More() {
			var fields map[string]string
			if err := dec.Decode(&fields); err != nil {
				t.Fatal(err)
			}
			delete(fields, "_stream_id")
			ts := fields["_time"]
			if want[ts] != nil {
				t.Fatalf("repeated timestamp %s", ts)
			}
			want[ts] = fields
		}
		for _, packed := range []bool{false, true} {
			rows := tc.local(t, packed)
			if len(rows) != len(want) {
				t.Fatalf("reference returned %d rows", len(want))
			}
			for _, row := range rows {
				got := maps.Clone(row.Fields)
				delete(got, "_stream_id")
				if ref := want[got["_time"]]; !maps.Equal(got, ref) {
					t.Errorf("%s packed=%t: local %v, reference %v", tc.path(), packed, got, ref)
				}
			}
		}
	}
}

func TestOTLPWireOrderScalarJSON(t *testing.T) {
	const body = `"body":{"stringValue":"B"}`
	const attrs = `"attributes":[{"key":"_msg","value":{"stringValue":"A"}}]`
	data := []byte(`{"resourceLogs":[{"scopeLogs":[{"logRecords":[{` + body + `,` + attrs + `},{` + attrs + `,` + body + `}]}]}]}`)
	_, got := telemetryRequest(t, &Server{}, otlpPath, data, "application/json", nil, 200)
	if len(got.rows) != 2 {
		t.Fatal(got.rows)
	}
	telemetryFields(t, got.rows[0], map[string]string{"_msg": "A"})
	telemetryFields(t, got.rows[1], map[string]string{"_msg": "B"})
}

func TestOTLPWireOrderJSON(t *testing.T) {
	const body = `"body":{"kvlistValue":{"values":[{"key":"job","value":{"stringValue":"B"}}]}}`
	const attrs = `[{"key":"job","value":{"stringValue":"A"}},{"key":"job","value":{"stringValue":"C"}}]`
	data := []byte(`{"resourceLogs":[{"scopeLogs":[{"logRecords":[
		{"future":{"attributes":[]},` + body + `,"attributes":` + attrs + `},
		{"note":"body","spanId":"0102030405060708","attr\u0069butes":` + attrs + `,` + body + `}
	]}]}]}`)
	for _, tc := range []otlpOrderCase{{"job", true}, {"job", false}} {
		_, got := telemetryRequest(t, &Server{}, tc.path(), data, "application/json", nil, 200)
		if len(got.rows) != 2 {
			t.Fatal(got.rows)
		}
		for i, r := range got.rows {
			msg := missingMessage
			if tc.selectKey {
				msg = []string{"B", "A"}[i]
			}
			telemetryFields(t, r, map[string]string{"_msg": msg, "job": []string{"C", "B"}[i]})
		}
		telemetryFields(t, got.rows[1], map[string]string{"span_id": "0102030405060708"})
	}
}

// Bypass the generated client's canonical field order, leaving the real
// gRPC server codec and unary handler in place.
type otlpRawCodec []byte

func (c otlpRawCodec) Name() string                { return "proto" }
func (c otlpRawCodec) Marshal(any) ([]byte, error) { return c, nil }
func (c otlpRawCodec) Unmarshal(data []byte, v any) error {
	return proto.Unmarshal(data, v.(proto.Message))
}

func TestOTLPWireOrderGRPC(t *testing.T) {
	for _, tc := range otlpOrderCases {
		want := tc.local(t, false)
		wire := tc.wire()
		for _, gzip := range []bool{false, true} {
			got := new(telemetryCapture)
			client := otlpMemoryClient(t, &Server{Write: got.write})
			ctx := t.Context()
			if tc.selectKey {
				ctx = metadata.AppendToOutgoingContext(ctx, "vl-msg-field", tc.key)
			}
			opts := []grpc.CallOption{grpc.ForceCodec(otlpRawCodec(wire))}
			if gzip {
				opts = append(opts, grpc.UseCompressor("gzip"))
			}
			resp, err := client.Export(ctx, &collector.ExportLogsServiceRequest{}, opts...)
			if err != nil || resp.GetPartialSuccess() != nil || len(got.rows) != len(want) {
				t.Fatalf("gRPC %v %v rows %v", resp, err, got.rows)
			}
			for i, row := range got.rows {
				if !maps.Equal(row.Fields, want[i].Fields) {
					t.Errorf("%+v gzip=%t row %d: got %v, want %v", tc, gzip, i, row.Fields, want[i].Fields)
				}
			}
		}
	}
}

func TestOTLPWireOrderGRPCInterceptor(t *testing.T) {
	got := new(telemetryCapture)
	intercept := func(ctx context.Context, in any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		req, ok := in.(*collector.ExportLogsServiceRequest)
		if !ok || info.FullMethod != collector.LogsService_Export_FullMethodName || len(req.ResourceLogs) != 1 {
			return nil, status.Error(codes.Internal, "unexpected interceptor input")
		}
		md := metadata.Pairs("accountid", "8", "vl-msg-field", "job")
		return next(metadata.NewIncomingContext(ctx, md), req)
	}
	client := otlpMemoryClient(t, &Server{Write: got.write}, grpc.UnaryInterceptor(intercept))
	_, err := client.Export(t.Context(), &collector.ExportLogsServiceRequest{}, grpc.ForceCodec(otlpRawCodec(otlpOrderWire("job", false))))
	if err != nil || len(got.rows) != 5 || got.tenant.Account != 8 {
		t.Fatalf("intercepted export: %v, batch %+v", err, got)
	}
	telemetryFields(t, got.rows[1], map[string]string{"_msg": "A", "job": "B"})
}

func TestOTLPWireOrderGRPCFailures(t *testing.T) {
	wire := otlpOrderWire("job", false)
	// Nested corruption is invisible to the outer envelope. Unknown fields
	// still count toward the limit even if the typed decoder discards them.
	bad := protowire.AppendBytes(protowire.AppendTag(nil, 1, protowire.BytesType), []byte{0x0a})
	large := protowire.AppendBytes(protowire.AppendTag(nil, 99, protowire.BytesType), make([]byte, 4096))
	got := new(telemetryCapture)
	s := &Server{Write: got.write, MaxRequestBytes: 1024, OpenTelemetryMaxRequestSize: 8192}
	for _, limit := range []int{int(s.OTLPRequestLimit()), 8192} {
		client := otlpMemoryClient(t, s, grpc.MaxRecvMsgSize(limit))
		for _, tc := range []struct {
			tail []byte
			code codes.Code
		}{{[]byte{0x0a}, codes.Internal}, {bad, codes.Internal}, {large, codes.ResourceExhausted}} {
			_, err := client.Export(t.Context(), &collector.ExportLogsServiceRequest{}, grpc.ForceCodec(otlpRawCodec(append(wire, tc.tail...))), grpc.UseCompressor("gzip"))
			if status.Code(err) != tc.code || len(got.rows) != 0 {
				t.Fatalf("limit %d: got %v rows %v, want %v", limit, err, got.rows, tc.code)
			}
		}
	}
}

func TestOTLPWireOrderPolicy(t *testing.T) {
	wire := telemetryGzip(t, otlpOrderWire("job", false))
	for _, tc := range []struct{ query, forced, want string }{
		{"", "", "A"}, {"&ignore_fields=job", "", missingMessage}, {"&ignore_fields=_msg", "pinned", "pinned"},
	} {
		policy := map[string]string{"job": "trusted"}
		if tc.forced != "" {
			policy["_msg"] = tc.forced
		}
		ctx := WithWritePolicy(t.Context(), logdata.Tenant{Account: 8}, policy)
		got := new(telemetryCapture)
		s := &Server{Write: got.write}
		mux := http.NewServeMux()
		s.RegisterTelemetry(mux)
		r := httptest.NewRequestWithContext(ctx, "POST", otlpPath+"?_msg_field=job&_stream_fields=job&extra_fields=job=override"+tc.query, bytes.NewReader(wire))
		r.Header.Set("Content-Type", telemetryProtoType)
		r.Header.Set("Content-Encoding", "gzip")
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		if w.Code != 200 || len(got.rows) != 5 || got.tenant.Account != 8 {
			t.Fatalf("HTTP %d: %s, rows %v", w.Code, w.Body.String(), got.rows)
		}
		telemetryFields(t, got.rows[1], map[string]string{"_msg": tc.want, "job": "trusted", "_stream": `{job="trusted"}`})
	}
}

func TestOTLPWireOrderEnvelope(t *testing.T) {
	// A future field contains a decoy export. Then an unknown wire type for
	// resource_logs, an empty resource, and the actual records follow.
	wire := otlpOrderWire("job", false)
	data := protowire.AppendBytes(protowire.AppendTag(nil, 99, protowire.BytesType), wire)
	data = protowire.AppendVarint(protowire.AppendTag(data, 1, protowire.VarintType), 42)
	data = protowire.AppendBytes(protowire.AppendTag(data, 1, protowire.BytesType), nil)
	data = append(data, wire...)
	headers := map[string]string{"VL-Msg-Field": "missing,job"}
	_, got := telemetryRequest(t, &Server{}, otlpPath, data, telemetryProtoType, headers, 200)
	if len(got.rows) != 5 {
		t.Fatal(got.rows)
	}
	telemetryFields(t, got.rows[1], map[string]string{"_msg": "A", "job": "B"})
	// An invalid tail must fail before any records are submitted.
	_, got = telemetryRequest(t, &Server{}, otlpPath, append(data, 0x0a), telemetryProtoType, headers, 400)
	if len(got.rows) != 0 {
		t.Fatal(got.rows)
	}
}
