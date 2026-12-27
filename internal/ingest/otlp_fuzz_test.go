package ingest

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"testing"

	common "go.opentelemetry.io/proto/otlp/common/v1"
	logs "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/protobuf/proto"
)

// Retain the map-based ID conversion as an independent baseline. A record
// with a nonempty hexadecimal ID historically round-trips its entire JSON
// object, including the effect of duplicate keys on the final value.
func originalOTLPRecord(raw []byte, r *logs.LogRecord) error {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return err
	}
	changed := false
	for key, n := range map[string]int{"traceId": 32, "spanId": 16} {
		field, ok := m[key]
		if !ok {
			continue
		}
		var text string
		if err := json.Unmarshal(field, &text); err != nil {
			return err
		}
		if text == "" {
			continue
		}
		if len(text) != n {
			return fmt.Errorf("invalid ID size")
		}
		b, err := hex.DecodeString(text)
		if err != nil {
			return err
		}
		m[key], err = json.Marshal(b)
		if err != nil {
			return err
		}
		changed = true
	}
	if changed {
		var err error
		raw, err = json.Marshal(m)
		if err != nil {
			return err
		}
	}
	return otlpJSON.Unmarshal(raw, r)
}

func FuzzOTLPRecordIDs(f *testing.F) {
	for _, data := range []string{
		`{}`, `{"traceId":null}`, `{"spanId":""}`,
		`{"body":{"stringValue":"traceId"}}`,
		`{"tr\u0061ceId":"000102030405060708090a0b0c0d0e0f","body":{"bytesValue":"AP8="}}`,
		`{"traceId":"000102030405060708090A0B0C0D0E0F","spanId":"0102030405060708","body":{"intValue":"9007199254740993"}}`,
		`{"traceId":"bad","traceId":"000102030405060708090A0B0C0D0E0F","severityNumber":2,"severityNumber":3}`,
		`{"spanId":"ffdd9911dd669966","body":{"stringValue":"before"},"body":{"stringValue":"after"}}`,
		`{"trace_id":"AQID","spanId":"ffdd9911dd669966"}`,
		`{"spanId":"not hexadecimal!"}`,
	} {
		f.Add([]byte(data))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		data = bytes.TrimSpace(data)
		if len(data) == 0 || len(data) > 4096 || data[0] != '{' || !json.Valid(data) {
			t.Skip()
		}
		var got, want logs.LogRecord
		gotErr, wantErr := otlpDecodeRecord(data, &got), originalOTLPRecord(data, &want)
		if (gotErr == nil) != (wantErr == nil) || gotErr == nil && !proto.Equal(&got, &want) {
			t.Fatalf("record %q got %v (%v), expected %v (%v)", data, &got, gotErr, &want, wantErr)
		}
	})
}

func FuzzOTLPPacked(f *testing.F) {
	for _, kind := range []string{"Collector", "SDK", "Structured"} {
		for i, r := range otlpWorkload(f, kind, 3).ResourceLogs[0].ScopeLogs[0].LogRecords {
			data, err := proto.Marshal(r)
			if err != nil {
				f.Fatal(err)
			}
			f.Add(data, byte(i))
		}
	}
	f.Add([]byte{}, uint8(3))
	f.Fuzz(func(t *testing.T, data []byte, mode uint8) {
		if len(data) > 4096 {
			t.Skip()
		}
		var r logs.LogRecord
		if err := (proto.UnmarshalOptions{DiscardUnknown: true, RecursionLimit: otlpMaxDepth}).Unmarshal(data, &r); err != nil {
			t.Skip()
		}
		req := otlpWorkload(t, "Collector", 3)
		group := req.ResourceLogs[0]
		group.ScopeLogs[0].LogRecords[1] = &r
		if mode&4 != 0 {
			group.Resource.Attributes = append(group.Resource.Attributes, r.Attributes...)
		}
		if mode&8 != 0 {
			group.ScopeLogs[0].Scope.Attributes = r.Attributes
		}
		tc := otlpTrial{request: req, protocol: "Export", prefix: mode&1 != 0}
		if mode&2 != 0 {
			tc.headers = map[string]string{"VL-Stream-Fields": "service.name,event_name,level,scope.name"}
		}
		tc.equivalent(t)
	})
}

func TestOTLPScalarText(t *testing.T) {
	values := []*common.AnyValue{nil, {}, otlpText(""), otlpText("🌎"), otlpIntAttr("", math.MaxInt64).Value,
		{Value: &common.AnyValue_BoolValue{BoolValue: false}},
		{Value: &common.AnyValue_BytesValue{BytesValue: []byte{0xff, 0, 12}}},
	}
	for _, n := range []float64{0, -0.125, 1e61, math.Inf(1), math.Inf(-1), math.NaN()} {
		values = append(values, &common.AnyValue{Value: &common.AnyValue_DoubleValue{DoubleValue: n}})
	}
	values = append(values, &common.AnyValue{Value: &common.AnyValue_ArrayValue{ArrayValue: &common.ArrayValue{Values: values}}})
	for _, v := range values {
		row := otlpFields{row: map[string]string{"field": "prior"}}
		if err := (otlpPrefixes{}).put(&row, "field", v, 0); err != nil {
			t.Fatal(err)
		}
		value, err := otlpAny(v, 0)
		if err != nil {
			t.Fatal(err)
		}
		var want string
		switch x := value.(type) {
		case nil:
			want = "prior"
		case float64:
			want = strconv.FormatFloat(x, 'g', -1, 64)
		case []any:
			data, err := json.Marshal(x)
			if err != nil {
				t.Fatal(err)
			}
			want = string(data)
		default:
			want = fmt.Sprint(x)
		}
		if got := row.get("field"); got != want {
			t.Fatalf("%v: got %q want %q", v, got, want)
		}
	}
}
