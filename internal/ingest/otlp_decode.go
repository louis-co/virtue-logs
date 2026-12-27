package ingest

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"

	collector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	logs "go.opentelemetry.io/proto/otlp/logs/v1"
	resource "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// The size of the serialized input alone does not bound allocations tightly.
// A repeated empty protobuf message occupies just two bytes on the wire.
const otlpMaxMessages = 1 << 20
const otlpMaxDepth = 64

func otlpDecodeProtobuf(data []byte, req *collector.ExportLogsServiceRequest, order *otlpOrder) error {
	if len(data) >= 2*otlpMaxMessages {
		budget := otlpMaxMessages
		if err := otlpCheckSize(data, req.ProtoReflect().Descriptor(), &budget, otlpMaxDepth); err != nil {
			return err
		}
	}
	if err := (proto.UnmarshalOptions{DiscardUnknown: true, RecursionLimit: otlpMaxDepth}).Unmarshal(data, req); err != nil {
		return err
	}
	// Most exports contain only scalar bodies and no selectors.
	for _, group := range req.ResourceLogs {
		for _, scope := range group.ScopeLogs {
			if slices.ContainsFunc(scope.LogRecords, order.needed) {
				return order.protobuf(data, req)
			}
		}
	}
	return nil
}

func otlpCheckSize(data []byte, desc protoreflect.MessageDescriptor, budget *int, depth int) error {
	if depth <= 0 || *budget <= 0 {
		return fmt.Errorf("OTLP message too complex")
	}
	*budget--
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return protowire.ParseError(n)
		}
		data = data[n:]
		if typ == protowire.BytesType {
			val, size := protowire.ConsumeBytes(data)
			if size < 0 {
				return protowire.ParseError(size)
			}
			fd := desc.Fields().ByNumber(num)
			if fd != nil && fd.Message() != nil {
				if err := otlpCheckSize(val, fd.Message(), budget, depth-1); err != nil {
					return err
				}
			}
			data = data[size:]
		} else {
			size := protowire.ConsumeFieldValue(num, typ, data)
			if size < 0 {
				return protowire.ParseError(size)
			}
			data = data[size:]
		}
	}
	return nil
}

var otlpJSON = protojson.UnmarshalOptions{DiscardUnknown: true, RecursionLimit: otlpMaxDepth}

// Walk the OTLP JSON envelope in batches of one. Keep the record fields as
// raw JSON so 64-bit numbers never round-trip via a float64. Unknown fields
// may be sent by a newer SDK and are ignored per the OTLP specification.
func otlpDecodeJSON(data []byte, req *collector.ExportLogsServiceRequest, order *otlpOrder) error {
	data = bytes.TrimSpace(data)
	if len(data) == 0 || data[0] != '{' {
		return fmt.Errorf("expected an OTLP JSON object")
	}
	var envelope struct{ ResourceLogs json.RawMessage }
	if err := json.Unmarshal(data, &envelope); err != nil {
		return err
	}
	if envelope.ResourceLogs == nil {
		return nil
	}
	budget := otlpMaxMessages
	// Every nested message is a JSON object. A conservative preflight
	// bound protects the generated decoder from arrays of empty messages.
	if len(data) >= 2*budget && bytes.Count(data, []byte{'{'}) > budget {
		return fmt.Errorf("OTLP JSON message too complex")
	}
	return telemetryJSONArray(envelope.ResourceLogs, func(raw json.RawMessage) error {
		var group struct{ Resource, ScopeLogs json.RawMessage }
		if raw[0] != '{' {
			return fmt.Errorf("invalid OTLP resource group")
		}
		if err := json.Unmarshal(raw, &group); err != nil {
			return err
		}
		rl := new(logs.ResourceLogs)
		if group.Resource != nil {
			rl.Resource = new(resource.Resource)
			if err := otlpJSON.Unmarshal(group.Resource, rl.Resource); err != nil {
				return err
			}
		}
		req.ResourceLogs = append(req.ResourceLogs, rl)
		if group.ScopeLogs == nil {
			return nil
		}
		return telemetryJSONArray(group.ScopeLogs, func(raw json.RawMessage) error {
			var scope struct{ Scope, LogRecords json.RawMessage }
			if raw[0] != '{' {
				return fmt.Errorf("invalid OTLP scope group")
			}
			if err := json.Unmarshal(raw, &scope); err != nil {
				return err
			}
			sl := new(logs.ScopeLogs)
			if scope.Scope != nil {
				sl.Scope = new(common.InstrumentationScope)
				if err := otlpJSON.Unmarshal(scope.Scope, sl.Scope); err != nil {
					return err
				}
			}
			rl.ScopeLogs = append(rl.ScopeLogs, sl)
			if scope.LogRecords == nil {
				return nil
			}
			return telemetryJSONArray(scope.LogRecords, func(raw json.RawMessage) error {
				record := new(logs.LogRecord)
				if err := otlpDecodeRecord(raw, record); err != nil {
					return err
				}
				if err := order.jsonRecord(raw, record); err != nil {
					return err
				}
				sl.LogRecords = append(sl.LogRecords, record)
				return nil
			})
		})
	})
}

// OTLP/JSON encodes traceId and spanId in hexadecimal, while Protobuf's
// generic JSON decoder expects base64 for bytes. Translate only these two
// record properties. Arbitrary bytesValue attributes stay base64.
func otlpDecodeRecord(data []byte, record *logs.LogRecord) error {
	if len(data) == 0 || data[0] != '{' {
		return fmt.Errorf("expected a log record")
	}
	// Unescaped records without trace linkage can go straight to the
	// generated decoder. Escapes can hide a key, so they take the full path.
	if bytes.IndexByte(data, '\\') < 0 && !bytes.Contains(data, []byte(`"traceId"`)) && !bytes.Contains(data, []byte(`"spanId"`)) {
		return otlpJSON.Unmarshal(data, record)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	names := [...]struct {
		name string
		size int
	}{{"traceId", 16}, {"spanId", 8}}
	var ids [2][]byte
	for i, field := range names {
		raw, ok := fields[field.name]
		if !ok {
			continue
		}
		var encoded string
		if err := json.Unmarshal(raw, &encoded); err != nil {
			return err
		}
		if encoded == "" {
			continue
		}
		if len(encoded) != 2*field.size {
			return fmt.Errorf("invalid OTLP %s length", field.name)
		}
		id, err := hex.DecodeString(encoded)
		if err != nil {
			return err
		}
		ids[i] = id
	}
	if ids[0] == nil && ids[1] == nil {
		return otlpJSON.Unmarshal(data, record)
	}
	// Hex digits are a subset of base64 and both fixed widths are divisible
	// by four. Let protojson parse the original object and replace only the
	// two independently validated IDs before exposing the record.
	if err := otlpJSON.Unmarshal(data, record); err == nil {
		if ids[0] != nil {
			record.TraceId = ids[0]
		}
		if ids[1] != nil {
			record.SpanId = ids[1]
		}
		return nil
	}
	// The historical map conversion resolves repeated JSON properties
	// before protojson sees them. Preserve it for such noncanonical inputs.
	for i, id := range ids {
		if id != nil {
			encoded, err := json.Marshal(id)
			if err != nil {
				return err
			}
			fields[names[i].name] = encoded
		}
	}
	raw, err := json.Marshal(fields)
	if err != nil {
		return err
	}
	return otlpJSON.Unmarshal(raw, record)
}
