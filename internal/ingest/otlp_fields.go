package ingest

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"

	collector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	logs "go.opentelemetry.io/proto/otlp/logs/v1"
)

type otlpPrefixes struct {
	resource, scope, log, body string
	report                     func(string)
}

func (s *Server) exportOTLP(b *Batch, req *collector.ExportLogsServiceRequest, beforeBody map[*logs.LogRecord]int) (*collector.ExportLogsServiceResponse, error) {
	prefix := otlpPrefixes{scope: "scope.attributes."}
	if s.OpenTelemetryConsistentPrefix {
		prefix = otlpPrefixes{resource: "resource.attribute.", scope: "scope.attribute.", log: "log.attribute.", body: "body."}
	}
	prefix.report = s.ReportOTLPCollision
	// The OTLP event timestamp and observed timestamp take precedence over
	// attributes, even when the latter happen to be named "_time".
	b.Options.TimeFields = nil
	writer := b.otlpWriter(req)
	aliases := newOTLPMessage(&b.Options)
	b.Options.MsgFields = nil
	var rejected int64
	for _, group := range req.GetResourceLogs() {
		if writer != nil {
			writer.startResource()
		}
		labels := make(map[string]string)
		resourceErr := prefix.attributes(&otlpFields{row: labels}, prefix.resource, group.GetResource().GetAttributes())
		keys := slices.Collect(maps.Keys(labels))
		for _, scopeLogs := range group.GetScopeLogs() {
			if err := b.ctx.Err(); err != nil {
				return nil, err
			}
			base := otlpFields{row: maps.Clone(labels)}
			if aliases != nil {
				msg := *aliases
				base.message = &msg
			}
			scopeErr := resourceErr
			if scope := scopeLogs.GetScope(); scope != nil && scopeErr == nil {
				name, version := scope.Name, scope.Version
				if name == "" {
					name = "unknown"
				}
				if version == "" {
					version = "unknown"
				}
				base.set("scope.name", name)
				base.set("scope.version", version)
				scopeErr = prefix.attributes(&base, prefix.scope, scope.Attributes)
			}
			if writer != nil && scopeErr == nil {
				writer.active = writer.rows.Scope(base.row)
			}
			for _, record := range scopeLogs.GetLogRecords() {
				if writer != nil {
					writer.remaining--
				}
				err := scopeErr
				if err == nil {
					err = prefix.add(b, writer, record, beforeBody[record], base, labels, keys)
				}
				if err != nil {
					if b.WriteError() != nil {
						return nil, b.WriteError()
					}
					b.Skip(err)
					rejected++
				}
			}
		}
	}
	resp := new(collector.ExportLogsServiceResponse)
	if rejected > 0 {
		resp.PartialSuccess = &collector.ExportLogsPartialSuccess{
			RejectedLogRecords: rejected,
			ErrorMessage:       "some logs had invalid timestamps, attributes or field sizes",
		}
	}
	return resp, nil
}

func (p otlpPrefixes) add(b *Batch, writer *otlpWriter, r *logs.LogRecord, beforeBody int, base otlpFields, labels map[string]string, keys []string) error {
	ts := r.GetTimeUnixNano()
	if ts == 0 {
		ts = r.GetObservedTimeUnixNano()
	}
	if ts > math.MaxInt64 {
		return fmt.Errorf("timestamp outside nanosecond range")
	}
	f := otlpFields{}
	if writer != nil && writer.active && len(b.pending) == 0 {
		writer.rows.Begin()
		f.packed = &writer.rows
	} else {
		f.row = maps.Clone(base.row)
		if base.message != nil {
			msg := *base.message
			f.message = &msg
		}
	}
	// Feed the mapper in occurrence order, including when the body falls
	// between two attributes. Resource labels remain separate.
	attrs := r.GetAttributes()
	// A gRPC interceptor may have removed attributes after decoding.
	beforeBody = min(beforeBody, len(attrs))
	if beforeBody > 0 {
		if err := p.attributes(&f, p.log, attrs[:beforeBody]); err != nil {
			return err
		}
	}
	body := r.GetBody()
	_, isObject := body.GetValue().(*common.AnyValue_KvlistValue)
	if isObject {
		if err := p.attributes(&f, p.body, body.GetKvlistValue().GetValues()); err != nil {
			return err
		}
	} else if body != nil {
		key := "_msg"
		if f.message != nil {
			key = "body"
		}
		if err := p.scalarBody(&f, key, body, b.LineLimit()); err != nil {
			return err
		}
	}
	if err := p.attributes(&f, p.log, attrs[beforeBody:]); err != nil {
		return err
	}
	event := r.GetEventName()
	if event != "" {
		if f.message != nil {
			// The event label remains visible if a same-named attribute
			// was selected. The label itself is never a message candidate.
			if f.message.key == "event_name" {
				f.message.shadowed = true
			}
			f.row["event_name"] = event
		} else {
			f.set("event_name", event)
		}
	}
	if id := r.GetTraceId(); len(id) > 0 {
		f.set("trace_id", hex.EncodeToString(id))
	}
	if id := r.GetSpanId(); len(id) > 0 {
		f.set("span_id", hex.EncodeToString(id))
	}
	f.set("severity_number", strconv.FormatInt(int64(r.GetSeverityNumber()), 10))
	severity := r.GetSeverityText()
	if severity == "" {
		severity = otlpSeverity(int(r.GetSeverityNumber()))
	}
	f.set("severity_text", severity)
	if f.packed != nil && b.ctx.Err() == nil && b.failed == nil {
		stream := writer.labels(labels, keys, event)
		if size, handled, err := writer.rows.Append(int64(ts), stream, writer.remaining+1); handled {
			if err != nil {
				return err
			}
			return b.accountRow(size, writer.rows.Len())
		}
	}
	fields := f.materialize()
	delete(fields, "_time")
	delete(fields, "_stream")
	if event != "" {
		labels = maps.Clone(labels)
		labels["event_name"] = event
		keys = append(keys, "event_name")
	}
	return b.Add(Record{
		Fields: fields, StreamFields: keys, StreamLabels: labels, Timestamp: int64(ts),
		message: f.message.resolve(labels),
	})
}

func (p otlpPrefixes) scalarBody(f *otlpFields, key string, body *common.AnyValue, limit int) error {
	if err := p.put(f, key, body, 0); err != nil {
		return err
	}
	if len(f.get(key)) > limit {
		return fmt.Errorf("oversized OTLP body")
	}
	return nil
}

func otlpSeverity(n int) string {
	if n < 1 || n > 24 {
		return "Unspecified"
	}
	name := [...]string{"Trace", "Debug", "Info", "Warn", "Error", "Fatal"}[(n-1)/4]
	if suffix := (n - 1) % 4; suffix != 0 {
		return name + strconv.Itoa(suffix+1)
	}
	return name
}

func (p otlpPrefixes) attributes(dst *otlpFields, prefix string, attrs []*common.KeyValue) error {
	for _, a := range attrs {
		if a.GetKey() == "" {
			continue
		}
		if err := p.put(dst, prefix+a.Key, a.GetValue(), 0); err != nil {
			return err
		}
	}
	return nil
}

// A key-value list in a field creates dotted names, whereas the same list
// inside an array stays a JSON object. Keep integers out of float64 conversions.
func (p otlpPrefixes) put(dst *otlpFields, key string, v *common.AnyValue, depth int) error {
	if len(key) > 128 || depth > otlpMaxDepth {
		return fmt.Errorf("OTLP field name is too long or nested too deeply")
	}
	if obj, ok := v.GetValue().(*common.AnyValue_KvlistValue); ok {
		for _, attr := range obj.KvlistValue.GetValues() {
			if err := p.put(dst, key+"."+attr.GetKey(), attr.GetValue(), depth+1); err != nil {
				return err
			}
		}
		return nil
	}
	// Scalar fields are stored as text. Keep types only inside arrays,
	// where JSON strings, numbers and booleans must remain distinct.
	var text string
	switch x := v.GetValue().(type) {
	case nil:
		return nil
	case *common.AnyValue_StringValue:
		text = x.StringValue
	case *common.AnyValue_IntValue:
		text = strconv.FormatInt(x.IntValue, 10)
	case *common.AnyValue_BoolValue:
		text = strconv.FormatBool(x.BoolValue)
	case *common.AnyValue_DoubleValue:
		text = strconv.FormatFloat(x.DoubleValue, 'g', -1, 64)
	case *common.AnyValue_BytesValue:
		text = base64.StdEncoding.EncodeToString(x.BytesValue)
	default:
		value, err := otlpAny(v, depth)
		if err != nil {
			return err
		}
		raw, err := json.Marshal(value)
		if err != nil {
			return err
		}
		text = string(raw)
	}
	if p.report != nil {
		if _, exists := dst.row[key]; exists {
			p.report(key)
		}
	}
	dst.set(key, text)
	return nil
}

func otlpAny(v *common.AnyValue, depth int) (any, error) {
	if depth > otlpMaxDepth {
		return nil, fmt.Errorf("nested OTLP value exceeds depth limit")
	}
	switch x := v.GetValue().(type) {
	case nil:
		return nil, nil
	case *common.AnyValue_StringValue:
		return x.StringValue, nil
	case *common.AnyValue_BoolValue:
		return x.BoolValue, nil
	case *common.AnyValue_IntValue:
		return x.IntValue, nil
	case *common.AnyValue_DoubleValue:
		if math.IsNaN(x.DoubleValue) || math.IsInf(x.DoubleValue, 0) {
			return strconv.FormatFloat(x.DoubleValue, 'g', -1, 64), nil
		}
		return x.DoubleValue, nil
	case *common.AnyValue_BytesValue:
		return base64.StdEncoding.EncodeToString(x.BytesValue), nil
	case *common.AnyValue_ArrayValue:
		a := make([]any, 0, len(x.ArrayValue.GetValues()))
		for _, item := range x.ArrayValue.GetValues() {
			val, err := otlpAny(item, depth+1)
			if err != nil {
				return nil, err
			}
			a = append(a, val)
		}
		return a, nil
	case *common.AnyValue_KvlistValue:
		m := make(map[string]any, len(x.KvlistValue.GetValues()))
		for _, pair := range x.KvlistValue.GetValues() {
			val, err := otlpAny(pair.GetValue(), depth+1)
			if err != nil {
				return nil, err
			}
			m[pair.GetKey()] = val
		}
		return m, nil
	default:
		return nil, fmt.Errorf("unsupported OTLP log value")
	}
}
