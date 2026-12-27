package ingest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"mime"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/golang/snappy"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

// RegisterTelemetry exposes the VictoriaLogs paths and native push routes.
// No metrics, traces, or Loki read API is registered here.
func (s *Server) RegisterTelemetry(mux *http.ServeMux) {
	loki := s.HTTP("loki", s.ingestLoki)
	for _, path := range []string{"/insert/loki/api/v1/push", "/loki/api/v1/push", "/api/prom/push", "/insert/loki/api/prom/push"} {
		mux.HandleFunc("POST "+path, loki)
	}
	otel := s.HTTP("opentelemetry", s.ingestOTLP)
	for _, path := range []string{"/insert/opentelemetry/v1/logs", "/v1/logs", "/otlp/v1/logs", "/insert/otlp/v1/logs"} {
		mux.HandleFunc("POST "+path, otel)
	}
}

func telemetryLimit(b *Batch, maxBytes int64) int64 {
	if maxBytes > 0 {
		return min(b.RequestLimit(), maxBytes)
	}
	return b.RequestLimit()
}

func telemetryBody(r io.Reader, limit int64) ([]byte, error) {
	body, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, fmt.Errorf("cannot read request: %w", err)
	}
	if int64(len(body)) > limit {
		return nil, fmt.Errorf("request exceeds %d bytes", limit)
	}
	return body, nil
}

func telemetryJSON(r *http.Request) (bool, error) {
	ct := r.Header.Get("Content-Type")
	if ct == "" {
		return false, nil
	}
	media, _, err := mime.ParseMediaType(ct)
	if err != nil {
		return false, fmt.Errorf("invalid Content-Type")
	}
	switch media {
	case "application/json":
		return true, nil
	case "application/x-protobuf", "application/protobuf", "application/octet-stream":
		return false, nil
	default:
		return false, fmt.Errorf("expected application/json or application/x-protobuf")
	}
}

type lokiPush struct {
	batch          *Batch
	disableParsing bool
	msgFields      []string
	prefix         string
}

func (s *Server) ingestLoki(b *Batch, w http.ResponseWriter, r *http.Request) error {
	// A proxy may pin a tenant (including 0:0) via the standard headers.
	// Only fall back to Promtail's tenant_id if neither header was sent.
	if len(r.Header.Values("AccountID")) == 0 && len(r.Header.Values("ProjectID")) == 0 {
		if len(r.Header.Values("X-Scope-OrgID")) > 1 {
			return fmt.Errorf("duplicate X-Scope-OrgID")
		}
		account, project, _ := strings.Cut(r.Header.Get("X-Scope-OrgID"), ":")
		t, err := logdata.ParseTenant(account, project)
		if err != nil {
			return fmt.Errorf("invalid X-Scope-OrgID: %w", err)
		}
		b.Tenant = t
	}
	// Entry timestamps are authoritative, even if a JSON message contains a
	// field which looks like an ingestion time.
	b.Options.TimeFields = nil
	q := r.URL.Query()
	parameter := func(key, header, fallback string) string {
		if q.Has(key) {
			return q.Get(key)
		}
		if len(r.Header.Values(header)) > 0 {
			return r.Header.Get(header)
		}
		return fallback
	}
	// Resolve message selectors per entry, before labels and extra fields
	// are merged. A push may mix structured and opaque lines.
	p := lokiPush{batch: b, disableParsing: s.LokiDisableMessageParsing, msgFields: b.Options.MsgFields}
	b.Options.MsgFields = nil
	p.prefix = parameter("message_fields_prefix", "VL-Loki-Message-Fields-Prefix", s.LokiMessageFieldsPrefix)
	if len(p.prefix) > 128 {
		return fmt.Errorf("message_fields_prefix too long")
	}
	if v := parameter("disable_message_parsing", "VL-Loki-Disable-Message-Parsing", ""); v != "" {
		disable, err := strconv.ParseBool(v)
		if err != nil {
			return fmt.Errorf("invalid disable_message_parsing")
		}
		p.disableParsing = disable
	}
	asJSON, err := telemetryJSON(r)
	if err != nil {
		return err
	}
	limit := telemetryLimit(b, s.LokiMaxRequestSize)
	data, err := telemetryBody(r.Body, limit)
	if err != nil {
		return err
	}
	// Loki uses block Snappy, unlike the framed reader on other ingestion paths.
	// Inspect its declared size before allocating the uncompressed buffer.
	encoding := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Encoding")))
	if encoding == "snappy" || encoding == "x-snappy" || (!asJSON && encoding == "") {
		n, err := snappy.DecodedLen(data)
		if err != nil || int64(n) > limit {
			return fmt.Errorf("invalid or oversized Loki Snappy block, limit %d bytes", limit)
		}
		data, err = snappy.Decode(nil, data)
		if err != nil {
			return fmt.Errorf("corrupt Loki Snappy block")
		}
	}
	if asJSON {
		err = p.parseJSON(data, strings.HasSuffix(r.URL.Path, "/api/prom/push"))
	} else {
		err = p.parseProtobuf(data)
	}
	if err != nil {
		return fmt.Errorf("cannot read Loki push: %w", err)
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// Keep client label identity apart from structured metadata and parsed JSON.
// A field extracted from the message can shadow a label in the log record.
type lokiStream struct {
	push   *lokiPush
	labels map[string]string
	keys   []string
}

func (p *lokiPush) stream(labels map[string]string) lokiStream {
	return lokiStream{p, labels, slices.Collect(maps.Keys(labels))}
}

func (s lokiStream) add(ts int64, line string, metadata map[string]string, beforeMsg []string) error {
	b := s.push.batch
	if len(line) > b.LineLimit() {
		return fmt.Errorf("Loki log line exceeds %d bytes", b.LineLimit())
	}
	f := maps.Clone(s.labels)
	if f == nil {
		f = make(map[string]string)
	}
	var values map[string]string
	if !s.push.disableParsing && strings.HasPrefix(strings.TrimSpace(line), "{") {
		values, _ = b.Fields([]byte(line))
	}
	var msg string
	if values != nil {
		msg = s.push.takeMessage(metadata, beforeMsg, values, line)
	}
	maps.Copy(f, metadata)
	for k, v := range values {
		f[s.push.prefix+k] = v
	}
	switch {
	case s.labels["_msg"] != "":
		f["_msg"] = s.labels["_msg"]
	case msg != "":
		f["_msg"] = msg
	case values == nil && f["_msg"] == "":
		f["_msg"] = line
	}
	delete(f, "_time")
	delete(f, "_stream")
	return b.Add(Record{Fields: f, Timestamp: ts, StreamFields: s.keys, StreamLabels: s.labels})
}

// Only parsed entries select a message from metadata or the JSON body.
// Consume just the selected occurrence so a shadowed label or a second
// occurrence in the body remains visible under its original name.
func (p *lokiPush) takeMessage(metadata map[string]string, beforeMsg []string, values map[string]string, line string) string {
	o := p.batch.Options
	for _, key := range p.msgFields {
		// Leave invalid names for the normalizer to reject. Promotion
		// must not bypass source validation, redaction or decolorization.
		if len(key) > 128 || !utf8.ValidString(key) || logdata.Matches(o.IgnoreFields, key) {
			continue
		}
		fields, name := metadata, key
		fromBody := metadata[key] == ""
		if fromBody {
			var ok bool
			name, ok = strings.CutPrefix(key, p.prefix)
			if !ok {
				continue
			}
			fields = values
		}
		if msg := fields[name]; msg != "" {
			delete(fields, name)
			if logdata.Matches(o.DecolorizeFields, key) {
				msg = ansiPattern.ReplaceAllString(msg, "")
				if msg == "" {
					continue
				}
			}
			// Selection renames just this occurrence to _msg. The first
			// nonempty _msg in sender order wins, even when another
			// occurrence was consumed by the selector.
			if explicit := metadata["_msg"]; explicit != "" && (fromBody || !slices.Contains(beforeMsg, key)) {
				return explicit
			}
			if fromBody && p.prefix == "" && values["_msg"] != "" {
				for _, k := range lokiBeforeMessage([]byte(line)) {
					if k == name || strings.HasPrefix(name, k+".") {
						return msg
					}
				}
				return values["_msg"]
			}
			return msg
		}
	}
	return metadata["_msg"]
}

// Only ambiguous JSON objects need a second look at wire order. The object
// has already been validated. A nested alias follows its top-level key.
func lokiBeforeMessage(raw []byte) []string {
	d := json.NewDecoder(bytes.NewReader(raw))
	_, _ = d.Token()
	var keys []string
	var value json.RawMessage
	for d.More() {
		key, err := d.Token()
		if err != nil || key == "_msg" || d.Decode(&value) != nil {
			break
		}
		keys = append(keys, key.(string))
	}
	return keys
}

// Iterate one element at a time. In particular, a large array of short or
// malformed entries must not turn into millions of allocated row structs.
func telemetryJSONArray(data []byte, visit func(json.RawMessage) error) error {
	if len(data) == 0 || data[0] != '[' {
		return fmt.Errorf("expected an array")
	}
	d := json.NewDecoder(bytes.NewReader(data))
	if _, err := d.Token(); err != nil {
		return err
	}
	var item json.RawMessage
	for d.More() {
		if err := d.Decode(&item); err != nil {
			return err
		}
		if err := visit(item); err != nil {
			return err
		}
	}
	_, err := d.Token()
	return err
}

func (p *lokiPush) parseJSON(data []byte, legacy bool) error {
	var push struct {
		Streams json.RawMessage `json:"streams"`
	}
	if err := json.Unmarshal(data, &push); err != nil {
		return fmt.Errorf("invalid JSON envelope: %w", err)
	}
	if push.Streams == nil {
		return fmt.Errorf("missing streams")
	}
	return telemetryJSONArray(push.Streams, func(raw json.RawMessage) error {
		var stream struct {
			Stream, Values json.RawMessage
			Labels         string
			Entries        json.RawMessage
		}
		if err := json.Unmarshal(raw, &stream); err != nil {
			return err
		}
		if legacy && stream.Entries != nil {
			labels, err := logdata.ParseStream(stream.Labels)
			if err != nil {
				return err
			}
			return telemetryJSONArray(stream.Entries, p.stream(labels).legacyEntry)
		}
		labels := map[string]string{}
		if stream.Stream != nil {
			var err error
			if labels, err = lokiJSONFields(stream.Stream, p.batch.LineLimit()); err != nil {
				return fmt.Errorf("invalid stream labels: %w", err)
			}
		}
		if stream.Values == nil {
			return fmt.Errorf("missing stream values")
		}
		return telemetryJSONArray(stream.Values, p.stream(labels).jsonEntry)
	})
}

func lokiJSONFields(raw []byte, limit int) (map[string]string, error) {
	if len(raw) > limit || len(raw) == 0 || raw[0] != '{' {
		return nil, fmt.Errorf("expected an object of at most %d bytes", limit)
	}
	var labels map[string]json.RawMessage
	if err := json.Unmarshal(raw, &labels); err != nil {
		return nil, err
	}
	result := make(map[string]string, len(labels))
	for k, v := range labels {
		var s string
		if v[0] == '"' {
			if err := json.Unmarshal(v, &s); err != nil {
				return nil, err
			}
		} else {
			// Non-string labels are rare. Retain their JSON representation
			// as one value, including nested objects and precise numbers.
			var buf bytes.Buffer
			if err := json.Compact(&buf, v); err != nil {
				return nil, err
			}
			s = buf.String()
		}
		result[k] = s
	}
	return result, nil
}

func (s lokiStream) jsonEntry(raw json.RawMessage) error {
	// A fixed array rejects four or more tuple members in constant space.
	var tuple [4]json.RawMessage
	if err := json.Unmarshal(raw, &tuple); err != nil || tuple[1] == nil || tuple[3] != nil {
		return fmt.Errorf("expected [timestamp, line, optional metadata]")
	}
	var timestamp, line string
	if tuple[0][0] != '"' || json.Unmarshal(tuple[0], &timestamp) != nil || strings.TrimSpace(timestamp) != timestamp || timestamp == "-" || strings.Contains(strings.TrimPrefix(timestamp, "-"), "-") {
		return fmt.Errorf("Loki timestamp must be a Unix timestamp string")
	}
	ts, err := logdata.ParseTime(timestamp, s.push.batch.Clock())
	if err != nil {
		return err
	}
	if tuple[1][0] != '"' || json.Unmarshal(tuple[1], &line) != nil {
		return fmt.Errorf("Loki log line must be a string")
	}
	var metadata map[string]string
	if tuple[2] != nil {
		metadata, err = lokiJSONFields(tuple[2], s.push.batch.LineLimit())
		if err != nil {
			return fmt.Errorf("invalid structured metadata: %w", err)
		}
	}
	var beforeMsg []string
	if metadata["_msg"] != "" && len(s.push.msgFields) > 0 {
		beforeMsg = lokiBeforeMessage(tuple[2])
	}
	return s.add(ts, line, metadata, beforeMsg)
}

func (s lokiStream) legacyEntry(raw json.RawMessage) error {
	var entry struct{ TS, Line *string }
	if err := json.Unmarshal(raw, &entry); err != nil || entry.TS == nil || entry.Line == nil {
		return fmt.Errorf("legacy PushRequest entries require ts and line strings")
	}
	ts, err := logdata.ParseTime(*entry.TS, s.push.batch.Clock())
	if err != nil {
		return err
	}
	return s.add(ts, *entry.Line, nil, nil)
}
