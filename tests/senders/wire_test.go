package senders

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"mime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/golang/snappy"
	collector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func checkTime(t *testing.T, stored map[string]time.Time, id string, at time.Time) {
	t.Helper()
	got, ok := stored[id]
	if !ok || !got.Equal(at) {
		t.Fatalf("event %q timestamp on wire %s, stored %s", id, at, got)
	}
	delete(stored, id)
}

func (x exchange) checkWire(t *testing.T, s sender, stored map[string]time.Time) {
	t.Helper()
	body := x.data
	if x.method != "gRPC" {
		if x.method != "POST" {
			t.Errorf("unexpected write method %s", x.method)
		}
		switch x.encoding {
		case "gzip":
			r, err := gzip.NewReader(bytes.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			body, err = io.ReadAll(io.LimitReader(r, 4<<20))
			if err != nil {
				t.Fatal(err)
			}
		case "snappy":
			var err error
			body, err = snappy.Decode(nil, body)
			if err != nil {
				t.Fatal(err)
			}
		case "":
			if s.name == "promtail" || s.name == "alloy" || s.name == "grafana-agent" {
				var err error
				body, err = snappy.Decode(nil, body)
				if err != nil {
					t.Fatal(err)
				}
			} else if s.name != "fluentd" {
				t.Fatalf("unexpected uncompressed request from %s", s.name)
			}
		default:
			t.Fatalf("unexpected content encoding %q", x.encoding)
		}
	}
	media, _, err := mime.ParseMediaType(x.media)
	if err != nil {
		t.Fatal(err)
	}
	if strings.HasSuffix(s.path, "/_bulk") {
		x.checkBulkReply(t)
	}
	switch {
	case s.env == "TELEGRAF":
		x.checkTelegraf(t, s, media, body, stored)
	case s.name == "otelcol-elastic":
		if media != "application/json" || x.encoding != "gzip" || x.status != 200 || x.headers.Get("VL-Msg-Field") != "body.text,Body" || x.headers.Get("VL-Time-Field") != "@timestamp" {
			t.Fatal("invalid OTel ES metadata")
		}
		x.checkOTelBulk(t, body, stored)
	case s.env == "OTELCOL" || s.env == "BINDPLANE":
		x.checkOTLP(t, s, media, body, stored)
	case s.name == "vector-loki" || s.name == "promtail" || s.name == "alloy" || s.name == "grafana-agent":
		if media != "application/x-protobuf" || (s.name != "promtail" && s.name != "grafana-agent" && x.encoding != "snappy") || x.status != 204 || x.query.Get("_msg_field") != "message" {
			t.Fatal("invalid Loki push")
		}
		if s.name != "vector-loki" && x.query.Get("_stream_fields") != "service" {
			t.Fatal("Loki stream field selection missing")
		}
		checkLoki(t, body, stored)
	case s.name == "vector-datadog":
		var records []struct {
			ID        string `json:"event_id"`
			Timestamp int64  `json:"timestamp"`
			Host      string `json:"hostname"`
		}
		if x.encoding != "gzip" || media != "application/json" || x.status != 202 || json.Unmarshal(body, &records) != nil || len(records) != x.accepted {
			t.Fatal("invalid Datadog HTTP batch")
		}
		for _, r := range records {
			if r.Host != "edge-lab" {
				t.Fatal("missing Datadog hostname mapping")
			}
			checkTime(t, stored, r.ID, time.UnixMilli(r.Timestamp))
		}
	case s.name == "vector-splunk":
		var reply struct{ Code int }
		if x.encoding != "gzip" || media != "application/json" || x.status != 200 || json.Unmarshal(x.reply, &reply) != nil || reply.Code != 0 {
			t.Fatal("invalid Splunk HEC response")
		}
		d := json.NewDecoder(bytes.NewReader(body))
		for i := 0; i < x.accepted; i++ {
			var record struct {
				Time  json.Number `json:"time"`
				Host  string      `json:"host"`
				Event event       `json:"event"`
			}
			if err := d.Decode(&record); err != nil || record.Host != "edge-lab" {
				t.Fatal("invalid Splunk event", err)
			}
			sec, frac, _ := strings.Cut(string(record.Time), ".")
			s, err := strconv.ParseInt(sec, 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			ns, err := strconv.ParseInt((frac + "000000000")[:9], 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			checkTime(t, stored, record.Event.ID, time.Unix(s, ns))
		}
		if d.Decode(&struct{}{}) != io.EOF {
			t.Fatal("more Splunk events than acknowledgements")
		}
	default:
		x.checkLines(t, s, media, body, stored)
	}
}

func (x exchange) checkBulkReply(t *testing.T) {
	t.Helper()
	var reply struct {
		Errors bool
		Items  []map[string]struct{ Status int }
	}
	if json.Unmarshal(x.reply, &reply) != nil || reply.Errors || len(reply.Items) != x.accepted {
		t.Fatal("bad bulk response")
	}
	for _, item := range reply.Items {
		if item["create"].Status != 201 {
			t.Fatal("missing bulk item acknowledgement")
		}
	}
}

func tailEventID(t *testing.T, src string) string {
	t.Helper()
	var row struct {
		event
		Level string
		HTTP  struct{ Status int }
	}
	if err := json.Unmarshal([]byte(src), &row); err != nil || row.Service != "checkout" || row.Level != "error" || row.HTTP.Status != 503 || row.Message != "checkout request "+strings.TrimPrefix(row.ID, "order-") {
		t.Fatalf("tail did not preserve the original JSON line: %v", err)
	}
	return row.ID
}

func (x exchange) checkTelegraf(t *testing.T, s sender, media string, body []byte, stored map[string]time.Time) {
	t.Helper()
	if x.encoding != "gzip" || media != "application/json" || x.status != 200 {
		t.Fatal("unexpected Telegraf encoding or reply")
	}
	if s.name == "telegraf-http" {
		var row struct {
			Timestamp int64
			Fields    struct{ Value string }
		}
		if err := json.Unmarshal(body, &row); err != nil || x.accepted != 1 || x.query.Get("_msg_field") != "fields.value" || x.query.Get("_stream_fields") != "tags.log_source,tags.metric_type" {
			t.Fatalf("invalid Telegraf HTTP write: %v", err)
		}
		checkTime(t, stored, tailEventID(t, row.Fields.Value), time.Unix(0, row.Timestamp))
		return
	}
	names := x.headers.Values("VL-Stream-Fields")
	if strings.Join(names, ",") != "tag.log_source,tag.metric_type" || x.headers.Get("VL-Msg-Field") != "tail.value" || x.headers.Get("VL-Time-Field") != "@timestamp" {
		t.Fatalf("unexpected bulk headers %q", names)
	}
	lines := bytes.Split(bytes.TrimSpace(body), []byte{'\n'})
	if len(lines) != x.accepted*2 {
		t.Fatal("unexpected Telegraf bulk line count")
	}
	for i := 0; i < len(lines); i += 2 {
		var action map[string]json.RawMessage
		var row struct {
			Timestamp time.Time `json:"@timestamp"`
			Tail      struct{ Value string }
		}
		if json.Unmarshal(lines[i], &action) != nil || len(action) != 1 || action["index"] == nil || json.Unmarshal(lines[i+1], &row) != nil {
			t.Fatal("invalid Telegraf bulk pair")
		}
		checkTime(t, stored, tailEventID(t, row.Tail.Value), row.Timestamp)
	}
}

func (x exchange) checkOTelBulk(t *testing.T, body []byte, stored map[string]time.Time) {
	t.Helper()
	lines := bytes.Split(bytes.TrimSpace(body), []byte{'\n'})
	if len(lines) != x.accepted*2 {
		t.Fatal("unexpected OTel bulk line count")
	}
	for i := 0; i < len(lines); i += 2 {
		var op map[string]json.RawMessage
		if json.Unmarshal(lines[i], &op) != nil || len(op) != 1 || op["create"] == nil {
			t.Fatal("expected create action")
		}
		var doc struct {
			Timestamp  string `json:"@timestamp"`
			Body       struct{ Text string }
			Attributes event
			Resource   struct{ Attributes map[string]string }
		}
		if err := json.Unmarshal(lines[i+1], &doc); err != nil {
			t.Fatal(err)
		}
		if doc.Resource.Attributes["service.name"] != "checkout" || !strings.HasPrefix(doc.Body.Text, "checkout request ") {
			t.Fatal("OTel body or resource missing")
		}
		// This exporter writes decimal milliseconds in a JSON string.
		ms, ns, _ := strings.Cut(doc.Timestamp, ".")
		whole, e1 := strconv.ParseInt(ms, 10, 64)
		frac, e2 := strconv.ParseInt((ns + "000000")[:6], 10, 64)
		if e1 != nil || e2 != nil {
			t.Fatalf("invalid OTel timestamp %q", doc.Timestamp)
		}
		checkTime(t, stored, doc.Attributes.ID, time.UnixMilli(whole).Add(time.Duration(frac)))
	}
}

type event struct {
	ID        string    `json:"event_id"`
	Message   string    `json:"message"`
	Service   string    `json:"service"`
	Date      time.Time `json:"date"`
	Timestamp time.Time `json:"timestamp"`
	BeatTime  time.Time `json:"@timestamp"`
}

func (x exchange) checkLines(t *testing.T, s sender, media string, body []byte, stored map[string]time.Time) {
	t.Helper()
	lines := bytes.Split(bytes.TrimSpace(body), []byte{'\n'})
	beat := strings.HasPrefix(s.env, "FILEBEAT")
	bulk := strings.HasSuffix(s.path, "/_bulk")
	expected := "application/x-ndjson"
	if beat || s.env == "LOGSTASH" {
		expected = "application/json"
	}
	encoding := "gzip"
	if s.name == "fluentd" {
		encoding = ""
	}
	if x.encoding != encoding || media != expected || x.status != 200 {
		t.Fatalf("unexpected %s response or encoding", s.name)
	}
	if bulk {
		if len(lines) != 2*x.accepted || x.query.Get("_msg_field") != "message" || x.query.Get("_stream_fields") != "service" {
			t.Fatal("bulk lines or query field mapping mismatch")
		}
	} else if s.name == "logstash-http" {
		if x.query.Get("_msg_field") != "message" || x.query.Get("_time_field") != "@timestamp" || x.query.Get("_stream_fields") != "service" || len(lines) != x.accepted {
			t.Fatal("Logstash HTTP mapping mismatch")
		}
	} else if len(lines) != x.accepted || x.headers.Get("VL-Msg-Field") != "message" || x.headers.Get("VL-Stream-Fields") != "service" {
		t.Fatal("JSON line count or header mismatch")
	}
	for i, b := range lines {
		if bulk && i%2 == 0 {
			var action map[string]json.RawMessage
			if err := json.Unmarshal(b, &action); err != nil || len(action) != 1 {
				t.Fatal("invalid action metadata")
			}
			op := "index"
			if beat {
				op = "create"
			}
			if action[op] == nil {
				t.Fatalf("expected %s action", op)
			}
			continue
		}
		var row event
		if err := json.Unmarshal(b, &row); err != nil {
			t.Fatal(err)
		}
		if row.Service != "checkout" || !strings.HasPrefix(row.Message, "checkout request ") {
			t.Fatal("sender lost synthetic source fields")
		}
		at := row.Timestamp
		if beat || s.env == "LOGSTASH" {
			at = row.BeatTime
		}
		if s.env == "FLUENT_BIT" {
			at = row.Date
		}
		checkTime(t, stored, row.ID, at)
	}
}

func (x exchange) checkOTLP(t *testing.T, s sender, media string, body []byte, stored map[string]time.Time) {
	t.Helper()
	req := &collector.ExportLogsServiceRequest{}
	resp := &collector.ExportLogsServiceResponse{}
	decode := proto.Unmarshal
	switch s.encoding {
	case "json":
		if media != "application/json" {
			t.Fatal(media)
		}
		decode = protojson.Unmarshal
	case "proto":
		if media != "application/x-protobuf" {
			t.Fatal(media)
		}
	case "grpc":
		if media != "application/grpc" {
			t.Fatal(media)
		}
	}
	if err := decode(body, req); err != nil {
		t.Fatal(err)
	}
	if err := decode(x.reply, resp); err != nil || resp.GetPartialSuccess().GetRejectedLogRecords() != 0 || x.status != 200 {
		t.Fatal("bad OTLP response", err)
	}
	count := 0
	for _, rl := range req.ResourceLogs {
		found := false
		for _, kv := range rl.GetResource().GetAttributes() {
			if kv.Key == "service.name" && kv.Value.GetStringValue() == "checkout" {
				found = true
			}
		}
		if !found {
			t.Fatal("missing OTLP resource service.name")
		}
		for _, sl := range rl.ScopeLogs {
			for _, record := range sl.LogRecords {
				id := ""
				for _, kv := range record.Attributes {
					if kv.Key == "event_id" {
						id = kv.Value.GetStringValue()
					}
				}
				if !strings.HasPrefix(record.GetBody().GetStringValue(), "checkout request ") {
					t.Fatal("wrong OTLP body")
				}
				ns := record.TimeUnixNano
				if ns == 0 {
					ns = record.ObservedTimeUnixNano
				}
				checkTime(t, stored, id, time.Unix(0, int64(ns)))
				count++
			}
		}
	}
	if count != x.accepted {
		t.Fatalf("wire records=%d, accepted=%d", count, x.accepted)
	}
}

func fields(t *testing.T, b []byte, want protowire.Number) [][]byte {
	t.Helper()
	var found [][]byte
	for len(b) > 0 {
		n, typ, k := protowire.ConsumeTag(b)
		if k < 0 {
			t.Fatal("malformed protobuf tag")
		}
		b = b[k:]
		v := protowire.ConsumeFieldValue(n, typ, b)
		if v < 0 {
			t.Fatal("malformed protobuf value")
		}
		if n == want && typ == protowire.BytesType {
			data, _ := protowire.ConsumeBytes(b)
			found = append(found, data)
		}
		b = b[v:]
	}
	return found
}
func checkLoki(t *testing.T, body []byte, stored map[string]time.Time) {
	t.Helper()
	for _, stream := range fields(t, body, 1) {
		for _, entry := range fields(t, stream, 2) {
			ts, line := fields(t, entry, 1), fields(t, entry, 2)
			var stamp timestamppb.Timestamp
			var row event
			if len(ts) != 1 || len(line) != 1 || proto.Unmarshal(ts[0], &stamp) != nil || json.Unmarshal(line[0], &row) != nil {
				t.Fatal("invalid Loki protobuf event")
			}
			checkTime(t, stored, row.ID, stamp.AsTime())
		}
	}
}
