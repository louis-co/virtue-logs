package ingest

import (
	"bytes"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/testoracle"
	collector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

type senderOverride struct {
	name, path, media string
	headers           map[string]string
	body              []byte
	status            int
	want              map[string]string
	receipt           bool
}

func senderOverrides(t *testing.T) []senderOverride {
	t.Helper()
	var cases []senderOverride
	for _, path := range []string{"/insert/jsonline", "/insert/elasticsearch/_bulk"} {
		for _, tc := range []struct {
			name, query, header, stamp string
			status                     int
		}{
			{"missing", "?_time_field=ts", "_time", "bad", 200},
			{"header", "", "ts", "bad", 200},
			{"unused valid time", "?_time_field=ts", "", "2026-06-01T00:00:00Z", 200},
			{"explicit fallback", "?_time_field=ts,_time", "", "bad", 400},
			{"header fallback", "", "ts,_time", "bad", 400},
			{"default", "", "", "bad", 400},
		} {
			body := `{"_time":"` + tc.stamp + `","_msg":"hello"}` + "\n"
			if path == "/insert/elasticsearch/_bulk" {
				body = "{\"index\":{}}\n" + body
			}
			headers := map[string]string{}
			if tc.header != "" {
				headers["VL-Time-Field"] = tc.header
			}
			cases = append(cases, senderOverride{
				name: path + "/" + tc.name, path: path + tc.query, headers: headers, media: "application/x-ndjson",
				body: []byte(body), status: tc.status, receipt: true, want: map[string]string{"_msg": "hello"},
			})
		}
		for _, tc := range []struct {
			name, query, fields, ts string
			status                  int
			receipt                 bool
		}{
			{"override timestamp", "_time_field=ts&extra_fields=ts=bad", `"ts":1780315200123456789`, "bad", 200, false},
			{"ignore timestamp", "_time_field=ts&ignore_fields=ts", `"ts":1780315200123456789`, "", 200, false},
			{"ignore default", "ignore_fields=_time", `"_time":1780315200123456789`, "", 200, false},
			{"override default", "extra_fields=_time=bad", `"_time":1780315200123456789`, "", 200, false},
			{"override missing", "_time_field=ts&extra_fields=ts=bad", `"_time":"bad"`, "bad", 200, true},
			{"override first absent", "_time_field=ts,event.at&extra_fields=ts=bad", `"event":{"at":1780315200123456789}`, "bad", 200, false},
			{"override invalid", "_time_field=ts,at&extra_fields=ts=1780315200123456789", `"ts":"bad","at":1780315200123456789`, "", 400, false},
			{"ignore invalid", "_time_field=ts&ignore_fields=ts", `"ts":"bad"`, "", 400, false},
			{"header override", "", `"ts":1780315200123456789`, "bad", 200, false},
		} {
			body := `{"_msg":"hello",` + tc.fields + "}\n"
			if path == "/insert/elasticsearch/_bulk" {
				body = "{\"index\":{}}\n" + body
			}
			var headers map[string]string
			if tc.query == "" {
				headers = map[string]string{"VL-Time-Field": "missing,ts", "VL-Extra-Fields": "ts=bad"}
			}
			cases = append(cases, senderOverride{
				name: path + "/" + tc.name, path: path + "?" + tc.query, headers: headers, media: "application/x-ndjson",
				body: []byte(body), status: tc.status, receipt: tc.receipt, want: map[string]string{"_msg": "hello", "ts": tc.ts},
			})
		}
	}
	const parsed = `{"message":"body","code":42}`
	for _, tc := range []struct {
		name, line, query, metadata, label, msg, message string
	}{
		{"text", "important line", "", "metadata", "", "important line", "metadata"},
		{"disabled text", "important line", "&disable_message_parsing=1", "metadata", "", "important line", "metadata"},
		{"disabled object", parsed, "&disable_message_parsing=1", "metadata", "label", parsed, "metadata"},
		{"malformed", "{broken", "", "metadata", "label", "{broken", "metadata"},
		{"label only", "important line", "", "", "label", "important line", "label"},
		{"parsed", parsed, "", "", "", "body", ""},
		{"parsed and label", parsed, "", "", "label", "body", "label"},
		{"metadata only", `{"code":42}`, "", "metadata", "", "metadata", ""},
		{"parsed and metadata", parsed, "", "metadata", "label", "metadata", "body"},
		{"parsed without message", `{"code":42}`, "", "", "label", missingMessage, "label"},
	} {
		labels, meta := map[string]string{}, map[string]string{}
		if tc.label != "" {
			labels["message"] = tc.label
		}
		if tc.metadata != "" {
			meta["message"] = tc.metadata
		}
		for media, body := range lokiOverrideBodies(t, tc.line, labels, meta) {
			cases = append(cases, senderOverride{
				name: "loki/" + tc.name + "/" + media, path: lokiPath + "?_msg_field=message" + tc.query,
				media: media, body: body, status: 204,
				want: map[string]string{"_msg": tc.msg, "message": tc.message, "_stream": logdata.Stream(labels, []string{"message"})},
			})
		}
	}
	for _, tc := range []struct {
		name, line, query, msg, message string
		meta                            map[string]string
	}{
		{"explicit metadata", parsed, "message", "meta", "label", map[string]string{"_msg": "meta"}},
		{"metadata selected first", parsed, "_msg,message", "meta", "body", map[string]string{"_msg": "meta"}},
		{"metadata shadow", parsed, "message", "meta", "body", map[string]string{"_msg": "meta", "message": "also"}},
		{"metadata before body", `{"_msg":"json","message":"body"}`, "message", "meta", "label", map[string]string{"_msg": "meta"}},
		{"prefixed", `{"_msg":"json","message":"body"}`, "parsed.message&message_fields_prefix=parsed.", "meta", "label", map[string]string{"_msg": "meta"}},
		{"prefixed shadow", parsed, "parsed.message&message_fields_prefix=parsed.", "meta", "label", map[string]string{"_msg": "meta", "parsed.message": "also"}},
		{"explicit before alias", `{"_msg":"json","message":"body"}`, "message", "json", "label", nil},
		{"alias before explicit", `{"message":"body","_msg":"json"}`, "message", "body", "label", nil},
		{"alias before metadata explicit", `{"A":"body"}`, "A", "first", "label", map[string]string{"A": "first", "_msg": "meta"}},
	} {
		for media, body := range lokiOverrideBodies(t, tc.line, map[string]string{"message": "label"}, tc.meta) {
			cases = append(cases, senderOverride{
				name: "loki/" + tc.name + "/" + media, path: lokiPath + "?_msg_field=" + tc.query,
				media: media, body: body, status: 204,
				want: map[string]string{"_msg": tc.msg, "message": tc.message, "_stream": `{message="label"}`},
			})
		}
	}
	labels := map[string]string{"job": "orig", "zone": "eu"}
	const otlp = `{"resourceLogs":[{"resource":{"attributes":[{"key":"job","value":{"stringValue":"orig"}},{"key":"zone","value":{"stringValue":"eu"}}]},"scopeLogs":[{"logRecords":[{"timeUnixNano":"1780315200123456789","body":{"stringValue":"hello"}}]}]}]}`
	encode := func(data string) []byte {
		t.Helper()
		var export collector.ExportLogsServiceRequest
		if err := protojson.Unmarshal([]byte(data), &export); err != nil {
			t.Fatal(err)
		}
		wire, err := proto.Marshal(&export)
		if err != nil {
			t.Fatal(err)
		}
		return wire
	}
	wire := encode(otlp)
	for _, tc := range []struct {
		name, query, stream string
		headers             map[string]string
	}{
		{"implicit", "?extra_fields=job=override", `{zone="eu"}`, nil},
		{"explicit", "", `{job="override",zone="eu"}`, map[string]string{"VL-Extra-Fields": "job=override", "VL-Stream-Fields": "job,zone"}},
	} {
		want := map[string]string{"job": "override", "zone": "eu", "_stream": tc.stream}
		for media, body := range lokiOverrideBodies(t, "hello", labels, nil) {
			cases = append(cases, senderOverride{name: "loki/" + tc.name + "/" + media, path: lokiPath + tc.query, media: media, body: body, status: 204, headers: tc.headers, want: want})
		}
		cases = append(cases, senderOverride{name: "otlp/" + tc.name, path: otlpPath + tc.query, media: telemetryProtoType, body: wire, status: 200, headers: tc.headers, want: want})
	}
	for _, tc := range []struct {
		name, selector, extra, attr, msg, job, body, stream string
	}{
		{"skip resource", "job,body", "job=override", "", "hello", "override", "", `{zone="eu"}`},
		{"skip extra", "job", "job=override", "", missingMessage, "override", "hello", `{zone="eu"}`},
		{"body replacement", "body", "body=override", "", "hello", "orig", "override", `{job="orig",zone="eu"}`},
		{"attribute replacement", "job,body", "job=override", "shadow", "shadow", "override", "hello", `{zone="eu"}`},
		{"restore resource", "job,body", "", "shadow", "shadow", "orig", "hello", `{job="orig",zone="eu"}`},
		{"same value", "job,body", "", "orig", "orig", "orig", "hello", `{job="orig",zone="eu"}`},
	} {
		data := otlp
		if tc.attr != "" {
			data = strings.Replace(data, `"body":`, `"attributes":[{"key":"job","value":{"stringValue":"`+tc.attr+`"}}],"body":`, 1)
		}
		cases = append(cases, senderOverride{
			name: "otlp/" + tc.name, path: otlpPath + "?_msg_field=" + tc.selector, headers: map[string]string{"VL-Extra-Fields": tc.extra},
			media: telemetryProtoType, body: encode(data), status: 200,
			want: map[string]string{"_msg": tc.msg, "job": tc.job, "body": tc.body, "_stream": tc.stream},
		})
	}
	for _, tc := range []struct {
		name, selector, record, msg, job string
	}{
		{"structured shadow", "job,body", `"attributes":[{"key":"job","value":{"stringValue":"attr"}}],"body":{"kvlistValue":{"values":[{"key":"job","value":{"stringValue":"structured"}}]}}`, "structured", "attr"},
		{"explicit attribute first", "job,body", `"attributes":[{"key":"_msg","value":{"stringValue":"explicit"}},{"key":"job","value":{"stringValue":"attr"}}]`, "explicit", "orig"},
		{"attribute before explicit", "job,body", `"attributes":[{"key":"job","value":{"stringValue":"attr"}},{"key":"_msg","value":{"stringValue":"explicit"}}]`, "attr", "orig"},
		{"event label", "event_name,body", `"eventName":"event","body":{"stringValue":"hello"}`, "hello", "orig"},
		{"event attribute", "event_name,body", `"eventName":"event","attributes":[{"key":"event_name","value":{"stringValue":"attr"}}]`, "attr", "orig"},
	} {
		data := strings.Replace(otlp, `"body":{"stringValue":"hello"}`, tc.record, 1)
		cases = append(cases, senderOverride{
			name: "otlp/" + tc.name, path: otlpPath + "?_msg_field=" + tc.selector,
			media: telemetryProtoType, body: encode(data), status: 200,
			want: map[string]string{"_msg": tc.msg, "job": tc.job},
		})
	}
	return cases
}

// Encode the same entry as a JSON tuple and a block-Snappy PushRequest.
func lokiOverrideBodies(t *testing.T, line string, labels, metadata map[string]string) map[string][]byte {
	t.Helper()
	tuple := []any{strconv.FormatInt(telemetryTime, 10), line}
	if len(metadata) > 0 {
		tuple = append(tuple, metadata)
	}
	body, err := json.Marshal(map[string]any{"streams": []any{map[string]any{"stream": labels, "values": []any{tuple}}}})
	if err != nil {
		t.Fatal(err)
	}
	field := func(n protowire.Number, b []byte) []byte {
		return protowire.AppendBytes(protowire.AppendTag(nil, n, protowire.BytesType), b)
	}
	ts := protowire.AppendVarint(protowire.AppendTag(nil, 1, protowire.VarintType), uint64(telemetryTime/1e9))
	ts = protowire.AppendVarint(protowire.AppendTag(ts, 2, protowire.VarintType), uint64(telemetryTime%1e9))
	entry := append(field(1, ts), field(2, []byte(line))...)
	// Match encoding/json's deterministic metadata order on both wires.
	for _, k := range slices.Sorted(maps.Keys(metadata)) {
		v := metadata[k]
		pair := append(field(1, []byte(k)), field(2, []byte(v))...)
		entry = append(entry, field(3, pair)...)
	}
	stream := append(field(1, []byte(logdata.Stream(labels, slices.Collect(maps.Keys(labels))))), field(2, entry)...)
	return map[string][]byte{"application/json": body, telemetryProtoType: snappy.Encode(nil, field(1, stream))}
}

func (tc senderOverride) request(t *testing.T, base string, tenant logdata.Tenant) *http.Request {
	t.Helper()
	r, err := http.NewRequestWithContext(t.Context(), "POST", base+tc.path, bytes.NewReader(tc.body))
	if err != nil {
		t.Fatal(err)
	}
	r.Header.Set("Content-Type", tc.media)
	tenant.SetHeaders(r.Header)
	for k, v := range tc.headers {
		r.Header.Set(k, v)
	}
	return r
}

func (tc senderOverride) local(t *testing.T, tenant logdata.Tenant) map[string]string {
	t.Helper()
	got := new(telemetryCapture)
	const receiptTime = telemetryTime + 500
	s := &Server{Write: got.write, Now: func() time.Time { return time.Unix(0, receiptTime) }}
	mux := http.NewServeMux()
	s.RegisterJSON(mux)
	s.RegisterTelemetry(mux)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, tc.request(t, "", tenant))
	if w.Code != tc.status {
		t.Fatalf("HTTP %d, want %d: %s", w.Code, tc.status, w.Body.String())
	}
	if tc.status >= 400 {
		if len(got.rows) != 0 {
			t.Fatalf("wrote rejected input: %v", got.rows)
		}
		return nil
	}
	if len(got.rows) != 1 || got.tenant != tenant {
		t.Fatalf("unexpected delivery %+v", got)
	}
	row := got.rows[0]
	jsonAssertFields(t, row, tc.want)
	stamp := telemetryTime
	if tc.receipt {
		stamp = receiptTime
	}
	if row.Time != stamp || row.Fields["_time"] != logdata.FormatTime(stamp) || row.Fields["_stream_id"] != logdata.StreamID(tenant, row.Fields["_stream"]) {
		t.Fatalf("wrong timestamp or stream identity: %v", row)
	}
	delete(row.Fields, "_stream_id")
	return row.Fields
}

func TestSenderOverrides(t *testing.T) {
	for _, tc := range senderOverrides(t) {
		t.Run(tc.name, func(t *testing.T) { tc.local(t, logdata.Tenant{Account: 7}) })
	}
}

func TestSenderOverridesReference(t *testing.T) {
	base, client := testoracle.Start(t)
	for i, tc := range senderOverrides(t) {
		t.Run(tc.name, func(t *testing.T) {
			tenant := logdata.Tenant{Account: uint32(i + 1)}
			call := func(req *http.Request, want int) []byte {
				t.Helper()
				res, err := client.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer res.Body.Close()
				body, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
				if err != nil || res.StatusCode != want {
					t.Fatalf("reference %s HTTP %d: %v %s", req.URL, res.StatusCode, err, body)
				}
				return body
			}
			start := time.Now()
			call(tc.request(t, base, tenant), tc.status)
			end := time.Now()
			flush, _ := http.NewRequestWithContext(t.Context(), "POST", base+"/internal/force_flush", nil)
			call(flush, 200)
			query, _ := http.NewRequestWithContext(t.Context(), "GET", base+"/select/logsql/query?query=%2A", nil)
			tenant.SetHeaders(query.Header)
			data := call(query, 200)
			got := tc.local(t, tenant)
			if got == nil {
				if len(bytes.TrimSpace(data)) != 0 {
					t.Fatalf("reference wrote rejected input: %s", data)
				}
				return
			}
			var want map[string]string
			if err := json.Unmarshal(data, &want); err != nil {
				t.Fatalf("expected one reference row: %v %s", err, data)
			}
			delete(want, "_stream_id")
			if tc.receipt {
				stamp, err := time.Parse(time.RFC3339Nano, want["_time"])
				if err != nil || stamp.Before(start) || stamp.After(end) {
					t.Fatalf("reference timestamp %q outside receipt window %v to %v", want["_time"], start, end)
				}
				delete(got, "_time")
				delete(want, "_time")
			}
			if !maps.Equal(got, want) {
				t.Errorf("local %v, reference %v", got, want)
			}
		})
	}
}

func TestSenderOverridesStrictHECTime(t *testing.T) {
	got := new(telemetryCapture)
	h := ackReceiver(t, 2, got.write)
	headers := map[string]string{hecChannel: hecGUID}
	ackID(t, h.request(t, "POST", hecEvent, `{"event":"ok","_time":1780315200123456789}`, headers))
	if len(got.rows) != 1 || got.rows[0].Time != telemetryTime {
		t.Fatalf("strict HEC timestamp changed: %v", got.rows)
	}
	w := h.request(t, "POST", hecEvent, `{"event":"reject","_time":"bad"}`, headers)
	if w.Code != 400 || len(got.rows) != 1 {
		t.Fatalf("strict HEC accepted invalid time: HTTP %d, rows %v", w.Code, got.rows)
	}
}

func TestSenderOverridesLokiMixedPolicy(t *testing.T) {
	const body = `{"streams":[{"stream":{"job":"orig","zone":"eu"},"values":[
		["0","plain",{"message":"metadata"}],
		["0","{\"message\":\"body\"}"],
		["0","text",{"message":"more metadata"}]
	]}]}`
	path := lokiPath + "?extra_fields=job=override"
	_, got := telemetryRequest(t, &Server{}, path, []byte(body), "application/json", map[string]string{"VL-Msg-Field": "message"}, 204)
	if len(got.rows) != 3 {
		t.Fatalf("rows %v", got.rows)
	}
	for i, msg := range []string{"plain", "body", "text"} {
		jsonAssertFields(t, got.rows[i], map[string]string{"_msg": msg, "job": "override", "_stream": `{zone="eu"}`, "message": []string{"metadata", "", "more metadata"}[i]})
	}
	for _, key := range []string{"message", "_msg"} {
		_, got := telemetryRequest(t, &Server{}, lokiPath+"?_msg_field=message&ignore_fields="+key, []byte(body), "application/json", nil, 204)
		if len(got.rows) != 3 || got.rows[1].Fields["_msg"] != missingMessage {
			t.Fatalf("message redaction bypassed for %s: %v", key, got.rows)
		}
	}
	long := strings.Repeat("a", 129)
	for media, wire := range lokiOverrideBodies(t, `{"`+long+`":"bad"}`, map[string]string{}, nil) {
		telemetryRequest(t, &Server{}, lokiPath+"?_msg_field="+long, wire, media, nil, 400)
	}
}

func TestSenderOverridesOTLPPolicy(t *testing.T) {
	const data = `{"resourceLogs":[{"resource":{"attributes":[{"key":"job","value":{"stringValue":"orig"}}]},"scopeLogs":[{"logRecords":[
		{"body":{"stringValue":"hello"},"attributes":[{"key":"job","value":{"stringValue":"\u001b[31mshadow\u001b[0m"}}]},
		{"body":{"stringValue":"next"}}
	]}]}]}`
	const path = otlpPath + "?_msg_field=job,body&extra_fields=job=override&decolorize_fields=job"
	tenant := logdata.Tenant{Account: 37, Project: 5}
	for _, tc := range []struct {
		name, query, forced, first, second string
	}{
		{"sender alias", "", "", "shadow", "next"},
		{"mask source", "&ignore_fields=job", "", "hello", "next"},
		{"mask canonical", "&ignore_fields=_msg", "", missingMessage, missingMessage},
		{"force canonical", "&ignore_fields=_msg", "pinned", "pinned", "pinned"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy := map[string]string{"job": "trusted"}
			if tc.forced != "" {
				policy["_msg"] = tc.forced
			}
			got := new(telemetryCapture)
			s := &Server{Write: got.write}
			mux := http.NewServeMux()
			s.RegisterTelemetry(mux)
			ctx := WithWritePolicy(t.Context(), tenant, policy)
			r := httptest.NewRequestWithContext(ctx, "POST", path+tc.query, strings.NewReader(data))
			r.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, r)
			if w.Code != 200 || got.tenant != tenant || len(got.rows) != 2 {
				t.Fatalf("HTTP %d: %s, got %+v", w.Code, w.Body.String(), got)
			}
			for i, msg := range []string{tc.first, tc.second} {
				jsonAssertFields(t, got.rows[i], map[string]string{"job": "trusted", "_msg": msg, "_stream": `{job="trusted"}`})
			}
		})
	}
}

func TestSenderOverridesInputLimit(t *testing.T) {
	// Two severity fields, an explicit message and a selected attribute.
	// Consuming the alias must not reduce the input count from four to three.
	const data = `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"attributes":[{"key":"_msg","value":{"stringValue":"first"}},{"key":"message","value":{"stringValue":"second"}}]}]}]}]}`
	w, got := telemetryRequest(t, &Server{MaxFields: 3}, otlpPath+"?_msg_field=message", []byte(data), "application/json", nil, 200)
	if len(got.rows) != 0 || w.Header().Get("X-Open-VLogs-Skipped") != "1" || !strings.Contains(w.Body.String(), "rejectedLogRecords") {
		t.Fatalf("over-limit OTLP record accepted: %s, %+v", w.Body.String(), got)
	}
	for _, query := range []string{"&ignore_fields=ts", "&extra_fields=ts=bad"} {
		h := newJSONReceiver(&Server{MaxFields: 1})
		req := httptest.NewRequest("POST", "/insert/jsonline?_time_field=ts"+query, strings.NewReader(`{"ts":1780315200123456789,"_msg":"hello"}`))
		w := httptest.NewRecorder()
		h.mux.ServeHTTP(w, req)
		if w.Code != 400 || len(h.rows) != 0 || !strings.Contains(w.Body.String(), errTooManyFields.Error()) {
			t.Fatalf("wrong field-limit outcome for %s: HTTP %d %s, rows %v", query, w.Code, w.Body.String(), h.rows)
		}
	}
}
