package ingest

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

// Frozen uncompressed bytes captured from a v1.56.0 vlagent sending
// synthetic JSONL on loopback. The second row used _stream_fields=host.
const (
	nativePlainHex  = "0000000c0000002201001886caf223f1ff1501000568656c6c6f"
	nativeLabelHex  = "0000000c000000220b0104686f737404656467651886caf223f1ff1503000568656c6c6f04686f7374046564676504636f6465023132"
	nativePath      = "/insert/native?version=v1"
	nativeMultiPath = "/insert/multitenant/native?version=v1"
)

func nativeBytes(t testing.TB, raw string) []byte {
	t.Helper()
	b, err := hex.DecodeString(raw)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func nativeCompress(t *testing.T, raw []byte) []byte {
	t.Helper()
	z, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer z.Close()
	return z.EncodeAll(raw, nil)
}

func nativeHTTP(handler http.Handler, path string, data []byte, encoding string, tenant logdata.Tenant) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", path, bytes.NewReader(data))
	tenant.SetHeaders(r.Header)
	r.Header.Set("Content-Type", "application/octet-stream")
	r.Header.Set("Content-Encoding", encoding)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	return w
}

func TestNativeReleasedFixtures(t *testing.T) {
	s, events := systemReceiver(t)
	mux := http.NewServeMux()
	s.RegisterNative(mux)
	sender := logdata.Tenant{Account: 12, Project: 34}
	target := logdata.Tenant{Account: 101, Project: 202}
	raw := nativeBytes(t, nativePlainHex+nativeLabelHex)
	w := nativeHTTP(mux, nativePath, nativeCompress(t, raw), "zstd", target)
	if w.Code != 200 || w.Header().Get("X-Open-VLogs-Ingested") != "2" {
		t.Fatal(w.Code, w.Body)
	}
	a, b := systemNext(t, events), systemNext(t, events)
	stamp := time.Date(2026, 1, 2, 3, 4, 5, 123456789, time.UTC).UnixNano()
	if a.Tenant != target || b.Tenant != target || a.Time != stamp || b.Time != stamp {
		t.Fatal(a, b)
	}
	systemFields(t, a.Fields, map[string]string{"_msg": "hello", "_stream": "{}", "_time": "2026-01-02T03:04:05.123456789Z"})
	systemFields(t, b.Fields, map[string]string{"_msg": "hello", "_stream": "{host=\"edge\"}", "host": "edge", "code": "12"})
	encoded, err := AppendNativeV1(nil, sender, a.Row)
	if err != nil || !bytes.Equal(encoded, nativeBytes(t, nativePlainHex)) {
		t.Fatal(err, hex.EncodeToString(encoded))
	}
	second := nativeBytes(t, nativeLabelHex)
	binary.BigEndian.PutUint32(second[:4], 99)
	mixed := append(slices.Clone(encoded), second...)
	mixed = append(mixed, encoded...)
	w = nativeHTTP(mux, nativeMultiPath, mixed, "", target)
	if w.Code != 200 || w.Header().Get("X-Open-VLogs-Ingested") != "3" {
		t.Fatal(w.Code, w.Body)
	}
	for _, expected := range []logdata.Tenant{sender, {Account: 99, Project: 34}, sender} {
		got := systemNext(t, events)
		if got.Tenant != expected || got.Fields["_stream_id"] != logdata.StreamID(expected, got.Fields["_stream"]) {
			t.Fatal(got)
		}
	}
	if s.Metrics()["nativeinsert"].Ingested != 2 || s.Metrics()["nativemultitenant"].Ingested != 3 {
		t.Fatal(s.Metrics())
	}
}

func TestNativeOptionsAndPolicy(t *testing.T) {
	s, events := systemReceiver(t)
	mux := http.NewServeMux()
	s.RegisterNative(mux)
	data := nativeBytes(t, nativeLabelHex)
	w := nativeHTTP(mux, nativePath+"&_msg_field=code&_stream_fields=code&ignore_fields=host&extra_fields=env=test", data, "", logdata.Tenant{})
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body)
	}
	systemFields(t, systemNext(t, events).Fields, map[string]string{"_msg": "hello", "_stream": "{host=\"edge\"}", "env": "test"}, "host")
	fixed := logdata.Tenant{Account: 77, Project: 66}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := WithWritePolicy(r.Context(), fixed, map[string]string{"host": "trusted", "org": "team"})
		mux.ServeHTTP(w, r.WithContext(ctx))
	})
	if w := nativeHTTP(handler, nativeMultiPath, data, "", fixed); w.Code != 403 || len(events) > 0 {
		t.Fatal(w.Code, w.Body)
	}
	if w := nativeHTTP(handler, nativeMultiPath, []byte("invalid"), "gzip", fixed); w.Code != 403 || len(events) > 0 {
		t.Fatal("must reject before decoding a restricted body")
	}
	w = nativeHTTP(handler, nativePath+"&debug=1&extra_fields=org=untrusted&ignore_fields=host", data, "", logdata.Tenant{Account: 2})
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body)
	}
	got := systemNext(t, events)
	if got.Tenant != fixed {
		t.Fatal(got)
	}
	systemFields(t, got.Fields, map[string]string{"host": "trusted", "org": "team", "_stream": "{host=\"trusted\"}"})
}

func TestNativeBoundsAndErrors(t *testing.T) {
	s, events := systemReceiver(t)
	s.NativeMaxRequestSize = 64
	mux := http.NewServeMux()
	s.RegisterNative(mux)
	raw := nativeBytes(t, nativePlainHex)
	invalid := [][]byte{
		bytes.Repeat(raw, 3), []byte("x"), append(slices.Clone(raw[:8]), 0),
		append(slices.Clone(raw[:8]), 2, 0, 0),
		append(slices.Clone(raw[:18]), 0xff, 0xff, 0x7f),
		append(slices.Clone(raw[:18]), 2, 0, 1, 'a', 0, 1, 'b'),
		append(slices.Clone(raw[:18]), 1, 0, 0xff, 0x7f),
	}
	for n := 1; n < len(raw); n++ {
		invalid = append(invalid, raw[:n])
	}
	for i, data := range invalid {
		if w := nativeHTTP(mux, nativePath, data, "", logdata.Tenant{}); w.Code != 400 {
			t.Errorf("case %d: %d %s", i, w.Code, w.Body)
		}
	}
	for _, url := range []string{"/insert/native", nativePath + "x", nativePath + "&version=v1"} {
		if w := nativeHTTP(mux, url, raw, "", logdata.Tenant{}); w.Code != 400 {
			t.Error(url, w.Code)
		}
	}
	for _, enc := range []string{"zstd", "gzip", "unsupported"} {
		if w := nativeHTTP(mux, nativePath, raw, enc, logdata.Tenant{}); w.Code != 400 {
			t.Error(enc, w.Code)
		}
	}
	compressed := nativeCompress(t, bytes.Repeat(raw, 25))
	if len(compressed) > 64 {
		t.Fatal("fixture should test the decoded limit independently")
	}
	if w := nativeHTTP(mux, nativePath, compressed, "zstd", logdata.Tenant{}); w.Code != 400 {
		t.Fatal(w.Code)
	}
	if len(events) > 0 {
		t.Fatal("accepted malformed body")
	}
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("GET", nativePath, nil))
	if w.Code != 405 || w.Header().Get("Allow") != "POST" {
		t.Fatal(w.Code, w.Header())
	}
	if w := nativeHTTP(mux, nativePath, nil, "", logdata.Tenant{}); w.Code != 200 {
		t.Fatal(w.Code)
	}
	if w := nativeHTTP(mux, nativePath, append(slices.Clone(raw), raw[:5]...), "", logdata.Tenant{}); w.Code != 400 || w.Header().Get("X-Open-VLogs-Ingested") != "1" || len(events) != 1 {
		t.Fatal(w.Code, w.Header())
	}
}

func TestNativeSinkFailure(t *testing.T) {
	for _, url := range []string{nativePath, nativeMultiPath} {
		s := &Server{Write: func(context.Context, logdata.Tenant, []logdata.Row) error { return errors.New("test sink unavailable") }}
		mux := http.NewServeMux()
		s.RegisterNative(mux)
		raw := nativeBytes(t, nativePlainHex+nativeLabelHex)
		raw[len(raw)-54] = 1
		if w := nativeHTTP(mux, url, raw, "", logdata.Tenant{}); w.Code != 503 || w.Header().Get("X-Open-VLogs-Ingested") != "0" {
			t.Fatal(w.Code, w.Header())
		}
	}
}

func TestNativeLongFieldsAndEpoch(t *testing.T) {
	s, events := systemReceiver(t)
	mux := http.NewServeMux()
	s.RegisterNative(mux)
	label := strings.Repeat("😀", 50)
	fields := map[string]string{"_msg": strings.Repeat("a", 130), "z": "shadowed", "_stream": fmt.Sprintf("{z=%q}", label)}
	for i := range 130 {
		fields[fmt.Sprintf("attr%d", i)] = fmt.Sprint(i)
	}
	tenant := logdata.Tenant{Account: 1<<32 - 1, Project: 1<<32 - 1}
	for _, ns := range []int64{0, -1, 1, 1 << 62} {
		data, err := AppendNativeV1(nil, tenant, logdata.Row{Time: ns, Fields: fields})
		if err != nil {
			t.Fatal(err)
		}
		if w := nativeHTTP(mux, nativeMultiPath, data, "", logdata.Tenant{}); w.Code != 200 {
			t.Fatal(w.Code, w.Body)
		}
		got := systemNext(t, events)
		delete(got.Fields, "_stream_id")
		delete(got.Fields, "_time")
		expected := maps.Clone(fields)
		expected["_stream"] = "{z=\"shadowed\"}"
		if got.Time != ns || got.Tenant != tenant || !maps.Equal(got.Fields, expected) {
			t.Fatal("native round trip mismatch", ns, got.Time, got.Fields["_stream"])
		}
	}
	for _, f := range []map[string]string{{"_stream": "bad"}, {strings.Repeat("k", 129): "v"}, {"x": strings.Repeat("v", 2<<20)}} {
		if _, err := AppendNativeV1(nil, tenant, logdata.Row{Fields: f}); err == nil {
			t.Fatal("invalid encoding accepted")
		}
	}
}

func FuzzNativeDecode(f *testing.F) {
	f.Add(nativeBytes(f, nativeLabelHex))
	f.Add(nativeBytes(f, nativePlainHex+nativeLabelHex))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 1<<16 {
			return
		}
		src := nativeCursor(data)
		for len(src) > 0 {
			before := len(src)
			_, row, err := src.next()
			if err != nil {
				return
			}
			if len(src) >= before || len(row.Fields) > nativeMaxFields || len(row.StreamLabels) > nativeMaxFields {
				t.Fatal("invalid native cursor progress")
			}
		}
	})
}

func TestNativePreserveLabelsExtension(t *testing.T) {
	s, events := systemReceiver(t)
	mux := http.NewServeMux()
	s.RegisterNative(mux)
	tenant := logdata.Tenant{Account: 19, Project: 2}
	wire := logdata.Tenant{Account: 3, Project: 99}
	fields := map[string]string{
		"_msg": "synthetic OTLP collision", "service": "record", "instance": "test-1", "site": "untrusted",
		"_stream": "{instance=\"test-1\",service=\"resource\",site=\"other\",zone=\"remote\"}",
	}
	raw, err := AppendNativeV1(nil, wire, logdata.Row{Time: 1, Fields: fields})
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{nativePath, nativeMultiPath} {
		opt := path + "&preserve_stream_labels=1"
		w := nativeHTTP(mux, opt, nil, "", tenant)
		if w.Code != 200 || w.Header().Get("X-Open-VLogs-Preserve-Stream-Labels") != "1" || len(events) != 0 {
			t.Fatal("preflight", w.Code, w.Header())
		}
		w = nativeHTTP(mux, path, raw, "", tenant)
		if w.Code != 200 || w.Header().Get(NativePreserveHeader) != "" {
			t.Fatal("v1 default", w.Code, w.Header())
		}
		systemFields(t, systemNext(t, events).Fields, map[string]string{"_stream": "{instance=\"test-1\",service=\"record\",site=\"untrusted\"}", "service": "record"})
		w = nativeHTTP(mux, opt, nativeCompress(t, raw), "zstd", tenant)
		if w.Code != 200 || w.Header().Get(NativePreserveHeader) != "1" {
			t.Fatal("opt-in", w.Code, w.Header())
		}
		got := systemNext(t, events)
		if path == nativePath && got.Tenant != tenant || path == nativeMultiPath && got.Tenant != wire {
			t.Fatal(got.Tenant)
		}
		systemFields(t, got.Fields, fields, "zone")
		w = nativeHTTP(mux, opt+"&ignore_fields=service,zone", raw, "", tenant)
		if w.Code != 200 {
			t.Fatal(w.Body)
		}
		systemFields(t, systemNext(t, events).Fields, map[string]string{"_stream": "{instance=\"test-1\",site=\"other\"}"}, "service", "zone")
		if w := nativeHTTP(mux, opt+"&preserve_stream_labels=0", raw, "", tenant); w.Code != 400 {
			t.Fatal("ambiguous opt in", w.Code)
		}
	}
	restricted := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := WithWritePolicy(r.Context(), tenant, map[string]string{"site": "mandatory"})
		mux.ServeHTTP(w, r.WithContext(ctx))
	})
	if w := nativeHTTP(restricted, nativeMultiPath+"&preserve_stream_labels=1", nil, "", wire); w.Code != 403 || w.Header().Get(NativePreserveHeader) != "" {
		t.Fatal("restricted preflight", w.Code)
	}
	w := nativeHTTP(restricted, nativePath+"&preserve_stream_labels=1&ignore_fields=zone&extra_fields=site=override", raw, "", wire)
	if w.Code != 200 {
		t.Fatal(w.Body)
	}
	got := systemNext(t, events)
	if got.Tenant != tenant {
		t.Fatal(got.Tenant)
	}
	systemFields(t, got.Fields, map[string]string{"_stream": "{instance=\"test-1\",service=\"resource\",site=\"mandatory\"}", "service": "record", "site": "mandatory"})
}

func TestNativeExactWrite(t *testing.T) {
	s, events := systemReceiver(t)
	s.WriteStrict = s.Write
	s.Write = func(context.Context, logdata.Tenant, []logdata.Row) error {
		t.Fatal("exact write used ordinary sink")
		return nil
	}
	mux := http.NewServeMux()
	s.RegisterNative(mux)
	target := logdata.Tenant{Account: 7, Project: 9}
	data := nativeBytes(t, nativeLabelHex)
	binary.BigEndian.PutUint32(data, target.Account)
	binary.BigEndian.PutUint32(data[4:], target.Project)
	const path = nativePath + "&preserve_stream_labels=1"
	for _, tc := range []struct {
		path, expect                 string
		pinned, extra, duplicate, ok bool
	}{
		{path, "7:9", false, false, false, true},
		{path, "7:9", true, false, false, true},
		{path, "7:9", true, true, false, false},
		{path, "7:9", false, false, true, false},
		{path, "42:1", true, false, false, false},
		{nativePath, "7:9", false, false, false, false},
		{nativeMultiPath + "&preserve_stream_labels=1", "7:9", false, false, false, false},
		{path + "&debug=1", "7:9", false, false, false, false},
		{path + "&ignore_fields=code", "7:9", false, false, false, false},
		{path + "&extra_fields=team%3Dblue", "7:9", false, false, false, false},
	} {
		r := httptest.NewRequest("POST", tc.path, bytes.NewReader(data))
		target.SetHeaders(r.Header)
		if tc.pinned {
			var fields map[string]string
			if tc.extra {
				fields = map[string]string{"team": "blue"}
			}
			r = r.WithContext(WithWritePolicy(r.Context(), target, fields))
		}
		r.Header.Set(NativeExactHeader, tc.expect)
		if tc.duplicate {
			r.Header.Add(NativeExactHeader, "7:9")
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		if tc.ok {
			if w.Code != 200 || w.Header().Get(NativeExactHeader) != "7:9" || w.Header().Get(NativeExactDurabilityHeader) != "sync" || w.Header().Get("X-Open-VLogs-Ingested") != "1" {
				t.Fatalf("%+v: %d %s", tc, w.Code, w.Body)
			}
			e := systemNext(t, events)
			if e.Tenant != target || e.Fields["code"] != "12" {
				t.Fatal(e)
			}
		} else if w.Code != 412 || w.Header().Get(NativeExactHeader) != "" || w.Header().Get(NativeExactDurabilityHeader) != "" || len(events) != 0 {
			t.Fatalf("%+v: %d %s, %d unexpected events", tc, w.Code, w.Body, len(events))
		}
	}
}

func TestNativeExactFailure(t *testing.T) {
	id := logdata.Tenant{Account: 12, Project: 34}
	frame := nativeBytes(t, nativePlainHex)
	other := bytes.Clone(frame)
	other[0]++
	for _, tc := range []struct {
		name          string
		body          []byte
		status, calls int
	}{
		{"empty", nil, 503, 1},
		{"final", frame, 503, 1},
		{"second-batch", bytes.Repeat(frame, 1025), 503, 2},
		{"invalid", append(bytes.Clone(frame), 1), 400, 0},
		{"remap", append(bytes.Repeat(frame, 1024), other...), 412, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			s := &Server{WriteStrict: func(_ context.Context, ten logdata.Tenant, rows []logdata.Row) error {
				calls++
				if ten != id {
					t.Fatal(ten)
				}
				if len(rows) == 1024 {
					return nil
				}
				return errors.New("strict sink unavailable")
			}}
			mux := http.NewServeMux()
			s.RegisterNative(mux)
			req := httptest.NewRequest("POST", nativePath+"&preserve_stream_labels=1", bytes.NewReader(tc.body))
			id.SetHeaders(req.Header)
			req.Header.Set(NativeExactHeader, id.String())
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, req)
			h := w.Result().Header
			if w.Code != tc.status || h.Values(NativeExactDurabilityHeader) != nil || h.Values(NativeExactHeader) != nil || calls != tc.calls {
				t.Fatalf("status=%d headers=%v calls=%d", w.Code, h, calls)
			}
		})
	}
}
