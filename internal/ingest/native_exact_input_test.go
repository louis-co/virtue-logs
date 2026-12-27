package ingest

import (
	"bytes"
	"context"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func TestNativeExactInput(t *testing.T) {
	id := logdata.Tenant{Account: 12, Project: 34}
	// Build raw frames so even reserved event fields can be exercised.
	frame := func(labels, fields map[string]string) []byte {
		buf := nativeBytes(t, nativePlainHex)
		tags := appendNativeFields(nil, slices.Sorted(maps.Keys(labels)), labels, true)
		out := appendNativeString(buf[:8:8], string(tags))
		out = append(out, buf[10:18]...)
		return appendNativeFields(out, slices.Sorted(maps.Keys(fields)), fields, false)
	}
	good := nativeBytes(t, nativePlainHex)
	msg := map[string]string{"_msg": "hello"}
	for _, tc := range []struct {
		name string
		body []byte
	}{
		{"missing-message", frame(nil, nil)},
		{"empty-message", frame(nil, map[string]string{"_msg": ""})},
		{"bad-message", frame(nil, map[string]string{"_msg": "a\xff"})},
		{"bad-field", frame(nil, map[string]string{"_msg": "hello", "host": "a\xff"})},
		{"bad-label", frame(map[string]string{"host": "a\xff"}, msg)},
		{"empty-field", frame(nil, map[string]string{"_msg": "hello", "host": ""})},
		{"empty-label", frame(map[string]string{"host": ""}, msg)},
		{"time", frame(nil, map[string]string{"_msg": "hello", "_time": "other"})},
		{"stream", frame(nil, map[string]string{"_msg": "hello", "_stream": "other"})},
		{"stream-id", frame(nil, map[string]string{"_msg": "hello", "_stream_id": "other"})},
		{"after-batch", append(bytes.Repeat(good, 1024), frame(nil, nil)...)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			sink := func(context.Context, logdata.Tenant, []logdata.Row) error { calls++; return nil }
			s := Server{Write: sink, WriteStrict: sink, DefaultMsg: "fallback"}
			mux := http.NewServeMux()
			s.RegisterNative(mux)
			req := httptest.NewRequest("POST", nativePath+"&preserve_stream_labels=1", bytes.NewReader(tc.body))
			id.SetHeaders(req.Header)
			req.Header.Set(NativeExactHeader, id.String())
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, req)
			if calls != 0 {
				t.Fatalf("invalid input reached storage %d times", calls)
			}
			checkNativeExactRejection(t, w)
		})
	}
}

func TestNativeExactDebugPreflight(t *testing.T) {
	id := logdata.Tenant{Account: 12, Project: 34}
	s := Server{WriteStrict: func(context.Context, logdata.Tenant, []logdata.Row) error {
		t.Fatal("debug preflight reached storage")
		return nil
	}}
	mux := http.NewServeMux()
	s.RegisterNative(mux)
	req := httptest.NewRequest("POST", nativePath+"&preserve_stream_labels=1", nil)
	id.SetHeaders(req.Header)
	req.Header.Set(NativeExactHeader, id.String())
	req.Header.Add("VL-Debug", "0")
	req.Header.Add("VL-Debug", "1")
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req.WithContext(WithWritePolicy(req.Context(), id, nil)))
	checkNativeExactRejection(t, w)
}

func checkNativeExactRejection(t *testing.T, w *httptest.ResponseRecorder) {
	t.Helper()
	h := w.Result().Header
	if w.Code != 412 || h.Get("X-Open-VLogs-Ingested") != "0" ||
		h.Values(NativeExactHeader) != nil || h.Values(NativeExactDurabilityHeader) != nil || h.Values(NativePreserveHeader) != nil {
		t.Fatal(w.Code, h)
	}
}

func TestNativeExactInputCompatibility(t *testing.T) {
	id := logdata.Tenant{Account: 12, Project: 34}
	s, events := systemReceiver(t)
	s.WriteStrict = s.Write
	mux := http.NewServeMux()
	s.RegisterNative(mux)
	const path = nativePath + "&preserve_stream_labels=1"
	for _, tc := range []struct {
		msg, fallback, want string
	}{
		{"", "", missingMessage},
		{"", "fallback", "fallback"},
		{"a\xff", "fallback", "a�"},
	} {
		s.DefaultMsg = tc.fallback
		body, err := AppendNativeV1(nil, id, logdata.Row{Fields: map[string]string{"_msg": tc.msg, "host": "b\xff", "_stream": `{host="c\xff"}`}})
		if err != nil {
			t.Fatal(err)
		}
		if w := nativeHTTP(mux, path, body, "", id); w.Code != 200 || w.Header().Get(NativeExactHeader) != "" {
			t.Fatal(w.Code, w.Header())
		}
		systemFields(t, systemNext(t, events).Fields, map[string]string{"_msg": tc.want, "host": "b�", "_stream": `{host="c�"}`})
	}

	// A real replacement rune and epoch timestamp require no recovery.
	fields := map[string]string{"_msg": "�", "host": "record", "_stream": `{host="�"}`}
	body, err := AppendNativeV1(nil, id, logdata.Row{Fields: fields})
	if err != nil {
		t.Fatal(err)
	}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Set(NativeExactHeader, id.String())
		mux.ServeHTTP(w, r.WithContext(WithWritePolicy(r.Context(), id, nil)))
	})
	w := nativeHTTP(handler, path, body, "", id)
	if w.Code != 200 || w.Result().Header.Get(NativeExactDurabilityHeader) != "sync" {
		t.Fatal(w.Code, w.Header())
	}
	got := systemNext(t, events)
	if got.Time != 0 {
		t.Fatal(got.Time)
	}
	systemFields(t, got.Fields, fields)
}
