package ingest

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

const vlWritePath = "/internal/rpc/insert?version=v1"
const vlFlushPath = "/internal/rpc/force_flush?version=v1"

func TestInternalInsertTrustedRows(t *testing.T) {
	s := newJSONReceiver(&Server{})
	ids := []logdata.Tenant{{Account: 42, Project: 1}, {Account: 42, Project: 2}, {Account: 42, Project: 1}}
	var data []byte
	for i, id := range ids {
		var err error
		data, err = AppendNativeV1(data, id, logdata.Row{Time: int64(i), Fields: map[string]string{"_stream": "{app=\"sender\"}", "app": "shadow", "_msg": "same"}})
		if err != nil {
			t.Fatal(err)
		}
	}
	h := s.server.VictoriaInsert(int64(len(data)), nil)
	for _, enc := range []string{"", "zstd"} {
		body := jsonCompressed(t, data, enc)
		req := httptest.NewRequest("POST", vlWritePath, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/octet-stream")
		req.Header.Set("Content-Encoding", enc)
		w := httptest.NewRecorder()
		h(w, req)
		if w.Code != 200 || w.Header().Get("X-Open-VLogs-Ingested") != "3" || w.Header().Get("AccountID") != "" || w.Header().Get("ProjectID") != "" {
			t.Fatalf("reply %d: %s %v", w.Code, w.Body, w.Header())
		}
		if !slices.Equal(s.tenants, ids) || len(s.rows) != 3 {
			t.Fatal(s.tenants, s.rows)
		}
		for i, row := range s.rows {
			expected := "{app=\"sender\"}"
			if row.Time != int64(i) || row.Fields["app"] != "shadow" || row.Fields["_stream"] != expected || row.Fields["_stream_id"] != logdata.StreamID(ids[i], expected) {
				t.Fatalf("row %d: %v", i, row)
			}
		}
		s.rows = nil
		s.tenants = nil
	}
}

func TestInternalInsertFailuresBeforeWrite(t *testing.T) {
	s := newJSONReceiver(&Server{MaxFields: 2})
	flushes := 0
	h := s.server.VictoriaInsert(1024, func(ctx context.Context) error { flushes++; return errors.New("failure") })
	valid := nativeBytes(t, nativePlainHex)
	tooMany := nativeBytes(t, nativeLabelHex)
	large := bytes.Repeat(valid, 200)
	post := func(uri string, body []byte, mutate func(*http.Request), want int) {
		t.Helper()
		req := httptest.NewRequest("POST", uri, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/octet-stream")
		if mutate != nil {
			mutate(req)
		}
		w := httptest.NewRecorder()
		h(w, req)
		if w.Code != want || len(s.rows) != 0 {
			t.Fatalf("%s: got %d want %d. %d stored. %.150s", uri, w.Code, want, len(s.rows), w.Body.String())
		}
	}
	post(vlWritePath, valid, func(r *http.Request) { r.Header.Del("Content-Type") }, 415)
	post(vlWritePath, valid, func(r *http.Request) { r.Method = "GET" }, 405)
	post(vlWritePath, valid, func(r *http.Request) { *r = *r.WithContext(WithWritePolicy(r.Context(), logdata.Tenant{}, nil)) }, 403)
	for _, q := range []string{"&debug=1", "&version=v1", "&preserve_stream_labels=0", "&extra_fields=app=fake", "&a=b;c=d"} {
		post(vlWritePath+q, valid, nil, 400)
	}
	post(strings.Replace(vlWritePath, "v1", "v2", 1), valid, nil, 400)
	for _, key := range []string{"AccountID", "ProjectID", "VL-Debug", "VL-Msg-Field", "X-Open-VLogs-Hop", "X-Scope-OrgID"} {
		post(vlWritePath, valid, func(r *http.Request) { r.Header.Set(key, "1") }, 400)
	}
	post(vlWritePath, large, nil, 400)
	post(vlWritePath, large, func(r *http.Request) { r.ContentLength = -1 }, 400)
	post(vlWritePath, nativeCompress(t, large), func(r *http.Request) { r.Header.Set("Content-Encoding", "zstd") }, 400)
	for _, tail := range [][]byte{valid[:len(valid)-1], tooMany} {
		post(vlWritePath, slices.Concat(valid, tail), nil, 400)
	}
	post(vlFlushPath, valid, nil, 400)
	post(vlFlushPath, nil, nil, 503)
	if flushes != 1 {
		t.Fatal(flushes)
	}
	s.server.Write = func(context.Context, logdata.Tenant, []logdata.Row) error { return errors.New("cannot store") }
	post(vlWritePath, valid, nil, 503)
}
