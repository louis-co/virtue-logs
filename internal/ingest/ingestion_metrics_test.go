package ingest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

type lineRecorder struct {
	*httptest.ResponseRecorder
	invalid uint64
}

func (w *lineRecorder) SetInvalidLines(n uint64) { w.invalid = n }

func TestClassifyFieldLimit(t *testing.T) {
	const wide = `{"_msg":"wide","a":1,"b":2}`
	const malformed = `{"_time":"bad","a":1,"b":2}`
	for _, tc := range []struct {
		name                                     string
		drop                                     bool
		body                                     string
		code                                     int
		ingested, nativeInvalid, invalid, excess uint64
		skipped                                  string
	}{
		{"reject", false, wide + "\n" + wide, 400, 0, 2, 0, 2, "2"},
		{"mixed", false, wide + "\n!", 400, 0, 2, 1, 1, "2"},
		{"drop", true, wide, 200, 1, 0, 0, 1, "1"},
		{"drop-and-invalid", true, wide + "\n" + malformed + "\n!", 200, 1, 2, 2, 1, "3"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &Server{MaxFields: 2, DropExcessFields: tc.drop}
			h := newJSONReceiver(s)
			req := httptest.NewRequest("POST", "/insert/jsonline", strings.NewReader(tc.body))
			w := &lineRecorder{ResponseRecorder: httptest.NewRecorder()}
			h.mux.ServeHTTP(w, req)
			m, excess := s.MetricsByReason()
			got := m["jsonline"]
			if w.Code != tc.code || w.invalid != tc.invalid || got.Invalid != tc.invalid ||
				got.Ingested != tc.ingested || excess != tc.excess || s.Metrics()["jsonline"].Invalid != tc.nativeInvalid ||
				len(h.rows) != 0 || w.Header().Get("X-Open-VLogs-Skipped") != tc.skipped || w.Header().Get("X-Open-VLogs-Ingested") != "0" {
				t.Fatalf("HTTP %d, invalid lines %d, counters %+v, excess %d, native %+v, stored %d, headers %v",
					w.Code, w.invalid, got, excess, s.Metrics(), len(h.rows), w.Header())
			}
		})
	}
}

func TestExcessFieldsNeverConfirmStrictWrites(t *testing.T) {
	h := ackReceiver(t, 1, func(context.Context, logdata.Tenant, []logdata.Row) error {
		t.Fatal("unexpected strict write")
		return nil
	})
	s := h.server
	s.MaxFields, s.DropExcessFields = 2, true
	s.RegisterNative(h.mux)
	w := h.request(t, "POST", hecEvent, `{"event":"wide","a":1,"b":2}`, map[string]string{hecChannel: hecGUID})
	if w.Code != http.StatusBadRequest || strings.Contains(w.Body.String(), "ackId") {
		t.Fatalf("HEC receipt for rejected record: %d %s", w.Code, w.Body)
	}
	data := nativeBytes(t, nativeLabelHex)
	for _, path := range []string{nativePath, nativeMultiPath} {
		if w := nativeHTTP(h.mux, path, data, "", logdata.Tenant{}); w.Code != 400 {
			t.Fatalf("native request %s: %d", path, w.Code)
		}
	}
	if w := nativeHTTP(s.VictoriaInsert(1024, nil), vlWritePath, data, "", logdata.Tenant{}); w.Code != 400 {
		t.Fatalf("internal insert: %d", w.Code)
	}
	req := httptest.NewRequest("POST", "/insert/jsonline", strings.NewReader(`{"_msg":"hi","b":2}`))
	req = req.WithContext(WithWritePolicy(req.Context(), logdata.Tenant{}, map[string]string{"app": "forced"}))
	w = httptest.NewRecorder()
	h.mux.ServeHTTP(w, req)
	if w.Code != 400 || len(h.rows) != 0 {
		t.Fatalf("forced fields: HTTP %d, stored %d", w.Code, len(h.rows))
	}
}
