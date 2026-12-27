package benchserver

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRejectInvalidSuccess(t *testing.T) {
	for _, tc := range []struct {
		name          string
		header, value string
		trailer       bool
		status        int
		ok            bool
	}{
		{"complete", "VL-Partial-Response", "false", false, 200, true},
		{"legacy", "", "", false, 200, true},
		{"no content", "", "", false, 204, true},
		{"partial", "VL-Partial-Response", "true", false, 200, false},
		{"unknown", "VL-Partial-Response", "unknown", false, 200, false},
		{"skipped", "X-Open-VLogs-Skipped", "1", false, 200, false},
		{"late error", "X-Open-VLogs-Error", "test", true, 200, false},
		{"busy", "", "", false, 503, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !strings.HasPrefix(r.Header.Get("Content-Type"), "application/x-ndjson") || r.Header.Get("AccountID") != "28" || r.Header.Get("ProjectID") != "4" {
					t.Error("missing input format or tenant")
				}
				switch {
				case tc.trailer:
					w.Header().Add("Trailer", tc.header)
				case tc.header != "":
					w.Header().Set(tc.header, tc.value)
				}
				w.WriteHeader(tc.status)
				if tc.status != 204 {
					_, _ = io.WriteString(w, "partial source")
				}
				if tc.trailer {
					w.Header().Set(tc.header, tc.value)
				}
			}))
			defer mock.Close()
			s := Server{Base: mock.URL, Client: mock.Client()}
			code, _, err := s.Call(t.Context(), "/insert/jsonline?test=1", []byte("{}\n"))
			if (err == nil) != tc.ok || code != tc.status {
				t.Fatal(code, err)
			}
		})
	}
}

func TestReferenceVersion(t *testing.T) {
	for _, version := range []string{"1.56.0-0", "1.57.0-0", "1.57.0-1", "1.55.0-0", "1.56.0-00", "1.570.0-0"} {
		v := "victoria-logs-date-tags-v" + version + "-g0e5f012"
		if referenceVersion.MatchString(v) != (version == "1.56.0-0" || version == "1.57.0-0") {
			t.Error(v)
		}
	}
}
