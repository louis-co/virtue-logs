package search

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// Exercise the HTTP handler without a network or client scheduler. Real
// latency comparisons use tests/performance/run.py on separate processes.
func BenchmarkLogHTTP(b *testing.B) {
	for _, kind := range []string{"service", "sparse", "wide"} {
		b.Run(kind, func(b *testing.B) {
			db := benchColumnData(b, kind, 32768, 32<<20)
			build := func(src Source) *http.ServeMux {
				mux := http.NewServeMux()
				srv := &Server{Source: src, Now: func() time.Time { return fixed }}
				srv.Register(mux)
				return mux
			}
			columns, reference := build(db), build(originalRows{db})
			at := func(d time.Duration) string { return logdata.FormatTime(fixed.Add(-d).UnixNano()) }
			for _, tc := range []struct {
				name, api string
				args      url.Values
			}{
				{"count", "query", url.Values{"query": {"* | stats count() as n"}}},
				{"filter", "query", url.Values{"query": {"service:=payments level:=error | stats count() as n"}}},
				{"group", "query", url.Values{"query": {"* | stats by (service) count() as n, sum(duration_ms) as total_ms"}}},
				{"time_slice", "query", url.Values{"query": {"* | stats count() as n"}, "start": {at(11 * time.Second)}, "end": {at(9 * time.Second)}}},
				{"hits", "hits", url.Values{"query": {"*"}, "step": {"10s"}, "field": {"level"}, "start": {at(33 * time.Second)}, "end": {at(0)}}},
				{"filtered_hits", "hits", url.Values{"query": {"service:=payments"}, "step": {"3s"}, "field": {"level"}, "start": {at(33 * time.Second)}, "end": {at(0)}}},
				{"latest_100", "query", url.Values{"query": {"*"}, "limit": {"100"}}},
			} {
				b.Run(tc.name, func(b *testing.B) {
					args := tc.args.Encode()
					run := func(mux *http.ServeMux) []byte {
						r := httptest.NewRequest(http.MethodPost, "/select/logsql/"+tc.api, strings.NewReader(args))
						customer.SetHeaders(r.Header)
						r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
						w := httptest.NewRecorder()
						mux.ServeHTTP(w, r)
						if w.Code != 200 || w.Header().Get("VL-Partial-Response") != "false" || w.Header().Get("X-Open-VLogs-Error") != "" {
							b.Fatalf("%d: %.300s", w.Code, w.Body.Bytes())
						}
						return w.Body.Bytes()
					}
					want := run(reference)
					if got := run(columns); !bytes.Equal(got, want) {
						b.Fatalf("response mismatch: %.500s vs %.500s", got, want)
					}
					b.ReportAllocs()
					var got []byte
					for b.Loop() {
						got = run(columns)
					}
					if !bytes.Equal(got, want) {
						b.Fatal("response changed")
					}
				})
			}
		})
	}
}
