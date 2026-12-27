package ingest

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// Keep a moving timestamp and trace ID so a benchmark cannot reuse whole rows.
// The sink only counts rows, isolating transport and mapping from disk speed.
func BenchmarkJSONLines(b *testing.B) {
	for _, tc := range []struct {
		name          string
		rows, streams int
		nested        bool
	}{
		{"Flat", 256, 4, false},
		{"Nested", 256, 4, true},
		{"ManyStreams", 256, 256, false},
		{"NoStream", 256, 0, false},
		{"Single", 1, 1, false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var body bytes.Buffer
			target := "/insert/jsonline?_msg_field=message&_time_field=ts"
			if tc.streams > 0 {
				target += "&_stream_fields=zone,service,node"
			}
			for i := range tc.rows {
				fmt.Fprintf(&body, `{"ts":"2026-12-25T12:34:56.%09dZ","service":"gateway","zone":"eu-west","node":"node-%d","level":"info","message":"request completed","trace":"5deef2b1c4%06x",`, i*1000, i%max(1, tc.streams), i)
				if tc.nested {
					body.WriteString(`"http":{"status":200,"method":"GET","request":{"headers":{"bytes":123}}},"network":{"ip":"198.51.100.24"}`)
				} else {
					body.WriteString(`"status":200,"method":"GET","bytes":123,"client":"198.51.100.24"`)
				}
				body.WriteString(`,"cache":true,"elapsed":0.00012}` + "\n")
			}
			rows := 0
			s := &Server{
				Now: func() time.Time { return time.Unix(1798200000, 0) },
				Write: func(_ context.Context, _ logdata.Tenant, data []logdata.Row) error {
					rows += len(data)
					return nil
				},
			}
			mux := http.NewServeMux()
			s.RegisterJSON(mux)
			b.SetBytes(int64(body.Len()))
			b.ReportAllocs()
			for b.Loop() {
				r := httptest.NewRequest(http.MethodPost, target, bytes.NewReader(body.Bytes()))
				w := httptest.NewRecorder()
				mux.ServeHTTP(w, r)
				if w.Code != http.StatusOK {
					b.Fatalf("status %d: %s", w.Code, w.Body.String())
				}
			}
			if rows != b.N*tc.rows {
				b.Fatalf("got %d rows, want %d", rows, b.N*tc.rows)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(rows), "ns/row")
			b.ReportMetric(float64(rows)/b.Elapsed().Seconds(), "rows/s")
		})
	}
}
