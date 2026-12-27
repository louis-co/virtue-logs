package ingest

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// Both sinks consume the handler's output without materializing another copy.
// These numbers isolate the HTTP receiver, excluding storage and durability.
func BenchmarkJSONLinePacked(b *testing.B) {
	for _, kind := range []string{"Service", "Sparse", "Wide", "WidePlus", "Aliases", "Policy", "Pair", "Single"} {
		b.Run(kind, func(b *testing.B) {
			n := 1000
			if kind == "Pair" {
				n = 2
			} else if kind == "Single" {
				n = 1
			}
			body := jsonWorkload(kind, n)
			target := "/insert/jsonline?_stream_fields=service,region"
			tenant := logdata.Tenant{Account: 28, Project: 4}
			ctx := b.Context()
			switch kind {
			case "Aliases":
				body = bytes.ReplaceAll(body, []byte(`"_msg":`), []byte(`"message":`))
				body = bytes.ReplaceAll(body, []byte(`"_time":`), []byte(`"@timestamp":`))
				target += "&_msg_field=message&_time_field=%40timestamp"
			case "Policy":
				target += "&ignore_fields=user_id&decolorize_fields=_msg&extra_fields=stage=canary"
				ctx = WithWritePolicy(ctx, tenant, map[string]string{"stage": "prod"})
			}
			for _, mode := range []string{"Rows", "Packed"} {
				b.Run(mode, func(b *testing.B) {
					var rowCount, packedCount int64
					s := &Server{Now: func() time.Time { return time.Unix(1798200000, 0) }}
					s.Write = func(_ context.Context, t logdata.Tenant, rows []logdata.Row) error {
						if tenant != t {
							b.Fatal("wrong tenant")
						}
						rowCount += int64(len(rows))
						return nil
					}
					if mode == "Packed" {
						s.WritePacked = func(_ context.Context, t logdata.Tenant, p *logdata.PackedRows) error {
							if tenant != t {
								b.Fatal("wrong tenant")
							}
							packedCount += int64(len(p.Rows))
							return nil
						}
					}
					mux := http.NewServeMux()
					s.RegisterJSON(mux)
					b.ReportAllocs()
					b.SetBytes(int64(len(body)))
					for b.Loop() {
						r := httptest.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
						tenant.SetHeaders(r.Header)
						w := httptest.NewRecorder()
						mux.ServeHTTP(w, r)
						if w.Code != http.StatusOK {
							b.Fatalf("HTTP %d: %s", w.Code, w.Body.String())
						}
					}
					received := rowCount + packedCount
					usePacked := mode == "Packed" && kind != "Policy" && n != 1
					if received != int64(b.N)*int64(n) || (packedCount == received) != usePacked {
						b.Fatalf("unexpected writes, rows %d packed %d", rowCount, packedCount)
					}
					b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(received), "ns/row")
					b.ReportMetric(float64(received)/b.Elapsed().Seconds(), "rows/s")
				})
			}
		})
	}
}
