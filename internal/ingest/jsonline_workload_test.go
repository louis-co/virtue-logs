package ingest

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// Mirror the service, sparse and wide shapes from tests/performance/run.py.
// The generator runs outside the timed region. Each request has shuffled
// millisecond timestamps, mixed templates, distinct traces and 32 streams.
func jsonWorkload(kind string, count int) []byte {
	services := [...]string{"checkout", "payments", "identity", "gateway", "inventory", "worker", "search", "delivery"}
	regions := [...]string{"us-east", "us-west", "eu-central", "ap-southeast"}
	messages := [...]string{
		"GET /orders/%d HTTP/1.1 200",
		"Reserved item %d from local inventory",
		"Token refreshed for session %d",
		"Payment authorization completed for order %d",
		"Route matched /accounts/%d/profile",
		"Job %d finished in batch worker",
	}
	rng := rand.New(rand.NewPCG(20261225, 1))
	var buf bytes.Buffer
	for _, i := range rng.Perm(count) {
		x := int(rng.Uint32() >> 1)
		user := x / 17 % 50000
		service, region := services[x%len(services)], regions[(x>>8)%len(regions)]
		status, level := 200, "info"
		msg := fmt.Sprintf(messages[(x>>20)%len(messages)], user)
		if i%37 == 0 {
			status, level = 500, "error"
			msg = fmt.Sprintf("upstream deadline exceeded on attempt %d", i%4+1)
		} else if i%23 == 0 {
			status, level = 429, "warn"
		}
		fmt.Fprintf(&buf, `{"_time":%d,"_msg":%q,"seq":%d,"service":%q,"region":%q,"level":%q,"status":%d,"user_id":%d,"duration_ms":%d,"trace_id":"%016x%016x"`,
			int64(1798200000000000000)+int64(i)*1e6, msg, i, service, region, level, status, user, 8+(x>>13)%800, rng.Uint64(), i)
		switch kind {
		case "Sparse":
			fmt.Fprintf(&buf, `,"key_%03d":%d`, i%200, user)
			if status == 500 {
				buf.WriteString(`,"exception":{"type":"UpstreamTimeout","retry":true}`)
			}
		case "Wide", "WidePlus":
			buf.WriteString(`,"attributes":{`)
			dims := 48
			if kind == "WidePlus" {
				dims = 96
			}
			for j := range dims {
				if j != 0 {
					buf.WriteByte(',')
				}
				fmt.Fprintf(&buf, `"dimension_%d":%d`, j, (x+j)%(31+j))
			}
			fmt.Fprintf(&buf, `},"optional_%d":%d,"request":{"path":"/orders/%d","agent":"test-%d"}`, i%101, user, user, x%7)
		}
		buf.WriteString("}\n")
	}
	return buf.Bytes()
}

func BenchmarkJSONLineWorkloads(b *testing.B) {
	const count = 1000
	for _, kind := range []string{"Service", "Sparse", "Wide", "WidePlus", "Policy"} {
		b.Run(kind, func(b *testing.B) {
			body := jsonWorkload(kind, count)
			target := "/insert/jsonline?_stream_fields=service,region"
			var received int64
			tenant := logdata.Tenant{Account: 28, Project: 4}
			srv := &Server{
				Now: func() time.Time { return time.Unix(1798200000, 0) },
				Write: func(_ context.Context, got logdata.Tenant, rows []logdata.Row) error {
					if got != tenant {
						b.Fatal("wrong tenant")
					}
					received += int64(len(rows))
					return nil
				},
			}
			mux := http.NewServeMux()
			srv.RegisterJSON(mux)
			ctx := b.Context()
			if kind == "Policy" {
				target += "&ignore_fields=user_id&decolorize_fields=_msg&extra_fields=stage=canary"
				ctx = WithWritePolicy(ctx, tenant, map[string]string{"stage": "prod"})
			}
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
			if received != int64(b.N)*count {
				b.Fatalf("got %d rows, want %d", received, b.N*count)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(received), "ns/row")
			b.ReportMetric(float64(received)/b.Elapsed().Seconds(), "rows/s")
		})
	}
}
