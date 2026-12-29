package ingest

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

const jetstreamInsert = "/insert/jsonline?_time_field=time_us&_stream_fields=kind,commit.collection,commit.operation"

// Split the existing canonical generator's output before starting the timer.
// A benchmark operation consumes the entire file, including the last batch.
func jetstreamRequests(t testing.TB) ([][]byte, int) {
	t.Helper()
	name := os.Getenv("OPEN_VLOGS_BENCH_JETSTREAM")
	if name == "" {
		t.Skip("set OPEN_VLOGS_BENCH_JETSTREAM to a canonical Jetstream JSONL fixture")
	}
	data, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	var bodies [][]byte
	count, begin, end := 0, 0, 0
	for line := range bytes.Lines(data) {
		count++
		end += len(line)
		if count%512 == 0 || end == len(data) {
			bodies = append(bodies, data[begin:end])
			begin = end
		}
	}
	if count == 0 {
		t.Fatal("empty Jetstream fixture")
	}
	return bodies, count
}

func BenchmarkJSONLineArrays(b *testing.B) {
	for _, kind := range []string{
		"Jetstream", "Languages", "Scalars", "Normalized", "Escaped", "NestedFallback",
		"Plain1000", "ObjectFirst", "ObjectMiddle", "ObjectLast",
	} {
		b.Run(kind, func(b *testing.B) {
			target := jetstreamInsert
			n := 512
			var bodies [][]byte
			if kind == "Jetstream" {
				bodies, n = jetstreamRequests(b)
			} else {
				value := map[string]string{
					"Languages":      `"langs":["en"]`,
					"Scalars":        `"codes":[200,-0,1.23e-08,true,false,null,"東京","🙂"],"tags":["x","y"],"empty":[]`,
					"Normalized":     `"codes":[ 200, -0, 1.230e-08, true, false, null, "\u6771京", "<&>" ],"tags":[ "x", "y" ]`,
					"Escaped":        `"message":"recorded \"quoted\" data\non tab\t\u2603","path":"a\\b"`,
					"NestedFallback": `"tags":["info",{"key":"text","rank":17}]`,
				}[kind]
				if kind == "Escaped" {
					target += "&_msg_field=commit.record.message"
				}
				// Compare one array of objects per thousand rows with the same
				// batch without arrays. Position matters if parsing falls back
				// to maps for the rest of a request.
				at, rareObject := map[string]int{
					"Plain1000": -1, "ObjectFirst": 0, "ObjectMiddle": 500, "ObjectLast": 999,
				}[kind]
				if rareObject {
					n = 1000
					value = `"status":200`
				}
				var buf strings.Builder
				for i := range n {
					fields := value
					if rareObject && i == at {
						fields += `,"items":[{"key":"text","rank":17}]`
					}
					fmt.Fprintf(&buf, `{"kind":"commit","time_us":%d,"commit":{"operation":"create","collection":"post","rkey":"key-%d","record":{%s}}}`+"\n",
						int64(1704153600000123)+int64(i)*1000, i, fields)
				}
				bodies = [][]byte{[]byte(buf.String())}
			}
			var regular, packed int64
			tenant := logdata.Tenant{Account: 71, Project: 9}
			s := &Server{
				Write: func(_ context.Context, t logdata.Tenant, rows []logdata.Row) error {
					if t != tenant {
						b.Fatal("wrong tenant")
					}
					regular += int64(len(rows))
					return nil
				},
				WritePacked: func(_ context.Context, t logdata.Tenant, p *logdata.PackedRows) error {
					if t != tenant {
						b.Fatal("wrong packed tenant")
					}
					packed += int64(len(p.Rows))
					return nil
				},
			}
			mux := http.NewServeMux()
			s.RegisterJSON(mux)
			var size int64
			for _, body := range bodies {
				size += int64(len(body))
			}
			b.SetBytes(size)
			b.ReportAllocs()
			for b.Loop() {
				for _, body := range bodies {
					r := httptest.NewRequestWithContext(b.Context(), http.MethodPost, target, bytes.NewReader(body))
					tenant.SetHeaders(r.Header)
					w := httptest.NewRecorder()
					mux.ServeHTTP(w, r)
					if w.Code != http.StatusOK {
						b.Fatalf("HTTP %d: %s", w.Code, w.Body.String())
					}
				}
			}
			got := regular + packed
			if got != int64(n)*int64(b.N) || s.Metrics()["jsonline"].Invalid != 0 {
				b.Fatalf("got %d events, want %d", got, n*b.N)
			}
			b.ReportMetric(float64(packed)/float64(got)*100, "packed%")
			b.ReportMetric(float64(got)/b.Elapsed().Seconds(), "rows/s")
		})
	}
}
