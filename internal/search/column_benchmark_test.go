package search

import (
	"math/rand/v2"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
)

// Representative of tests/performance/run.py, generated in Go so the
// microbenchmark needs neither a server process nor an external data file.
// The seed and loop order are fixed. This is a different PRNG from Python.
func benchColumnData(t testing.TB, kind string, n int, cacheBytes int64) *store.DB {
	t.Helper()
	db, err := store.Open(t.TempDir(), store.Options{Now: func() time.Time { return fixed }, DisableBackground: true, CacheBytes: cacheBytes, CacheMisses: 1, HotBytes: 8 << 20})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	services := []string{"checkout", "payments", "identity", "gateway", "inventory", "worker", "search", "delivery"}
	regions := []string{"us-east", "us-west", "eu-central", "ap-southeast"}
	rng := rand.New(rand.NewPCG(61983, 102043))
	for start := 0; start < n; start += 1024 {
		batch := make([]logdata.Row, min(1024, n-start))
		for j := range batch {
			i := start + j
			x := int(rng.Uint32())
			ts := fixed.Add(time.Duration(i-n) * time.Millisecond).UnixNano()
			service, region := services[x%len(services)], regions[(x>>8)%len(regions)]
			stream := `{region="` + region + `",service="` + service + `"}`
			user := strconv.Itoa((x / 17) % 50000)
			status, level, message := "200", "info", "request from "+user
			if i%37 == 0 {
				status, level, message = "500", "error", "upstream deadline exceeded"
			} else if i%23 == 0 {
				status, level = "429", "warn"
			}
			f := map[string]string{
				"_msg": message, "_stream": stream, "_stream_id": logdata.StreamID(customer, stream), "_time": logdata.FormatTime(ts),
				"seq": strconv.Itoa(i), "service": service, "region": region, "level": level, "status": status,
				"user_id": user, "duration_ms": strconv.Itoa(8 + (x>>13)%800), "trace_id": strconv.FormatUint(rng.Uint64(), 16) + strconv.Itoa(i),
			}
			switch kind {
			case "wide":
				for j := range 48 {
					f["attributes.dimension_"+strconv.Itoa(j)] = strconv.Itoa((x + j) % (31 + j))
				}
				f["optional_"+strconv.Itoa(i%101)] = user
				f["request.path"], f["request.agent"] = "/orders/"+user, "test-"+strconv.Itoa(x%7)
			case "sparse":
				f["key_"+strconv.Itoa(i%200)] = user
				if level == "error" {
					f["exception.type"], f["exception.retry"] = "UpstreamTimeout", "true"
				}
			}
			batch[j] = logdata.Row{Time: ts, Fields: f}
		}
		rng.Shuffle(len(batch), func(i, j int) { batch[i], batch[j] = batch[j], batch[i] })
		if err := db.Write(t.Context(), customer, batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	return db
}

func BenchmarkColumnQueries(b *testing.B) {
	const n = 32768
	for _, kind := range []string{"service", "wide", "sparse"} {
		b.Run(kind, func(b *testing.B) {
			db := benchColumnData(b, kind, n, 32<<20)
			for _, tc := range []struct{ name, query string }{
				{"filter", "service:=payments level:=error | stats count() as n"},
				{"group", "* | stats by (service) count() as n, sum(duration_ms) as total_ms"},
				{"combined", "level:=error | stats by (region) count() as n, sum(duration_ms) as total_ms"},
				{"group_count", "* | stats by (level) count() as n"},
				{"compact_text", "duration_ms:=537 | stats count() as n"},
				{"row_values", "user_id:=345 | stats count() as n"},
				{"all", "* | stats count() as n"},
			} {
				b.Run(tc.name, func(b *testing.B) {
					req := Request{Tenant: customer, Query: tc.query, Now: fixed}
					run := func(src Source) any {
						p, err := Compile(b.Context(), src, req)
						if err != nil {
							b.Fatal(err)
						}
						result, err := p.Collect()
						if err != nil {
							b.Fatal(err)
						}
						return result
					}
					want := run(originalRows{db})
					for range 3 {
						if got := run(db); !reflect.DeepEqual(got, want) {
							b.Fatalf("%q: got %v, want %v", tc.query, got, want)
						}
					}
					b.ReportAllocs()
					var got any
					for b.Loop() {
						got = run(db)
					}
					if !reflect.DeepEqual(got, want) {
						b.Fatal("changed result")
					}
					b.ReportMetric(n, "rows/op")
					b.ReportMetric(float64(db.CacheStats().Bytes), "cache-B")
				})
			}
		})
	}
}

// Exercise full text reads of an integer column. Above, the compact_text
// query also checks filtering and projection. A negative cache size disables
// caching, forcing the decoder and bounds checks on every iteration.
func BenchmarkColumnTextReads(b *testing.B) {
	const n = 32768
	for _, cached := range []bool{true, false} {
		name := "uncached"
		if cached {
			name = "cached"
		}
		b.Run(name, func(b *testing.B) {
			cache := int64(-1)
			if cached {
				cache = 32 << 20
			}
			db := benchColumnData(b, "service", n, cache)
			read := func() int {
				total := 0
				err := db.ScanBlocks(b.Context(), customer, store.ScanOptions{}, func(block *store.ColumnBlock) error {
					selected, err := block.SelectTime(0, 0)
					if err != nil {
						return err
					}
					v, err := block.Column("duration_ms")
					if err != nil {
						return err
					}
					for i := range selected.Len() {
						total += len(v.At(i))
					}
					return nil
				})
				if err != nil {
					b.Fatal(err)
				}
				return total
			}
			want := read()
			if want < n {
				b.Fatal("missing values")
			}
			b.ReportAllocs()
			total := 0
			for b.Loop() {
				total = read()
			}
			if total != want {
				b.Fatal("changed text")
			}
			b.ReportMetric(float64(db.CacheStats().Bytes), "cache-B")
		})
	}
}
