package search

import (
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

const (
	feedCreates    = `{kind=commit,commit.operation=create,commit.collection=~"app\\.bsky\\.feed\\.(post|repost|like)"}`
	postCreates    = `{kind=commit,commit.operation=create,commit.collection=app.bsky.feed.post}`
	hourlyPipeline = feedCreates + " | math floor(_time/1h)%24 hour | by (commit.collection, hour) count() n | sort (hour, commit.collection)"
	spanPipeline   = postCreates + " | by (did) min(_time) tmin, max(_time) tmax | math round((tmax-tmin)/1e6) span_ms | keep did, span_ms | first 3 (span_ms desc, did)"
)

// Model the collection and operation skew of tests/performance/canonical.
// Rows have fixed microsecond offsets and deterministic synthetic authors.
// Use the Go PCG stream, independent of the Python generator's random state.
func timePipelineData(t testing.TB, n int, cache int64) *store.DB {
	t.Helper()
	db, err := store.Open(t.TempDir(), store.Options{Now: func() time.Time { return fixed }, DisableBackground: true, CacheBytes: cache, CacheMisses: 1, HotBytes: 8 << 20})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	rng := rand.New(rand.NewPCG(4071, 3017))
	start := fixed.Truncate(24 * time.Hour).Add(-24 * time.Hour).UnixNano()
	kinds := []string{"feed.post", "feed.post", "feed.post", "feed.like", "feed.like", "feed.like", "feed.repost", "graph.follow", "graph.block"}
	ops := []string{"create", "create", "create", "create", "create", "create", "create", "create", "delete", "update"}
	for at := 0; at < n; at += 1024 {
		batch := make([]ql.Row, min(n-at, 1024))
		for j := range batch {
			i := at + j
			ns := start + int64(i)*86400000/int64(n)*1e6 + 123e3
			collection := "app.bsky." + kinds[rng.IntN(len(kinds))]
			op := ops[rng.IntN(len(ops))]
			did := fmt.Sprintf("did:plc:%024x", rng.IntN(max(10, n/12)))
			stream := fmt.Sprintf(`{commit.collection="%s",commit.operation="%s",kind="commit"}`, collection, op)
			batch[j] = ql.Row{Time: ns, Fields: map[string]string{
				"_time": logdata.FormatTime(ns), "_msg": "synthetic event", "_stream": stream, "_stream_id": logdata.StreamID(customer, stream),
				"kind": "commit", "commit.collection": collection, "commit.operation": op, "did": did,
				"commit.rev": fmt.Sprintf("rev%010x", i),
			}}
		}
		if err := db.Write(t.Context(), customer, batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	return db
}

func BenchmarkTimePipelines(b *testing.B) {
	const n = 12288
	db := timePipelineData(b, n, 32<<20)
	for _, tc := range []struct{ name, q string }{
		{"hourly", hourlyPipeline},
		{"activity", spanPipeline},
		{"filtered", feedCreates + " | stats count() n"},
		{"time_groups", postCreates + " | by (did) min(_time) tmin, max(_time) tmax"},
		{"single_group", "* | by (absent) min(_time) lo, max(_time) hi | math (hi-lo)/1s elapsed | fields absent,elapsed | first 5 (elapsed desc,absent)"},
		{"few_groups", "* | by (commit.collection) min(_time) lo, max(_time) hi | math (hi-lo)/1s elapsed | fields commit.collection,elapsed | first 5 (elapsed desc,commit.collection)"},
		{"arithmetic", feedCreates + " | math floor(_time/45m) bucket | by (bucket) count() n"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			req := Request{Tenant: customer, Query: tc.q, Now: fixed}
			run := func(src Source) ql.Result {
				p, err := Compile(b.Context(), src, req)
				if err != nil {
					b.Fatal(err)
				}
				got, err := p.Collect()
				if err != nil {
					b.Fatal(err)
				}
				return got
			}
			want := run(originalRows{db})
			if got := run(db); len(got.Rows) == 0 || !reflect.DeepEqual(got, want) {
				b.Fatalf("warmup differs from row pipeline for %q", tc.q)
			}
			b.ReportAllocs()
			var got ql.Result
			for b.Loop() {
				got = run(db)
			}
			if !reflect.DeepEqual(got, want) {
				b.Fatal("result changed")
			}
			b.ReportMetric(n, "rows/op")
		})
	}
}
