package predicate

import (
	"fmt"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/ql"
)

// Each iteration is one pass over prebuilt _stream values via the same Accept
// callback used by column scans. Keep all expected matches independent of the
// stream parser. The row matcher is checked against the same fixtures in tests.
type streamFixture struct {
	name, query string
	sample      func(i int) (stream string, match bool)
}

func selectorFixtures() []streamFixture {
	web := func(i int) (ad, counter int) {
		j := i * 137 % 384
		return j % 6, 20 + j/6
	}
	jet := func(i int, unique bool) (stream, collection, operation string) {
		collection = [...]string{"feed.post", "feed.repost", "feed.like", "graph.follow", "graph.block"}[i%5]
		operation = [...]string{"create", "update", "delete"}[i/5%3]
		var suffix string
		if unique {
			suffix = fmt.Sprintf(`,repo="did:plc:%08x"`, i)
		}
		stream = fmt.Sprintf(`{commit.collection="app.bsky.%s",commit.operation="%s",kind="commit"%s}`, collection, operation, suffix)
		return
	}
	const feed = `{kind=commit,commit.operation=create,commit.collection=~"app\\.bsky\\.feed\\.(post|repost|like)"}`
	const posts = `{kind=commit,commit.operation=create,commit.collection=app.bsky.feed.post}`
	return []streamFixture{
		{"WebNegative", `{AdvEngineID!=0}`, func(i int) (string, bool) {
			ad, c := web(i)
			return fmt.Sprintf(`{AdvEngineID="%d",CounterID="%d"}`, ad, c), ad != 0
		}},
		{"WebOr", `{CounterID=~"[23].",AdvEngineID in(1,2) or AdvEngineID=5,CounterID!=23}`, func(i int) (string, bool) {
			ad, c := web(i)
			return fmt.Sprintf(`{AdvEngineID="%d",CounterID="%d"}`, ad, c), c < 40 && (ad == 1 || ad == 2) || ad == 5 && c != 23
		}},
		{"JetReused", feed, func(i int) (string, bool) {
			s, c, op := jet(i, false)
			return s, op == "create" && strings.HasPrefix(c, "feed.")
		}},
		{"JetDistinctExact", posts, func(i int) (string, bool) {
			s, c, op := jet(i, true)
			return s, op == "create" && c == "feed.post"
		}},
		{"JetDistinctRegexp", feed, func(i int) (string, bool) {
			s, c, op := jet(i, true)
			return s, op == "create" && strings.HasPrefix(c, "feed.")
		}},
		{"MissingAndNegative", `{region="",app!~"billing|checkout"}`, func(i int) (string, bool) {
			app := [...]string{"billing", "checkout", "router", "app"}[i%4]
			return fmt.Sprintf(`{app="%s",pod="host-%d"}`, app, i), i%4 >= 2
		}},
		{"Escaped", `{app="a\"b"}`, func(i int) (string, bool) {
			app := [...]string{`a"b`, `a\b`}[i%2]
			return fmt.Sprintf(`{app=%q,pod="host-%d"}`, app, i), i%2 == 0
		}},
	}
}

func BenchmarkStreamSelectors(b *testing.B) {
	benchmarkStreamSelectors(b, false)
}

func BenchmarkStreamFirstPass(b *testing.B) {
	benchmarkStreamSelectors(b, true)
}

func benchmarkStreamSelectors(b *testing.B, first bool) {
	for _, tc := range selectorFixtures() {
		b.Run(tc.name, func(b *testing.B) {
			const n = 4096
			data := make([]string, n)
			want := 0
			for i := range data {
				s, ok := tc.sample(i)
				data[i] = s
				if ok {
					want++
				}
			}
			accept := mustCompile(b, tc.query, ql.Env{}).ScanTests[0].Accept
			b.ReportAllocs()
			for b.Loop() {
				if first {
					accept = mustCompile(b, tc.query, ql.Env{}).ScanTests[0].Accept
				}
				got := 0
				for _, s := range data {
					if accept(s) {
						got++
					}
				}
				if got != want {
					b.Fatalf("%d matches, want %d", got, want)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/(float64(b.N)*n), "ns/stream")
		})
	}
}
