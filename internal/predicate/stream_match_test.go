package predicate

import (
	"fmt"
	"hash/maphash"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
)

func TestStreamSelectorFixtures(t *testing.T) {
	for _, tc := range selectorFixtures() {
		t.Run(tc.name, func(t *testing.T) {
			f := mustCompile(t, tc.query, ql.Env{})
			if !slices.Equal(f.Fields, []string{"_stream"}) || len(f.ScanTests) != 1 || f.ScanTests[0].Field != "_stream" || len(f.Hints) > 0 || f.ScanTests[0].Literal != "" {
				t.Fatal("unsafe stream projection or pruning")
			}
			// Every ordinary field can carry a value unrelated to its
			// stream label, including fields explicitly present in a query.
			r := ql.Row{Fields: map[string]string{
				"kind": "other", "commit.collection": "app.bsky.feed.post", "commit.operation": "create",
				"AdvEngineID": "0", "CounterID": "23", "app": "billing", "region": "west",
			}}
			for i := range 4096 {
				s, want := tc.sample(i)
				r.Fields["_stream"] = s
				if f.Match(r) != want || f.ScanTests[0].Accept(s) != want {
					t.Fatalf("%s on %s, want %v", tc.query, s, want)
				}
			}
		})
	}
}

type labelExpectation struct {
	query string
	match func(map[string]string) bool
}

func labelExpectations() []labelExpectation {
	return []labelExpectation{
		{`{app="api"}`, func(m map[string]string) bool { return m["app"] == "api" }},
		{`{app!=api}`, func(m map[string]string) bool { return m["app"] != "api" }},
		{`{app=~"api|api-v2",zone!~"west|east"}`, func(m map[string]string) bool {
			return (m["app"] == "api" || m["app"] == "api-v2") && m["zone"] != "west" && m["zone"] != "east"
		}},
		{`_stream:{zone=east,app in(api,web) or app=worker,zone not_in(east,west)}`, func(m map[string]string) bool {
			return (m["app"] == "api" || m["app"] == "web") && m["zone"] == "east" || m["app"] == "worker" && m["zone"] != "east" && m["zone"] != "west"
		}},
		{`{app=api,app!=api or zone=""}`, func(m map[string]string) bool { return m["zone"] == "" }},
		{`{app=~"api.*",app!=api,zone!=""}`, func(m map[string]string) bool {
			return strings.HasPrefix(m["app"], "api") && !strings.Contains(m["app"], "\n") && m["app"] != "api" && m["zone"] != ""
		}},
		{`{app="a\"b" or app="a\\b" or app="東京"}`, func(m map[string]string) bool {
			return m["app"] == `a"b` || m["app"] == `a\b` || m["app"] == "東京"
		}},
	}
}

// Reuse one dataset both locally and, when configured, on the isolated HTTP
// reference server. None of the malformed cases below are sent to a peer.
func TestStreamSelectorReference(t *testing.T) {
	c := reference{Queries: map[string]string{}}
	for i := range 512 {
		app := [...]string{"api", "api-v2", "web", "worker", "東京", `a"b`, `a\b`, "app"}[i%8]
		r := map[string]string{"id": fmt.Sprintf("%04d", i), "app": app}
		switch i / 8 % 8 {
		case 0:
		case 1:
			r["zone"] = "east"
		case 2:
			r["zone"] = "west"
		default:
			r["zone"] = fmt.Sprintf("zone-%04d", i)
		}
		c.Rows = append(c.Rows, r)
	}
	for _, tc := range labelExpectations() {
		f := mustCompile(t, tc.query, ql.Env{})
		var ids strings.Builder
		for _, r := range c.Rows {
			s := logdata.Stream(r, []string{"zone", "app"})
			want := tc.match(r)
			if got := f.ScanTests[0].Accept(s); got != want {
				t.Fatalf("%s on %s got %v, want %v", tc.query, s, got, want)
			}
			if want {
				ids.WriteString(r["id"])
			}
		}
		c.Queries[tc.query] = ids.String()
	}
	t.Run("live", func(t *testing.T) { checkOracle(t, c) })
}

func streamSyntaxCases() []string {
	return []string{
		"", "{}", " { } ", `{app="api"}`, `{app="",zone=""}`, `{app="api-v2",zone="west"}`,
		`{zone="west",app="api"}`, `{"app" = "api" , "zone"="west"}`, `{app="api", app="web"}`,
		`{a="1",app="api",app.extra="x",zone="east"}`, `{app="api",z="1",z="1"}`,
		`{a="api",b="x",z="1"}`, `{app="\x61pi",zone="w\u0065st"}`, `{app="東京",zone="🌏"}`,
		`{"x,y"="1",app="a\"b",zone="="}`, `{app="a\\b",zone="1"}`, `{app="api",λ="2"}`,
		`{app="api",}`, `{app="api",nope}`, `{app="api",z="1",x=""}`, `{app="api",x=1}`,
		`{app="api",zone="unterminated}`, `{app="api",zone="\q"}`, `{app="api"junk}`, `{app="api","app"="api"}`,
		`{="x"}`, `{a="1",app="api",zone=""ok""}`, `{a="1",app="api",z="x"}junk`,
		"{app=\"api\",zone=\"\xff\"}", "{app=\"api\",zone=\"\n\"}", `{app="api",zone="` + strings.Repeat("x", 4096) + `"}`,
	}
}

func TestStreamSelectorParserParity(t *testing.T) {
	cases := append(labelExpectations(),
		labelExpectation{`{"x,y"=1}`, func(m map[string]string) bool { return m["x,y"] == "1" }},
		labelExpectation{`{"λ"=2}`, func(m map[string]string) bool { return m["λ"] == "2" }},
		labelExpectation{`{a=1,b!=2,c="",d="",e="",f="",g="",h="",app=api}`, func(m map[string]string) bool {
			return m["a"] == "1" && m["b"] != "2" && m["c"]+m["d"]+m["e"]+m["f"]+m["g"]+m["h"] == "" && m["app"] == "api"
		}},
	)
	for _, tc := range cases {
		for _, maxBytes := range []int64{0, 1 << 20} {
			f := mustCompile(t, tc.query, ql.Env{MaxBytes: maxBytes})
			for _, s := range streamSyntaxCases() {
				labels, err := logdata.ParseStream(s)
				want := err == nil && tc.match(labels)
				r := ql.Row{Fields: map[string]string{"_stream": s, "app": "api", "zone": "west"}}
				if f.Match(r) != want || f.ScanTests[0].Accept(s) != want {
					t.Fatalf("%s on %q, want %v (ParseStream error %v)", tc.query, s, want, err)
				}
			}
		}
	}
}

func TestStreamMemoLimitsAndCollision(t *testing.T) {
	newMatcher := func(budget int64) *streamMatcher {
		return newStreamMatcher([][]labelMatch{{{key: "app", test: func(v string) bool { return v == "api" }}}}, budget)
	}
	small := newMatcher(128)
	if len(small.memo) != 0 || !small.accept(`{app="api"}`) {
		t.Fatal("tiny budgets must still match without a cache")
	}
	m := newMatcher(8 << 10)
	s := `{app="api"}`
	h := maphash.String(m.seed, s)
	// Simulate an exact hash collision, including the fingerprint.
	m.memo[h%maxSavedStreams].Store(&streamResult{hash: h, stream: `{app="worker"}`, accepted: false})
	if !m.accept(s) || !m.accept(s) {
		t.Fatal("hash collision changed result")
	}
	const budget = 4 << 10
	m = newMatcher(budget)
	if !m.accept(`{app="api",pod="`+strings.Repeat("x", maxSavedStreamBytes)+`"}`) ||
		m.remaining.Load() != budget-8*maxSavedStreams {
		t.Fatal("long stream retained")
	}
	var wg sync.WaitGroup
	for j := range 4 {
		wg.Go(func() {
			for i := range 1024 {
				app := [...]string{"api", "worker"}[(i+j)%2]
				stream := fmt.Sprintf(`{app="%s",pod="%d"}`, app, i)
				if m.accept(stream) != (app == "api") {
					t.Errorf("bad match for %q", stream)
					return
				}
			}
		})
	}
	wg.Wait()
	cost := int64(8 * len(m.memo))
	for i := range m.memo {
		if e := m.memo[i].Load(); e != nil {
			cost += int64(32 + 2*len(e.stream))
		}
	}
	if cost > budget || cost == 8*maxSavedStreams || cost+m.remaining.Load() != budget {
		t.Fatalf("memo cost %d, remaining %d, budget %d", cost, m.remaining.Load(), budget)
	}
}

func FuzzStreamValueScan(f *testing.F) {
	for _, s := range streamSyntaxCases() {
		if len(s) <= 256 {
			f.Add(s)
		}
	}
	keys := []string{"a", "app", "app.extra", "c", "env", "x", "z", "zone"}
	f.Fuzz(func(t *testing.T, s string) {
		if len(s) > 8192 {
			return
		}
		for i, raw := range []string{s, logdata.Stream(map[string]string{"a": "1", "app": s, "zone": "east"}, keys)} {
			var values [maxLabelSlots]string
			if !readStreamValues(raw, keys, &values) {
				if i == 1 {
					t.Fatalf("scanner rejected canonical stream %q", raw)
				}
				continue
			}
			labels, err := logdata.ParseStream(raw)
			if err != nil {
				t.Fatalf("scan accepted %q rejected by ParseStream: %v", raw, err)
			}
			for i, k := range keys {
				if values[i] != labels[k] {
					t.Fatalf("%q, %s got %q want %q", raw, k, values[i], labels[k])
				}
			}
		}
	})
}
