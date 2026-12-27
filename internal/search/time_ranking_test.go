package search

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

const nodeStats = "* | stats by (node) min(_time) lo, max(_time) hi | "
const nodeSpans = nodeStats + "math round((hi-lo)/1e6) span | keep node, span | "
const nodeRank = nodeSpans + "first 3 (span desc, node)"

func timeRankData(t *testing.T) *store.DB {
	t.Helper()
	db, err := store.Open(t.TempDir(), store.Options{Now: func() time.Time { return time.Unix(0, 0).UTC() }, Retention: 365 * 24 * time.Hour, Future: 365 * 24 * time.Hour, DisableBackground: true, CacheMisses: 1, CacheBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	names := []string{"a", "node1", "node01", "", "node10", "a\x00b", "1.0", "-0", "2", "192.0.2.1", "01", "1", "node2"}
	for part, offset := range []int64{-1<<53 - 1, -1, 0, 1<<53 + 1} {
		var rows []ql.Row
		for j, name := range names {
			for _, delta := range []int64{0, 0, 1, 499999, 500000, 500001} {
				ns := offset + delta
				if j%3 == 1 {
					ns = offset
				}
				if j%3 == 2 {
					ns = -1
				}
				stream := `{site="central"}`
				fields := map[string]string{"_time": logdata.FormatTime(ns), "_msg": "event", "_stream": stream, "_stream_id": logdata.StreamID(customer, stream), "site": "central", "allow": []string{"yes", "no"}[j%2], "id": fmt.Sprint(part*1000 + j)}
				if name != "" {
					fields["node"] = name
				}
				rows = append(rows, ql.Row{Fields: fields, Time: ns})
			}
		}
		if err := db.WriteStrict(t.Context(), customer, rows); err != nil {
			t.Fatal(err)
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

// Check complete results, including ordering, omitted empty fields, _time
// round trips and the columns returned to the HTTP serializer. The normal
// column reducer and the row-only executor must agree independently.
func compareTimePlan(t *testing.T, db *store.DB, req Request, typed bool) ql.Result {
	t.Helper()
	req.Tenant, req.Now = customer, fixed
	run := func(src Source, disable bool) (ql.Result, int64, bool) {
		p, err := Compile(t.Context(), src, req)
		if err != nil {
			t.Fatalf("%s: %v", req.Query, err)
		}
		if disable {
			p.groupOrder = nil
		}
		used := false
		if g := p.stages[0].TimeGroups; g != nil {
			finish := g.Finish
			g.Finish = func() ([]ql.TimeGroup, bool, error) {
				rows, ok, err := finish()
				used = ok
				return rows, ok, err
			}
		}
		got, err := p.Collect()
		if err != nil {
			t.Fatalf("%s: %v", req.Query, err)
		}
		return got, p.Found, used
	}
	want, matches, _ := run(originalRows{db}, false)
	for _, disable := range []bool{true, false} {
		got, seen, used := run(db, disable)
		if used != (typed && !disable) {
			t.Errorf("%s: typed=%t (disable=%t), want %t", req.Query, used, disable, typed && !disable)
		}
		if seen != matches || !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: typed=%t found %d want %d\ngot %.800v\nwant %.800v", req.Query, used, seen, matches, got, want)
		}
	}
	return want
}

func TestTimeRankingParity(t *testing.T) {
	db := timeRankData(t)
	for _, req := range []Request{
		{Query: nodeRank},
		{Query: nodeRank, Start: -1, End: 500001, Limit: 1, Offset: 1, MaxTimeRange: time.Second},
		{Query: nodeSpans + "first 4 (span)"},
		{Query: nodeSpans + "last 7 (span) rank as place"},
		{Query: nodeSpans + "sort by (span desc,node) offset 2 limit 5 rank as pos"},
		{Query: nodeSpans + "order(node desc) | skip 2 | limit 4 | keep node"},
		{Query: nodeSpans + "sort by (span, node) limit 9 | stats count() n, max(span) largest"},
		{Query: nodeSpans + "first 2 (missing)"},
		{Query: nodeSpans + "first 25 (node)"},
		{Query: nodeSpans + "sort by (node) offset 100 limit 7"},
		{Query: nodeStats + "math (hi-hi)/0 delta | fields delta,node | first 4 (delta,node)"},
		{Query: nodeStats + "math (lo-hi)/0 secs | keep node,secs | last 3 (secs,node)"},
		{Query: nodeStats + "math floor((lo-hi)/1s)%60 delta | fields delta,node | first 4 (delta,node)"},
		{Query: "* | by (node) max(_time) last, min(_time) first | eval ceil((last-first)/1us) delay | fields delay,node | last 8 (node desc,delay)"},
		{Query: "* | by (node) max(_time) hi | math floor(hi/1h)%24 hour | fields hour,node | first 7 (hour,node)"},
		{Query: "* | by (absent) min(_time) lo | math -lo v | keep absent,v | first 5 (v desc)"},
		{Query: "* | by (_stream_id) min(_time) lo | math lo v | keep _stream_id,v | first 5 (v desc)"},
		{Query: "* | by (_stream) min(_time) lo | math lo v | keep _stream,v | first 5 (v desc)"},
		{Query: strings.Replace(nodeRank, "*", "allow:=no", 1)},
		{Query: strings.Replace(nodeRank, "*", "allow:=absent", 1)},
	} {
		t.Run(req.Query, func(t *testing.T) {
			got := compareTimePlan(t, db, req, true)
			if strings.HasPrefix(req.Query, "allow:=absent") && len(got.Rows) != 0 {
				t.Fatalf("unexpected rows %v", got.Rows)
			}
			if strings.Contains(req.Query, "by (absent)") && (len(got.Rows) != 1 || len(got.Rows[0].Fields) != 1) {
				t.Fatal("missing label must be omitted", got.Rows)
			}
		})
	}
	for _, req := range []Request{
		{Query: nodeRank, Policy: []string{"allow:=yes"}},
		{Query: nodeRank, Hidden: []string{"node"}},
		{Query: nodeRank, Hidden: []string{"_time"}},
		{Query: nodeRank, Extra: []string{"node:=a"}},
		{Query: nodeRank, ExtraStream: []string{`{"site":"elsewhere"}`}},
		{Query: nodeRank, DefaultParallelReaders: 2},
		{Query: nodeRank, liveClock: func() time.Time { return fixed }},
		{Query: nodeRank, Step: time.Hour},
		{Query: "options(time_offset=1s) " + nodeRank},
		{Query: nodeSpans + "first 2 (span desc) partition by (node)"},
		{Query: nodeSpans + "sort (span desc,node)"},
		{Query: nodeSpans + "first 2"},
		{Query: nodeStats + "math round((hi-lo)/1e6) span | keep node, span, lo | first 4 (span)"},
		{Query: nodeStats + "math hi span | keep node, s* | first 2 (span)"},
		{Query: nodeStats + "math hi lo | fields node, lo | first 4 (lo)"},
		{Query: nodeStats + "math now() span | keep node, span | first 2 (node)"},
		{Query: nodeStats + "math other span | keep node, span | first 2 (node)"},
		{Query: nodeStats + "math lo span, hi last | keep node, span | first 3 (span)"},
		{Query: strings.Replace(nodeRank, "by (node)", "by (node:3)", 1)},
		{Query: strings.Replace(nodeRank, "min(_time)", "min(_time) if (allow:=yes)", 1)},
		{Query: strings.Replace(nodeRank, "by (node)", "by (node,allow)", 1)},
		{Query: "* | math floor(_time/1h)%24 h | by (h) count() n | sort (h)"},
	} {
		t.Run("fallback-"+req.Query, func(t *testing.T) {
			got := compareTimePlan(t, db, req, false)
			if len(req.Hidden) > 0 && req.Hidden[0] == "node" && len(got.Rows) != 1 {
				t.Fatalf("hidden group leaked %v", got)
			}
			if len(req.ExtraStream) > 0 && len(got.Rows) > 0 {
				t.Fatal("extra stream filter bypassed")
			}
		})
	}
}

func TestTimeRankingBudgets(t *testing.T) {
	db := timeRankData(t)
	// The long field name causes the math batch budget to bind before the
	// aggregate budget. All groups must count even with a small top-k.
	for _, field := range []string{"span", strings.Repeat("v", 2300)} {
		q := strings.ReplaceAll(nodeRank, "span", field)
		req := Request{Tenant: customer, Now: fixed, Query: q}
		run := func(maxBytes int64, disable bool) error {
			req.MaxBytes = maxBytes
			p, err := Compile(t.Context(), db, req)
			if err != nil {
				t.Fatal(err)
			}
			if p.groupOrder == nil {
				t.Fatal("expected bounded order")
			}
			if disable {
				p.groupOrder = nil
			}
			_, err = p.Collect()
			return err
		}
		lo, hi := int64(1), int64(128<<10)
		for lo+1 < hi {
			n := (lo + hi) / 2
			if run(n, true) == nil {
				hi = n
			} else {
				lo = n
			}
		}
		for _, n := range []int64{1, lo - 1, lo, hi, hi + 1, 1 << 20} {
			want := run(n, true)
			got := run(n, false)
			if fmt.Sprint(got) != fmt.Sprint(want) || (got == nil) != (n >= hi) {
				t.Fatalf("field length %d, limit %d, got %v want %v", len(field), n, got, want)
			}
		}
		if err := run(lo, false); err == nil || (len(field) > 100 && !strings.HasPrefix(err.Error(), "math:")) {
			t.Fatalf("wrong budget enforcement: %v", err)
		}
	}
}

func TestTimeRankingPruningAndCancellation(t *testing.T) {
	db := timePipelineData(t, 4096, 4<<20)
	req := Request{Tenant: customer, Now: fixed, Query: spanPipeline}
	want := compareTimePlan(t, db, req, true)
	if len(want.Rows) != 3 {
		t.Fatal(want)
	}
	compareTimePlan(t, db, Request{Query: hourlyPipeline}, false)
	for _, phase := range []string{"scan", "arithmetic", "rank", "full"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			p, err := Compile(ctx, db, req)
			if err != nil {
				t.Fatal(err)
			}
			g := p.stages[0].TimeGroups
			consume := g.Consume
			g.Consume = func(b *store.ColumnBlock, s store.Selection) error {
				err := consume(b, s)
				if phase == "scan" {
					cancel()
				}
				return err
			}
			groups, candidates := 0, 0
			finish := g.Finish
			g.Finish = func() ([]ql.TimeGroup, bool, error) {
				rows, ok, err := finish()
				groups = len(rows)
				if phase == "arithmetic" {
					cancel()
				}
				return rows, ok, err
			}
			apply := p.stages[3].Apply
			p.stages[3].Apply = func(rows []ql.Row) ([]ql.Row, error) {
				candidates += len(rows)
				result, err := apply(rows)
				if phase == "rank" {
					cancel()
				}
				return result, err
			}
			got, err := p.Collect()
			if phase != "full" {
				if !errors.Is(err, context.Canceled) || len(got.Rows) > 0 {
					t.Fatal("expected cancellation with no results", got, err)
				}
				return
			}
			if err != nil || !reflect.DeepEqual(got, want) || groups < 150 || candidates < 3 || candidates >= groups/2 {
				t.Fatalf("got %v, err=%v, %d candidates for %d groups", got, err, candidates, groups)
			}
		})
	}
	// Raw pending rows switch both reducers to ordinary finish. The same
	// data becomes eligible after the flush.
	ns := fixed.Add(-time.Hour).UnixNano()
	stream := `{commit.collection="app.bsky.feed.post",commit.operation="create",kind="commit"}`
	r := ql.Row{Time: ns, Fields: map[string]string{"_time": logdata.FormatTime(ns), "_msg": "hot", "_stream": stream, "_stream_id": logdata.StreamID(customer, stream), "kind": "commit", "commit.collection": "app.bsky.feed.post", "commit.operation": "create", "did": want.Rows[0].Fields["did"]}}
	if err := db.WriteStrict(t.Context(), customer, []ql.Row{r}); err != nil {
		t.Fatal(err)
	}
	hot := compareTimePlan(t, db, req, false)
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	cold := compareTimePlan(t, db, req, true)
	if !reflect.DeepEqual(hot, cold) {
		t.Fatalf("result changed after flush: %v vs %v", hot, cold)
	}
}
