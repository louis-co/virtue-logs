package search

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/ql"
)

func TestSequenceAndBoundedPipelines(t *testing.T) {
	for _, tc := range []struct{ tail, want string }{
		{"limit 3", "0,1,2"},
		{"skip 1022 | head 4", "1022,1023,1024,1025"},
		{"sort by (_msg desc) | offset 1 | limit 2", "9998,9997"},
		{"order(_msg) rank as n | limit 4 | skip 1 | head 2", "1,2"},
		{"sort (_msg) | limit 2 | offset 3", ""},
		{"sort (_msg) | limit 0", ""},
		{"sort by (_msg desc) offset 2 limit 4 | head 2", "9997,9996"},
		{"uniq by (_msg) with hits limit 2 | sort by (_msg)", "0,1"},
	} {
		query := "* | generate_sequence 10000 | " + tc.tail
		t.Run(tc.tail, func(t *testing.T) {
			// nil source verifies that generating input does not read any logs.
			p, err := Compile(t.Context(), nil, Request{Query: query, MaxBytes: 4096})
			if err != nil {
				t.Fatal(err)
			}
			result, err := p.Collect()
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for i, r := range result.Rows {
				got = append(got, r.Fields["_msg"])
				if strings.Contains(tc.tail, "with hits") && r.Fields["hits"] != "0" {
					t.Errorf("overflow count: %v", r)
				}
				if strings.Contains(tc.tail, "rank") && r.Fields["n"] != fmt.Sprint(i+2) {
					t.Errorf("original rank: %v", r)
				}
			}
			if strings.Join(got, ",") != tc.want {
				t.Fatalf("got %v, want %q", got, tc.want)
			}
			if p.Stats.RowsRead != 0 || p.Found != 0 {
				t.Fatal("unexpected source read")
			}
		})
	}
	for _, tail := range []string{"sort by (_msg)", "uniq by (_msg)", "top 2 by (_msg)", "facets max_values_per_field 5000", "last 500 by (_msg)"} {
		p, err := Compile(t.Context(), nil, Request{Query: "* | generate_sequence 10000 | " + tail, MaxBytes: 4096})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p.Collect(); !errors.Is(err, ErrMemory) {
			t.Errorf("expected %s memory guard, got %v", tail, err)
		}
	}
}

func TestSyntheticBatchesStopOnCancellation(t *testing.T) {
	for _, cancelDuring := range []bool{true, false} {
		ctx, cancel := context.WithCancel(t.Context())
		p, err := Compile(ctx, nil, Request{Query: "* | generate_sequence 100000000", MaxBytes: 4096})
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		callbacks := 0
		stop := errors.New("writer closed")
		want := stop
		if cancelDuring {
			want = context.Canceled
		}
		err = p.Run(func(rows []ql.Row) error {
			callbacks++
			if len(rows) > 4096/448 || len(rows) == 0 {
				t.Errorf("batch size %d", len(rows))
			}
			if cancelDuring {
				cancel()
				return nil
			}
			return stop
		})
		cancel()
		if !errors.Is(err, want) || callbacks != 1 {
			t.Errorf("callbacks=%d error=%v want=%v", callbacks, err, want)
		}
	}
}

func TestCombinedSideInputsHaveOneBudget(t *testing.T) {
	f := setup(t)
	for _, q := range []string{
		" | join by (app) rows({app:cart,team:shop})",
		" | union rows({app:cart,team:shop})",
		" | union (level:=error | fields app)",
		" | join by (app) (app:=cart | fields app)",
	} {
		req := Request{Tenant: customer, Now: fixed, MaxBytes: 1024, Query: "*" + q}
		if _, err := Compile(t.Context(), f.db, req); err != nil {
			t.Fatalf("small side input %q: %v", q, err)
		}
		req.Query = "*" + strings.Repeat(q, 8)
		if _, err := Compile(t.Context(), f.db, req); !errors.Is(err, ErrMemory) {
			t.Errorf("combined input %q: %v", q, err)
		}
	}
}

func TestContextNeverRevealsHiddenCoordinates(t *testing.T) {
	f := setup(t)
	p, err := Compile(t.Context(), f.db, Request{Tenant: customer, Now: fixed, Query: "options(time_offset=2s) payment | stream_context before 1 after 1", Hidden: []string{"app", "_time", "_stream_id", "password.*"}})
	if err != nil {
		t.Fatal(err)
	}
	res, err := p.Collect()
	if err != nil {
		t.Fatal(err)
	}
	var messages []string
	for _, r := range res.Rows {
		messages = append(messages, r.Fields["_msg"])
		for _, k := range []string{"app", "_time", "_stream_id", "password.x"} {
			if _, ok := r.Fields[k]; ok {
				t.Errorf("hidden %s exposed: %v", k, r)
			}
		}
		if r.Fields["_stream"] != `{zone="eu"}` {
			t.Errorf("hidden stream label: %v", r.Fields)
		}
	}
	if !slices.Equal(messages, []string{"start order 81", "payment error order 81", "recovered order 81"}) {
		t.Fatalf("neighbor span crossed streams: %v", messages)
	}
}

func TestOptionsPreservePolicy(t *testing.T) {
	f := setup(t)
	request := Request{
		Tenant: customer, Now: fixed, Policy: []string{"app:=cart"}, Hidden: []string{"secret"},
		Query: "options(global_filter=(level:=warn)) * | union (options(global_filter=(*)) * | fields app,secret) | fields app,secret",
	}
	p, err := Compile(t.Context(), f.db, request)
	if err != nil {
		t.Fatal(err)
	}
	result, err := p.Collect()
	if err != nil || len(result.Rows) != 4 {
		t.Fatalf("nested access policy: %+v %v", result, err)
	}
	for _, r := range result.Rows {
		if len(r.Fields) != 1 || r.Fields["app"] != "cart" {
			t.Errorf("escaped policy: %v", r)
		}
	}
	request.Query = "options(global_filter=(trace:in(level:=error | fields trace))) * | fields app"
	p, err = Compile(t.Context(), f.db, request)
	if err != nil {
		t.Fatal(err)
	}
	result, err = p.Collect()
	if err != nil || len(result.Rows) != 4 {
		t.Fatalf("global membership: %+v %v", result, err)
	}
	request.Policy = []string{"_time:45s"}
	request.filterTime = fixed.Add(-90 * time.Second)
	request.Query = "_time:1m"
	p, err = Compile(t.Context(), f.db, request)
	if err != nil {
		t.Fatal(err)
	}
	result, err = p.Collect()
	if err != nil || len(result.Rows) != 0 {
		t.Fatalf("historical evaluation moved policy clock: %+v %v", result, err)
	}
	request.Query = "*"
	p, err = Compile(t.Context(), f.db, request)
	if err != nil {
		t.Fatal(err)
	}
	result, err = p.Collect()
	if err != nil || len(result.Rows) != 1 || result.Rows[0].Fields["trace"] != "t3" {
		t.Fatalf("policy wall clock: %+v %v", result, err)
	}
}

func TestExtraMembershipRetainsSiblingConstraints(t *testing.T) {
	f := setup(t)
	const lookup = "trace:in(level:=error | fields trace)"
	for _, tc := range []struct {
		extra, streams, policy []string
		want                   int
	}{
		{[]string{lookup}, nil, nil, 5},
		{[]string{lookup, "app:=cart"}, nil, nil, 4},
		{[]string{"app:=mail", lookup}, nil, nil, 0},
		{[]string{lookup}, []string{`{"app":"mail"}`}, nil, 0},
		{nil, []string{lookup}, []string{"app:=mail"}, 0},
		{nil, []string{lookup}, []string{"app:=cart"}, 4},
	} {
		req := Request{Query: "* | fields app", Tenant: customer, Now: fixed, Extra: tc.extra, ExtraStream: tc.streams, Policy: tc.policy}
		extra, streams := slices.Clone(tc.extra), slices.Clone(tc.streams)
		p, err := Compile(t.Context(), f.db, req)
		if err != nil {
			t.Fatalf("lookup failed: %v", err)
		}
		result, err := p.Collect()
		if err != nil || len(result.Rows) != tc.want {
			t.Errorf("%+v: got %v (%v)", tc, result.Rows, err)
		}
		if !slices.Equal(extra, tc.extra) || !slices.Equal(streams, tc.streams) {
			t.Error("caller constraints mutated")
		}
	}
	if _, err := Compile(t.Context(), f.db, Request{Tenant: customer, Policy: []string{lookup}, Query: "*"}); err == nil {
		t.Error("accepted a policy requiring an unrestricted lookup")
	}
}

func TestEpochEvaluationIsIndependentOfScanSentinel(t *testing.T) {
	f := setup(t)
	for _, param := range []string{"end", "time"} {
		v := url.Values{"query": {"* | stats count() n"}, param: {"0"}}
		w := f.request(t, "stats_query", v)
		if w.Code != 200 || !strings.Contains(w.Body.String(), `"value":[0,`) {
			t.Errorf("epoch %s: HTTP %d %s", param, w.Code, w.Body)
		}
	}
}

func TestTimeOffsetDoesNotWrap(t *testing.T) {
	for _, tc := range []struct {
		offset          string
		bound, overflow int64
	}{
		{"1ns", math.MinInt64, math.MaxInt64}, {"-1ns", math.MaxInt64, math.MinInt64}, {"1ns", 1, math.MaxInt64}, {"-1ns", -1, math.MinInt64},
	} {
		req := Request{Query: "options(time_offset=" + tc.offset + ") *", Start: tc.bound}
		if _, err := Compile(t.Context(), nil, req); err == nil {
			t.Fatalf("accepted shifted bound %d %s", tc.bound, tc.offset)
		}
		req.Start = 0
		p, err := Compile(t.Context(), nil, req)
		if err != nil {
			t.Fatal(err)
		}
		if p.Match(ql.Row{Time: tc.overflow, Fields: map[string]string{}}) {
			t.Fatal("overflow wrapped")
		}
	}
}

func TestBlockProfilesRequireUnrestrictedScope(t *testing.T) {
	f := setup(t)
	for _, req := range []Request{{Policy: []string{"app:=cart"}}, {Hidden: []string{"secret"}}, {Extra: []string{"trace:=t1"}}, {ExtraStream: []string{`{"zone":"eu"}`}}} {
		for _, q := range []string{"* | block_stats", "* | fields app | block_stats", "* | union (* | block_stats)"} {
			req.Query = q
			req.Tenant = customer
			if _, err := Compile(t.Context(), f.db, req); err == nil || !strings.Contains(err.Error(), "restricted query") {
				t.Errorf("unguarded %s: %v", q, err)
			}
		}
	}
	q := "* | block_stats | filter field:=app"
	if result := f.query(t, q); strings.Contains(result, "_stream") || !strings.Contains(result, "part-") {
		t.Fatalf("mixed physical block incorrectly labelled: %s", result)
	}
	b := f.in.NewBatch(t.Context(), "pending", customer, ingest.Options{StreamFields: []string{"app"}})
	for i := 0; i < 2; i++ {
		if err := b.Add(ingest.Record{Timestamp: fixed.UnixNano() + int64(i), Fields: map[string]string{"app": "pending", "_msg": fmt.Sprint(i)}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Flush(); err != nil {
		t.Fatal(err)
	}
	v := url.Values{"query": {q}, "start": {fixed.Format(time.RFC3339Nano)}}
	w := f.request(t, "query", v)
	if w.Code != 200 || len(lines(w.Body.String())) != 1 {
		t.Fatalf("unflushed profile: %d %s", w.Code, w.Body)
	}
	for _, value := range []string{`"part_path":"inmemory"`, `"_stream":"{app=\"pending\"}"`, `"rows":"2"`, `"type":"const"`} {
		if !strings.Contains(w.Body.String(), value) {
			t.Errorf("missing %s in %s", value, w.Body)
		}
	}
}

func FuzzSearchPipes(f *testing.F) {
	for _, x := range []string{"first 2 by (ms,id) rank", "sort by (id) | limit 2", "stream_context before 5 time_window 30s",
		`join by(id) rows({id:one,a:"a,b, c"}) prefix r.`, "union (id:=b | fields id)", "uniq by (app) with hits limit 3",
		"top 2 by(app) rank as place", "generate_sequence 100", "filter level:=warn | where app:=mail", "facets keep_const_fields", "block_stats"} {
		f.Add(x)
	}
	f.Fuzz(func(t *testing.T, x string) {
		if len(x) > 2048 {
			return
		}
		// Parse only. No data reads, query evaluation or network activity.
		_, _ = Compile(t.Context(), nil, Request{Now: fixed, Query: "* | " + x, rangeOnly: true, MaxBytes: 4096})
	})
}
