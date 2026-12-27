package search

import (
	"context"
	"errors"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
)

func TestColumnReductionsAcrossEncodings(t *testing.T) {
	db, err := store.Open(t.TempDir(), store.Options{Now: func() time.Time { return fixed }, DisableBackground: true, CacheMisses: 1, CacheBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	// A large initial value makes reassociation of the following small
	// additions observable. Exercise mixed constant, integer, dictionary,
	// sparse, unencoded and mutable inputs to the same accumulator.
	for part, n := range []int{127, 4096, 960, 1026, 513} {
		rows := make([]logdata.Row, n)
		for j := range rows {
			i := (j*31 + part) % n
			if part == 3 {
				i = j
			}
			ns := fixed.Add(-time.Minute + time.Duration(part*6000+i/2)*time.Millisecond).UnixNano()
			app := []string{"orders", "store", "login", "inventory", "worker"}[i%5]
			stream := `{app="` + app + `"}`
			value := strconv.Itoa(8 + i%800)
			switch part {
			case 0:
				value = "10000000000000000000"
			case 3:
				value = "-10000000000000000000"
			case 4:
				value = []string{"-17.8", "1.334s", "unparseable", "9e-8", "4KiB"}[i%5]
			}
			f := map[string]string{"_time": logdata.FormatTime(ns), "_msg": "event " + strconv.Itoa(i), "_stream": stream, "_stream_id": logdata.StreamID(customer, stream), "app": app,
				"x": value, "id": strconv.Itoa(part) + "-" + strconv.Itoa(j), "code": strconv.Itoa(i % 19), "seq": strconv.Itoa(j)}
			if i%3 != 0 {
				f["maybe"] = []string{"200", "5.75ms", "-7", "12KiB", "3e27", "bad"}[i%6]
			}
			if i%17 == 0 {
				f["rare"] = "yes"
			}
			if i%91 == 0 {
				delete(f, "app")
			}
			rows[j] = logdata.Row{Time: ns, Fields: f}
		}
		if err := db.Write(t.Context(), customer, rows); err != nil {
			t.Fatal(err)
		}
		if part != 4 {
			if err := db.Flush(); err != nil {
				t.Fatal(err)
			}
		}
	}
	type check struct {
		request  Request
		fallback bool
	}
	for _, tc := range []check{
		{Request{Query: "* | stats by (app) count() n, sum(x) x, avg(x) a, rate_sum(x) r"}, false},
		{Request{Query: "* | stats by (app) count(x) n, count_empty(x) e, count(absent), count_empty(absent), sum(absent), avg(absent), rate()"}, false},
		{Request{Query: "* | stats by (app) sum(maybe), rate_sum(maybe), avg(maybe), sum_len(maybe), stddev(x)"}, false},
		{Request{Query: "* | stats by (maybe) sum(x), count(*), avg(x)"}, false},
		{Request{Query: "* | stats by (code) count() n, sum(x), avg(maybe)"}, false},
		{Request{Query: "* | stats by (id) sum(x), sum(maybe), count()"}, false},
		{Request{Query: "* | stats by (absent) count(), count_empty(*), sum(x)"}, false},
		{Request{Query: "* | stats by (_stream_id) count() n, sum(x), avg(x)"}, false},
		{Request{Query: "app:=orders code:=5 | stats count() n, sum(x), avg(x)"}, false},
		{Request{Query: "rare:* | stats by (app) count() n, sum(x), avg(x)"}, false},
		{Request{Query: "app:in(orders,login) maybe:* | stats by (app) sum(x), avg(x), count()"}, false},
		{Request{Query: "app:=login | stats by (code) count() n, sum(x)", Start: fixed.Add(-54*time.Second + 171*time.Millisecond).UnixNano(), End: fixed.Add(-53*time.Second + 129*time.Millisecond).UnixNano()}, false},
		{Request{Query: "x:=537 | fields _time,id,x", Limit: 7, Offset: 2}, false},
		{Request{Query: "* | stats by (app) count() n, sum(x)", Policy: []string{"app:=orders"}, Hidden: []string{"x"}}, true},
		{Request{Query: "* | stats by (app) count() n, sum(x)", ExtraStream: []string{`{"app":"login"}`}}, true},
		{Request{Query: "* | stats count() n, sum(x)", Extra: []string{"maybe:*"}}, true},
		{Request{Query: "options(time_offset=5s) * | stats by (app) count() n, sum(x)"}, true},
	} {
		req := tc.request
		req.Tenant, req.Now = customer, fixed
		run := func(src Source) any {
			p, err := Compile(t.Context(), src, req)
			if err != nil {
				t.Fatal(req.Query, err)
			}
			if src == db && tc.fallback && p.columnSource() != nil {
				t.Fatal("policy bypass", req.Query)
			}
			out, err := p.Collect()
			if err != nil {
				t.Fatal(req.Query, err)
			}
			return out
		}
		want := run(originalRows{db})
		for range 2 {
			if got := run(db); !reflect.DeepEqual(got, want) {
				t.Fatalf("different groups, values, or order for %q: %.400v vs %.400v", req.Query, got, want)
			}
		}
	}
	for _, src := range []Source{db, originalRows{db}} {
		req := Request{Tenant: customer, Now: fixed, Query: "* | stats by (id) count() n, sum(x)", MaxBytes: 16 << 10}
		p, err := Compile(t.Context(), src, req)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p.Collect(); err == nil || !strings.Contains(err.Error(), "budget") {
			t.Fatal("ignored group budget", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		p, err = Compile(ctx, src, req)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p.Collect(); !errors.Is(err, context.Canceled) {
			t.Fatal("ignored cancellation", err)
		}
	}
}
