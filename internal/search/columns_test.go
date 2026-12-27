package search

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

// originalRows hides the optional block reader without changing the database,
// so both paths see the exact same order, values and persisted batches.
type originalRows struct{ Source }

func TestColumnAndMapQueriesAgree(t *testing.T) {
	f := setup(t)
	// Deliberately overlap the time ranges of multiple parts, add sparse
	// fields, repeated timestamps, a second tenant and an unsorted WAL tail.
	for part := range 3 {
		b := f.in.NewBatch(t.Context(), "check", customer, ingest.Options{StreamFields: []string{"app", "zone"}})
		for i := range 550 {
			stamp := fixed.Add(-time.Duration((i*187+part*3)%120) * time.Second)
			fields := map[string]string{"app": []string{"auth", "gateway", "cart"}[i%3], "zone": "eu",
				"_msg": fmt.Sprintf("test event %d", i), "id": fmt.Sprintf("%d-%d", part, i),
				"ms": strconv.Itoa(i % 101), "level": []string{"error", "warn", "info", "info", "debug"}[i%5],
				"secret": "never"}
			if i%6 == 0 {
				fields["code"] = "42"
			}
			if i%17 == 0 {
				fields["ms"] = "1s"
			}
			if i%19 == 0 {
				fields["ms"] = "invalid"
			}
			if err := b.Add(ingest.Record{Fields: fields, Timestamp: stamp.UnixNano()}); err != nil {
				t.Fatal(err)
			}
		}
		if err := b.Flush(); err != nil {
			t.Fatal(err)
		}
		if part != 2 {
			if err := f.db.Flush(); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, r := range []Request{
		{Query: "* | stats count()"},
		{Query: `{app="auth"} level:=error | stats count() hits`},
		{Query: `{app!="cart"} level:~"warn|error" | stats count(*) hits`},
		{Query: `{app=~"auth|cart"} level:=info | stats count_empty(*) hits`},
		{Query: `{app="cart"} level:=warn | stats rate() hits`, Start: fixed.Add(-71 * time.Second).UnixNano(), End: fixed.Add(-7 * time.Second).UnixNano()},
		{Query: `{app="absent"} level:=error | stats count() hits`},
		{Query: `{app="cart"} level:=debug | stats count(code) hits`},
		{Query: `{app="auth"} level:=error | stats count() hits | math hits*2 x`},
		{Query: `{app="cart"} level:=info | stats count() hits`, Policy: []string{"zone:=eu"}, Hidden: []string{"app"}},
		{Query: "* | stats count(), count_empty(code), count(code), sum(ms), avg(ms), stddev(ms), min(ms), max(ms), sum_len(ms)"},
		{Query: "* | stats by (app) count() n, avg(ms) mean, sum(ms) total"},
		{Query: "_time:75s level:=error | stats by (app) count() n, sum(ms) total | sort by (app)"},
		{Query: "app:=auth code:* | stats count_empty(code), sum_len(_msg)"},
		{Query: "level:=warn | stats by (code) count() n, rate() rate", Start: fixed.Add(-50 * time.Second).UnixNano(), End: fixed.UnixNano()},
		{Query: "app:=cart | fields _time, app, id, _msg", Limit: 15},
		{Query: "level:=error", Limit: 17, Offset: 5},
		{Query: "code:*", Limit: 3, Asc: true},
		{Query: "_time:1m level:=error", Limit: 50},
		{Query: "*", Limit: 15, Asc: true},
		{Query: "*", Limit: 15},
		{Query: "*", Limit: 18, Offset: 1500},
		{Query: "level:=warn | fields _time,_stream_id,level,_msg"},
		{Query: "_msg:~test | stats by (app) count() n"},
		{Query: "(level:=error or level:=warn) | stats count()"},
		{Query: "_time:30s | stats by (_time:10s,level) count()"},
		{Query: "app:=cart | stats by (app) count() if (level:=error) failed, count() total"},
		{Query: "level:=debug | head 5"},
		{Query: "_msg:exact", Limit: 1},
		{Query: "level:=error", Hidden: []string{"app", "secret"}, Limit: 12},
		{Query: "app:=\"\" | stats count()", Hidden: []string{"app"}, Policy: []string{"app:=auth"}},
		{Query: "level:=error | stats count()", Extra: []string{"zone:=no"}},
		{Query: "level:=warn | stats count()", ExtraStream: []string{"{\"app\":\"auth\"}"}},
	} {
		t.Run(r.Query, func(t *testing.T) {
			r.Now = fixed
			r.Tenant = customer
			get := func(src Source) any {
				p, err := Compile(t.Context(), src, r)
				if err != nil {
					t.Fatal(err)
				}
				out, err := p.Collect()
				if err != nil {
					t.Fatal(err)
				}
				return out
			}
			want := get(originalRows{f.db})
			for range 3 {
				got := get(f.db)
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("results differ for %q\\n got %.500v\\nwant %.500v", r.Query, got, want)
				}
			}
		})
	}
	for _, q := range []string{"*", "level:=error", "_time:1m app:=auth", "code:\"\"", "_msg:~test | fields _time,app", "level:=error | stats count()"} {
		for _, fields := range [][]string{nil, {"app"}, {"_stream_id"}, {"missing"}, {"app", "zone"}} {
			v := url.Values{"query": {q}, "step": {"10s"}, "offset": {"300ms"}, "field": fields, "fields_limit": {"2"}}
			get := func(src Source) any {
				mux := http.NewServeMux()
				srv := &Server{Source: src, Now: func() time.Time { return fixed }}
				srv.Register(mux)
				r := httptest.NewRequest("POST", "/select/logsql/hits", strings.NewReader(v.Encode()))
				r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				customer.SetHeaders(r.Header)
				w := httptest.NewRecorder()
				mux.ServeHTTP(w, r)
				var result any
				if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &result) != nil {
					t.Fatalf("%v: %d %s", v, w.Code, w.Body.String())
				}
				return result
			}
			if !reflect.DeepEqual(get(f.db), get(originalRows{f.db})) {
				t.Fatalf("inconsistent hits for %v", v)
			}
		}
	}
	if stats := f.db.CacheStats(); stats.Hits == 0 {
		t.Fatal("column reader not exercised")
	}
}

func TestLatestPageWithEarlyAndLateWAL(t *testing.T) {
	f := setup(t)
	for i := range 4 {
		// The newest data can live in an earlier part, so merely stopping
		// after the first full reverse block would lose rows.
		ts := fixed.Add(time.Duration(10-i) * time.Minute)
		for j := range 21 {
			b := f.in.NewBatch(t.Context(), "latest", customer, ingest.Options{})
			if err := b.Add(ingest.Record{Fields: map[string]string{"_msg": fmt.Sprint(i, j)}, Timestamp: ts.Add(time.Duration(j)).UnixNano()}); err != nil {
				t.Fatal(err)
			}
			if err := b.Flush(); err != nil {
				t.Fatal(err)
			}
		}
		if err := f.db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	f.write(t, logdata.Tenant{Account: customer.Account, Project: customer.Project}, "last write is old", fixed.UnixNano())
	req := Request{Tenant: customer, Query: "*", Limit: 8, Offset: 4, Now: fixed}
	p, err := Compile(t.Context(), f.db, req)
	if err != nil {
		t.Fatal(err)
	}
	result, err := p.Collect()
	if err != nil || len(result.Rows) != 8 {
		t.Fatal(err, len(result.Rows))
	}
	for i, r := range result.Rows {
		if r.Time != fixed.Add(10*time.Minute+time.Duration(16-i)).UnixNano() {
			t.Fatalf("lost latest rows %+v", result)
		}
	}
}
