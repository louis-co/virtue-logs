package aggregate

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

// TestAggregateReferenceCompatibility runs only on explicit request. It posts
// a synthetic fixture to an isolated executable and compares the complete
// field maps independently of group iteration order.
func TestAggregateReferenceCompatibility(t *testing.T) {
	base, client := testoracle.Start(t)
	post := func(t *testing.T, path string, body []byte, success bool) []byte {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), "POST", base+path, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		b, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
		if err != nil {
			t.Fatal(err)
		}
		if success && res.StatusCode/100 != 2 || !success && res.StatusCode/100 != 4 {
			t.Fatalf("%s: HTTP %d: %s", path, res.StatusCode, b)
		}
		return b
	}
	logs, err := os.ReadFile("testdata/logs.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	post(t, "/insert/jsonline", logs, true)
	post(t, "/internal/force_flush", nil, true)

	type testCase struct {
		query string
		// The local range mode is equivalent to adding the time bucket explicitly.
		reference    string
		step, offset time.Duration
		empty        bool
	}
	cases := []testCase{
		{query: "stats count(),count(ms),count_empty(ms),count_empty(*),count_uniq(trace,app),count_uniq_hash(id),count_uniq(id) limit 2"},
		{query: "count_uniq(trace) limit 1_000_000, count_uniq_hash(unknown), count_uniq(ms,id), count_empty(unknown,ms)"},
		{query: "stats count() logs_total,count_uniq(trace) traces_total"},
		{query: "stats by (app) count() n, count() if (level:=error) failed, sum(ms) total"},
		{query: "stats (app) count() as n, min(ms) lo, max(ms) hi, median(ms) p50, quantile(0.99,ms) p99"},
		{query: "stats count() switch (case (level:=info) as info, if (app:=cart) cart, default other)"},
		{query: "stats count() if (level:=error), count_uniq(trace) if (level:=error), sum(ms) if (level:=info)"},
		{query: "stats by (level) count(ms) n, count_empty(ms) missing, avg(ms) avg, sum_len(_msg) len"},
		{query: "stats avg(ms),stddev(ms),sum(ms),sum_len(_msg),sum_len(dur),sum(dur),sum(size),avg(size)"},
		{query: "stats by (app) sum(dur) d, sum(size) b, stddev(dur) sd"},
		{query: "stats min(ms),max(ms),min(id),max(id),median(ms),quantile(0.9, ms),quantile(0,ms),quantile(1,ms)"},
		{query: "stats min(_time), max(_time), field_min(_time,id), field_max(_time,id)"},
		{query: "stats field_min(ms,id),field_max(ms,id),row_min(ms,id),row_max(ms,id),row_min(unknown,id),field_max(unknown,id)"},
		{query: "stats row_max(ms,id,app) hi, row_min(ms,level,ms,app,id) lo"},
		{query: "stats by (app) row_max(ms,id) slowest, field_min(ms,id) fastest, count() n"},
		{query: "stats by (id) any(level) sample, row_any(id) exemplar"},
		{query: "stats by (ip:/24) count() requests_per_subnet"},
		{query: "stats by (ms:20,level) count()"},
		{query: "stats by (ms:100 offset -10) count()"},
		{query: "stats by (dur:1ms) count()"},
		{query: "stats by (size:1KiB) count()"},
		{query: "stats by (_time:1m, app) count() n, sum(ms) s, count_uniq(trace) traces"},
		{query: "stats by (_time:1h offset 30m) count() n"},
		{query: "stats by (_time:week) count(),rate()"},
		{query: "stats by (_time:month offset 1h) count()"},
		{query: "stats by (_time:year offset -6h) count()"},
		{query: "stats by (_time:1m) rate(),rate_sum(ms)"},
		{query: "stats by (app) count() n, rate() r", reference: "stats by (_time:1m offset 30s,app) count() n, rate() r", step: time.Minute, offset: 30 * time.Second},
		{query: "stats by (_time:15m,app) count() n", reference: "stats by (_time:1m,app) count() n", step: time.Minute},
		{query: "stats histogram(ms),histogram(dur),histogram(unknown)"},
		{query: "stats by (level) histogram(ms) latency"},
		{query: "stats count(m*),count_empty(m*),min(m*),max(m*),median(m*),sum(m*)"},
		{query: "stats values(ms),values(unknown),uniq_values(ms),uniq_values(trace)"},
		{query: "stats by (app) values(ms) vals,uniq_values(ms) uniq"},
		{query: "stats json_values(id,ms) sort by (ms desc) limit 2 slow"},
		{query: "stats by (app) json_values(id,ms) order by (level desc, ms asc) limit 2 result"},
		{query: "stats json_values(id) sort by (ms desc) limit 1 if (level:=error) slow"},
		{query: "stats count(), count_empty(), sum(ms), avg(ms), stddev(ms), min(ms), max(ms), median(ms), sum_len(ms), rate(), rate_sum(ms),count_uniq(ms), values(ms), uniq_values(ms), json_values(id), histogram(ms), row_any(id), row_min(ms,id), field_max(ms,id), any(ms)", empty: true},
		{query: "stats by (app) count()", empty: true},
		{query: "running_stats by (app) count() n, count(ms) measured, last(ms) offset 1 prev, sum(ms) total, min(ms) lo, max(ms) hi"},
		{query: "running_stats last(_time) offset 1 prev_time, count() running_logs"},
		{query: "total_stats by (app) count() n, first(id) offset 1 second, last(ms) offset 1 prev, sum(ms) total, min(ms) lo, max(ms) hi"},
		{query: "total_stats first(id) first_id, last(id) last_id, count(ms) measurements"},
	}
	rows := fixture(t)
	for _, tc := range cases {
		t.Run(tc.query, func(t *testing.T) {
			remote := tc.reference
			if remote == "" {
				remote = tc.query
			}
			filter := "*"
			src := rows
			if tc.empty {
				filter = "id:=missing"
				src = nil
			}
			b := post(t, "/select/logsql/query?query="+url.QueryEscape(filter+" | "+remote), nil, true)
			var want []string
			for _, line := range bytes.Split(bytes.TrimSpace(b), []byte{'\n'}) {
				if len(line) == 0 {
					continue
				}
				var fields map[string]string
				if err := json.Unmarshal(line, &fields); err != nil {
					t.Fatal(err)
				}
				// Fixture rows omit storage-owned metadata. Its binary format
				// is intentionally opaque and database-specific.
				delete(fields, "_stream_id")
				delete(fields, "_stream")
				s, err := asJSON(fields)
				if err != nil {
					t.Fatal(err)
				}
				want = append(want, s)
			}
			s := stage(t, tc.query, ql.Env{Compile: exact, Step: tc.step, Offset: tc.offset})
			got := []string{}
			for _, row := range execute(t, s, src) {
				v, err := asJSON(row.Fields)
				if err != nil {
					t.Fatal(err)
				}
				got = append(got, v)
			}
			slices.Sort(want)
			slices.Sort(got)
			if !slices.Equal(got, want) {
				t.Errorf("reference:\n%s\nlocal:\n%s", strings.Join(want, "\n"), strings.Join(got, "\n"))
			}
		})
	}
	for _, q := range []string{
		"stats count() a, count() a", "stats by (app) count() app", "stats count_uniq(*)", "stats rate(*)",
		"stats any()", "stats histogram()", "stats by (ip:/33) count()", "stats by (ms:0) count()", "stats count(),",
		"running_stats avg(ms)", "total_stats median(ms)", "stats count_uniq(trace) limit 1.5", "stats quantile(.99,ms)",
	} {
		t.Run("reject "+q, func(t *testing.T) {
			post(t, "/select/logsql/query?query="+url.QueryEscape("* | "+q), nil, false)
			if _, err := Compile(q, ql.Env{Compile: exact}); err == nil {
				t.Fatal("accepted invalid query")
			}
		})
	}
}
