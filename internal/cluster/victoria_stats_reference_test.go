package cluster

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

// Compare a released frontend merging two authenticated leaves with a
// released single-node oracle containing the exact union of both leaves.
// Then replace the second leaf with the release serving its same shard.
func TestVictoriaReadStatsShards(t *testing.T) {
	oracle, c := testoracle.Start(t)
	releasedShard, _ := testoracle.Start(t)
	post := vlTestClient{c}.post
	var nodes, tokens []string
	var dbs []*store.DB
	for range 2 {
		db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := db.Close(); err != nil {
				t.Error(err)
			}
		})
		dbs = append(dbs, db)
		token := rand.Text()
		mux := http.NewServeMux()
		RegisterVictoriaRead(mux, db, func(r *http.Request) bool { return r.Header.Get("Authorization") == "Bearer "+token })
		edge := httptest.NewServer(mux)
		t.Cleanup(edge.Close)
		nodes = append(nodes, strings.TrimPrefix(edge.URL, "http://"))
		tokens = append(tokens, token)
	}
	start := time.Now().UTC().Truncate(time.Minute).Add(-time.Minute + 123456789*time.Nanosecond).UnixNano()
	tenants := []logdata.Tenant{{Account: 258, Project: 7}, {Account: 258, Project: 8}, {Account: 259, Project: 7}, {}}
	for tenantIndex, id := range tenants {
		var src, second bytes.Buffer
		var shards [2][]logdata.Row
		// Duplicate the same timestamp, text and labels across the shards.
		// A single leaf count exceeds 127. Vary counts across tenants, and
		// include points just outside both public bounds for alignment.
		deltas := []int64{-1, 0, 1, 376543210, 376543211, 876543210, 876543211, 1e9, 2e9 - 1, 2e9}
		deltas = append(deltas, make([]int64, 260+tenantIndex)...)
		for i, delta := range deltas {
			ts := start + delta
			host := "red"
			if delta != 0 && i%3 == 0 {
				host = "blue"
			}
			f := map[string]string{"_time": logdata.FormatTime(ts), "_msg": "event ✓", "host": host, "service.name": "app-" + host}
			if host == "blue" {
				f["optional"] = "yes"
			}
			if delta > 0 && i%2 == 0 {
				f["sparse"] = "a\tb"
			}
			if i%2 == 1 {
				if err := json.NewEncoder(&second).Encode(f); err != nil {
					t.Fatal(err)
				}
			}
			if err := json.NewEncoder(&src).Encode(f); err != nil {
				t.Fatal(err)
			}
			f["_stream"] = logdata.Stream(f, []string{"host"})
			f["_stream_id"] = logdata.StreamID(id, f["_stream"])
			shards[i%2] = append(shards[i%2], logdata.Row{Time: ts, Fields: f})
		}
		for i, rows := range shards {
			if err := dbs[i].WriteStrict(t.Context(), id, rows); err != nil {
				t.Fatal(err)
			}
		}
		post(t, oracle, "/insert/jsonline?_stream_fields=host", id, src.String(), true)
		post(t, releasedShard, "/insert/jsonline?_stream_fields=host", id, second.String(), true)
	}
	post(t, oracle, "/internal/force_flush", logdata.Tenant{}, "", true)
	post(t, releasedShard, "/internal/force_flush", logdata.Tenant{}, "", true)
	if err := dbs[0].Flush(); err != nil {
		t.Fatal(err)
	}
	for _, mixed := range []bool{false, true} {
		if mixed {
			nodes[1] = strings.TrimPrefix(releasedShard, "http://")
		}
		for _, plain := range []bool{false, true} {
			t.Run(fmt.Sprintf("mixed=%t/plain=%t", mixed, plain), func(t *testing.T) {
				front, _ := testoracle.StartWithFlags(t, "-storageNode="+strings.Join(nodes, ","),
					"-storageNode.bearerToken="+strings.Join(tokens, ","), "-insert.disable", "-search.allowPartialResponse=false",
					fmt.Sprintf("-select.disableCompression=%t", plain))
				for _, tc := range []struct{ api, query, extra string }{
					{"hits", "*", "step=1s"},
					{"hits", "*", "step=500ms&field=host&field=optional"},
					{"hits", "*", "step=1s&offset=300ms&field=service.name"},
					{"hits", "host:=red", "step=1.5s&offset=-300ms&field=host"},
					{"hits", "host:=absent", "step=1s"},
					{"stats_query", "* | stats count()", ""},
					{"stats_query", "host:=absent | stats count() as n", ""},
					{"stats_query", "* | stats by (host, optional) count(*) n, rate() r, sum_len(_msg) bytes", ""},
					{"stats_query", "* | stats count(optional) yes, count_empty(optional) no, count(host, optional) both", ""},
					{"stats_query", "* | stats by (sparse) count(sparse), count_empty(sparse), sum_len(sparse)", ""},
					{"stats_query_range", "* | stats by (host) count() if (optional:*) yes, count_empty(sparse) missing", "step=1s"},
					{"stats_query", "* | stats count() if (host:=red) red, count() if (host:=blue) blue", ""},
					{"stats_query_range", "* | stats count()", "step=1s"},
					{"stats_query_range", "* | stats by (host) count() n, rate() r, sum_len(_msg) b", "step=500ms&offset=300ms"},
					{"stats_query_range", "* | stats by (service.name) count() n", "step=1s&offset=-200ms"},
					{"stats_query_range", "host:=blue | stats by (_time:1m, host) count() n", "step=500ms"},
					{"stats_query_range", "host:=absent | stats count() n", "step=1s"},
					{"query", "* | stats by (host, _time:1s offset -250ms) count() as total | sort by (_time, host)", ""},
					{"query", "* | stats by (_time) count()", ""},
					{"query", "* | stats count(service.name), count_empty(absent), sum_len(_msg, host), rate()", ""},
					{"query", "* | stats count() if (host:=red), count() if (optional:*)", ""},
					{"query", "* | stats by (_time:1w) count()", ""},
				} {
					form := url.Values{"start": {logdata.FormatTime(start)}, "end": {logdata.FormatTime(start + 2e9)}, "query": {tc.query}, "allow_partial_response": {"0"}}
					for _, id := range append(tenants, logdata.Tenant{Account: 42}) {
						read := func(base string) string {
							t.Helper()
							raw := post(t, base, "/select/logsql/"+tc.api, id, form.Encode()+"&"+tc.extra, true)
							return vlStatsResult(t, tc.api, tc.query, raw)
						}
						want, got := read(oracle), read(front)
						if got != want {
							t.Fatalf("%s %s %s tenant %v\n got %.1000s\nwant %.1000s", tc.api, tc.query, tc.extra, id, got, want)
						}
					}
				}
				for _, query := range []string{"* | stats avg(n, host)", "* | stats count_uniq(host)", "* | stats count() n, max(_time) m", "* | stats sum_len(_time)"} {
					form := url.Values{"start": {logdata.FormatTime(start)}, "end": {logdata.FormatTime(start + 2e9)}, "query": {query}, "allow_partial_response": {"0"}}
					post(t, front, "/select/logsql/stats_query", tenants[0], form.Encode(), false)
				}
			})
		}
	}
}

// Ignore only unordered series or row order. Keep timestamps, sample order,
// all labels, totals, status, result type and repeated rows intact.
func vlStatsResult(t *testing.T, api, query string, raw []byte) string {
	t.Helper()
	if api == "query" {
		rows := vlTestRows(t, raw)
		if !strings.Contains(query, " | sort by ") {
			slices.Sort(rows)
		}
		return strings.Join(rows, "\n")
	}
	var result map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&result); err != nil || !json.Valid(raw) {
		t.Fatalf("invalid %s: %.300s", api, raw)
	}
	series, ok := result["hits"].([]any)
	if api != "hits" {
		data, _ := result["data"].(map[string]any)
		series, ok = data["result"].([]any)
	}
	if !ok {
		t.Fatalf("missing %s series: %.300s", api, raw)
	}
	slices.SortFunc(series, func(a, b any) int {
		x, _ := json.Marshal(a)
		y, _ := json.Marshal(b)
		return bytes.Compare(x, y)
	})
	data, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}
