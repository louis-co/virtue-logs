package cluster

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

// Keep shard boundaries identical on all three frontends. In particular an
// average of per-shard averages would be wrong for host red. One shard has
// a count requiring two varint bytes, the other has just one valid number.
func TestVictoriaReadStatsNumericShards(t *testing.T) {
	start := time.Now().UTC().Truncate(time.Minute).Add(-time.Minute).UnixNano()
	id := logdata.Tenant{Account: 258, Project: 7}
	type point struct {
		host, value string
		ms          int64
	}
	shards := [2][]point{
		{
			{"red", "-2.5", 0}, {"red", "3.75", 125}, {"red", "bad", 125},
			{"blue", "-10", 500}, {"blue", "-2", 750}, {"invalid", "oops", 1000},
			{"missing", "", 1250}, {"sparse", "", 1500}, {"zero", "-5.25", 2000}, {"left", "123.125", 2500},
		},
		{
			{"red", "-2.5", 0}, {"red", "", 125}, {"blue", "-12.5", 500}, {"invalid", "bad", 1000},
			{"missing", "", 1250}, {"sparse", "7.5", 1500}, {"zero", "5.25", 2000}, {"right", "-1.25", 2750},
		},
	}
	for range 130 {
		shards[0] = append(shards[0], point{"red", "1.25", 125})
	}
	var released, local, tokens [2]string
	var client vlTestClient
	for i, points := range shards {
		base, c := testoracle.Start(t)
		released[i] = strings.TrimPrefix(base, "http://")
		client = vlTestClient{c}
		db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := db.Close(); err != nil {
				t.Error(err)
			}
		})
		mux := http.NewServeMux()
		tokens[i] = rand.Text()
		RegisterVictoriaRead(mux, db, func(r *http.Request) bool { return r.Header.Get("Authorization") == "Bearer "+tokens[i] })
		edge := httptest.NewServer(mux)
		t.Cleanup(edge.Close)
		local[i] = strings.TrimPrefix(edge.URL, "http://")
		var rows []logdata.Row
		var body bytes.Buffer
		for _, pt := range points {
			ts := start + pt.ms*1e6
			f := map[string]string{"_time": logdata.FormatTime(ts), "_msg": "metric", "host": pt.host}
			if pt.value != "" {
				f["n"] = pt.value
			}
			if pt.host == "left" {
				f["fraction"] = "0.3"
				f["amount"] = "1.38"
				f["ambiguous"] = "1ms"
			}
			if pt.host == "right" {
				f["ambiguous"] = "10"
			}
			if pt.host == "blue" {
				f["optional"] = "ok"
				f["service.cost"] = "0.125"
			}
			if err := json.NewEncoder(&body).Encode(f); err != nil {
				t.Fatal(err)
			}
			f["_stream"] = logdata.Stream(f, []string{"host"})
			f["_stream_id"] = logdata.StreamID(id, f["_stream"])
			rows = append(rows, logdata.Row{Time: ts, Fields: f})
		}
		if err := db.WriteStrict(t.Context(), id, rows); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			if err := db.Flush(); err != nil {
				t.Fatal(err)
			}
		}
		client.post(t, base, "/insert/jsonline?_stream_fields=host", id, body.String(), true)
		client.post(t, base, "/internal/force_flush", id, "", true)
	}
	for _, plain := range []bool{false, true} {
		t.Run(fmt.Sprintf("plain=%t", plain), func(t *testing.T) {
			frontend := func(nodes [2]string) string {
				base, _ := testoracle.StartWithFlags(t, "-storageNode="+strings.Join(nodes[:], ","),
					"-storageNode.bearerToken="+strings.Join(tokens[:], ","), "-insert.disable",
					"-search.allowPartialResponse=false", fmt.Sprintf("-select.disableCompression=%t", plain))
				return base
			}
			reference := frontend(released)
			both := frontend(local)
			mixed := frontend([2]string{local[0], released[1]})
			form := url.Values{"start": {logdata.FormatTime(start)}, "end": {logdata.FormatTime(start + 3e9)}, "allow_partial_response": {"0"}}
			const all = "sum(n) s, avg(n) a, min(n) lo, max(n) hi"
			for _, tc := range []struct{ api, query, extra string }{
				{"query", "* | stats sum(n), avg(n), min(n), max(n)", ""},
				{"query", "* | stats by (host) " + all + " | sort by (host)", ""},
				{"query", "* | stats by (host, optional) count() events, " + all + ", rate() r, count_empty(n) missing, sum_len(n) bytes", ""},
				{"query", "* | stats by (_time:1s offset -250ms, host) " + all, ""},
				{"query", "* | stats sum(fraction), avg(fraction), sum(amount), avg(amount)", ""},
				{"query", "* | stats sum(service.cost), avg(service.cost), min(service.cost), max(service.cost)", ""},
				{"query", "* | stats min(n) if (host:=right), max(n) if (host:=left), sum(n) if (optional:*), avg(n) if (host:=red)", ""},
				{"query", "* | stats by (host) sum(n) if (host:=absent) s, avg(n) if (host:=absent) a, min(n) if (host:=absent) l, max(n) if (host:=absent) h, count() c", ""},
				{"query", "host:=red | stats " + all, ""},
				{"query", "host:=sparse | stats " + all, ""},
				{"query", "host:=absent | stats " + all, ""},
				{"query", "host:=absent | stats by (host) " + all, ""},
				{"stats_query", "* | stats by (host) " + all, ""},
				{"stats_query", "host:=absent | stats " + all, ""},
				{"stats_query", "* | stats sum(absent), avg(absent), min(absent), max(absent)", ""},
				{"stats_query_range", "* | stats by (host, optional) " + all, "step=500ms&offset=125ms"},
				{"stats_query_range", "* | stats " + all + ", count() events", "step=1s&offset=-250ms"},
				{"stats_query_range", "host:=absent | stats " + all, "step=1s"},
			} {
				form.Set("query", tc.query)
				read := func(base string) string {
					t.Helper()
					raw := client.post(t, base, "/select/logsql/"+tc.api, id, form.Encode()+"&"+tc.extra, true)
					return vlStatsResult(t, tc.api, tc.query, raw)
				}
				want := read(reference)
				for name, base := range map[string]string{"local": both, "mixed": mixed} {
					if got := read(base); got != want {
						t.Errorf("%s %s %s %s\n got %.1600s\nwant %.1600s", name, tc.api, tc.query, tc.extra, got, want)
					}
				}
			}
			for _, bad := range []string{"sum(*)", "avg(n, host)", "min(_stream)", "max(_time)", "sum(n) s, quantile(0.5, n) q", "median(n)", "count() n, stddev(n) sd"} {
				form.Set("query", "* | stats "+bad)
				for _, base := range []string{both, mixed} {
					client.post(t, base, "/select/logsql/query", id, form.Encode(), false)
				}
			}
			// A valid second shard must not turn an unsafe value on the
			// first into a successful partial count or total.
			form.Set("query", "* | stats count() events, sum(ambiguous) s")
			for _, base := range []string{both, mixed} {
				req, err := http.NewRequestWithContext(t.Context(), "POST", base+"/select/logsql/query", strings.NewReader(form.Encode()))
				if err != nil {
					t.Fatal(err)
				}
				id.SetHeaders(req.Header)
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				res, err := client.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				raw, err := io.ReadAll(res.Body)
				res.Body.Close()
				if err != nil || res.StatusCode < 400 || !bytes.Contains(raw, []byte(errVLReadData.Error())) {
					t.Fatalf("expected storage refusal, got %s %.500s, %v", res.Status, raw, err)
				}
			}
		})
	}
}
