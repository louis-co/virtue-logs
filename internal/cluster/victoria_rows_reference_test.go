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
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

// Compare released select frontends over identical shard boundaries.
// Replace one released leaf, keeping the other live even during errors.
func TestVictoriaReadRowsShards(t *testing.T) {
	left, c := testoracle.Start(t)
	right, _ := testoracle.Start(t)
	post := vlTestClient{c}.post
	db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	token := rand.Text()
	mux := http.NewServeMux()
	RegisterVictoriaRead(mux, db, func(r *http.Request) bool { return r.Header.Get("Authorization") == "Bearer "+token })
	var stall atomic.Bool
	canceled := make(chan struct{}, 1)
	edge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if stall.Load() {
			_, _ = io.Copy(io.Discard, r.Body)
			select {
			case <-r.Context().Done():
				select {
				case canceled <- struct{}{}:
				default:
				}
			case <-time.After(2 * time.Second):
				http.Error(w, "stall expired", http.StatusGatewayTimeout)
			}
			return
		}
		mux.ServeHTTP(w, r)
	}))
	t.Cleanup(edge.Close)
	start := time.Now().UTC().Truncate(time.Second).Add(-time.Minute).UnixNano()
	id := logdata.Tenant{Account: 258, Project: 7}
	type point struct {
		ns           int64
		host, n, tag string
	}
	duplicate := point{0, "red", "-2", "a2"}
	for i, shard := range [][]point{
		{{-1, "outside", "-100", "x"}, duplicate, duplicate, {1, "blue", "10", "a10"}, {2, "red", "-10", "a-2"},
			{3, "red", "0", "a"}, {4, "green", "2", "a0"}, {5, "blue", "1.25", "a b"}, {6, "green", "-1.5", "a-10"},
			{7, "blue", "", "aa"}, {8, "amber", "-2.5", "A"}, {9, "amber", "-1.25", "a_x"}},
		{duplicate, {10, "blue", "-12.5", "a2"}, {11, "green", "10", "a10"}, {12, "red", "", "A"},
			{13, "amber", "2", "aa"}, {14, "red", "-2", "a-2"}, {15, "blue", "1.25", "a"}, {16, "green", "0", "a0"},
			{1e9, "outside", "100", "y"}},
	} {
		// A separate time window forces a numeric block on the released
		// left leaf. Keep a safe key for positive comparisons, including
		// a decimal count above 127 and the same group on both shards.
		if i == 0 {
			for j := range 16 {
				shard = append(shard, point{2e9 + int64(j), "typed", fmt.Sprint(j - 8), "typed"})
			}
			for range 130 {
				shard = append(shard, point{2e9, "typed", "-8", "typed"})
			}
		} else {
			shard = append(shard, point{2e9, "typed", "-8", "typed"})
		}
		var body bytes.Buffer
		var rows []logdata.Row
		for _, pt := range shard {
			ts := start + pt.ns
			f := map[string]string{"_time": logdata.FormatTime(ts), "_msg": "event", "host": pt.host, "service.name": pt.tag, "mixed": pt.host}
			if i == 0 {
				f["leaf"] = "left"
			}
			if pt.n != "" {
				f["n"] = pt.n
				if pt.ns%2 == 0 {
					f["mixed"] = pt.n
				}
			}
			if pt.host == "green" {
				f["optional"] = "yes"
			}
			if pt.host == "typed" && i == 0 {
				f["unsafe"] = pt.n
				if pt.n == "-8" {
					f["unsafe"] = "0.3"
				}
			} else if pt.ns == 1 {
				f["unsafe"] = "0.3"
			} else {
				f["unsafe"] = "2"
			}
			if err := json.NewEncoder(&body).Encode(f); err != nil {
				t.Fatal(err)
			}
			f["_stream"] = logdata.Stream(f, []string{"host"})
			f["_stream_id"] = logdata.StreamID(id, f["_stream"])
			rows = append(rows, logdata.Row{Time: ts, Fields: f})
		}
		base := []string{left, right}[i]
		post(t, base, "/insert/jsonline?_stream_fields=host", id, body.String(), true)
		post(t, base, "/internal/force_flush", id, "", true)
		if i == 0 {
			if err := db.WriteStrict(t.Context(), id, rows); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, plain := range []bool{false, true} {
		t.Run(fmt.Sprintf("plain=%t", plain), func(t *testing.T) {
			if plain {
				if err := db.Flush(); err != nil {
					t.Fatal(err)
				}
			}
			frontend := func(first string) string {
				base, _ := testoracle.StartWithFlags(t, "-storageNode="+strings.TrimPrefix(first, "http://")+","+strings.TrimPrefix(right, "http://"),
					"-storageNode.bearerToken="+token+","+token, "-insert.disable", "-search.allowPartialResponse=false", fmt.Sprintf("-select.disableCompression=%t", plain))
				return base
			}
			reference, mixed := frontend(left), frontend(edge.URL)
			const path = "/select/logsql/query"
			form := url.Values{"start": {logdata.FormatTime(start)}, "end": {logdata.FormatTime(start + 1e9)}, "allow_partial_response": {"0"}}
			compare := func(query string) {
				t.Helper()
				form.Set("query", query)
				read := func(base string) []string {
					t.Helper()
					rows := vlTestRows(t, post(t, base, path, id, form.Encode(), true))
					if strings.Contains(query, " | uniq ") && !strings.Contains(query, " | sort ") {
						slices.Sort(rows)
					}
					return rows
				}
				want, got := read(reference), read(mixed)
				if !slices.Equal(got, want) {
					t.Errorf("%s\n got %s\nwant %s", query, got, want)
				}
			}
			for _, query := range []string{
				"* | sort by (n) | fields n",
				"* | sort by (_time desc) desc limit 6 | fields _time, n",
				"* | sort by (_time, n desc) desc limit 5 | fields _time, n",
				"* | fields _msg, _time | sort by (_msg, _time) limit 7",
				"* | fields n | sort by (n desc) limit 6",
				"* | fields n, host, _time | sort by (n, _time desc) limit 8",
				"* | sort by (n, _time) desc offset 2 limit 6 | fields host, n",
				"* | sort by (host, n desc, _time) | fields _time, n, host",
				"* | sort by (host desc, n, _time) desc | fields _time, n, host",
				"* | sort by (n desc) desc limit 7 | fields n",
				"* | sort by (service.name) | fields service.name",
				"* | sort by (service.name) limit 8 | fields service.name",
				"* | sort by (mixed desc) limit 6 | fields mixed",
				"* | fields service.name | sort by (service.name desc) | limit 7",
				"* | fields mixed | sort by (mixed) limit 13",
				"* | sort by (optional, _time) | fields host, _time, optional",
				"* | fields host | sort by (host) limit 5",
				"host:=red | sort by (n, _time) | fields _time",
				"host:=absent | sort by (host) limit 3",
				"* | uniq by (host)",
				"* | uniq by (n) with hits",
				"* | uniq by (host, optional, n) with hits",
				"* | uniq by (optional) with hits",
				"* | uniq by (absent) with hits",
				"* | uniq by (service.name, host)",
				"* | uniq by (_time, host) with hits",
				"* | fields host | uniq by (host) with hits | sort by (hits desc, host) limit 2",
				"host:=absent | uniq by (host) with hits",
				"* | top 3 by (host)",
				"* | top 5 by (_time) rank",
				"* | top 2 by (host, optional) rank",
				"* | top 7 by (n) rank",
				"* | top by (service.name, host)",
				"* | top 5 by (optional, n) rank",
				"* | fields host | top 2 by (host)",
				"host:=absent | top by (host)",
			} {
				compare(query)
			}
			// An unsorted limit can finish on the healthy released shard
			// before the failing shard responds. Restrict those probes to
			// rows that only exist on the replaced leaf.
			for _, query := range []string{
				"leaf:=left | limit 2", "leaf:=left | uniq by (host) limit 2",
				"leaf:=left | uniq by (host) with hits limit 2", "* | sort by (_stream_id)",
				"host:in(* | fields host) | sort by (n)",
			} {
				form.Set("query", query)
				post(t, mixed, path, id, form.Encode(), false)
			}
			failure := func(query, reason string) {
				t.Helper()
				form.Set("query", query)
				req, err := http.NewRequestWithContext(t.Context(), "POST", mixed+path, strings.NewReader(form.Encode()))
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				id.SetHeaders(req.Header)
				res, err := c.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer res.Body.Close()
				raw, err := io.ReadAll(res.Body)
				if err != nil || res.StatusCode < 400 || !bytes.Contains(raw, []byte(reason)) {
					t.Fatalf("%s: expected %q, got %s %.600s, %v", query, reason, res.Status, raw, err)
				}
			}
			for _, query := range []string{"* | sort by (unsafe) desc limit 1", "* | uniq by (unsafe)", "* | top by (unsafe)"} {
				failure(query, errVLReadData.Error())
			}
			stall.Store(true)
			form.Set("timeout", "150ms")
			failure("* | sort by (n) limit 2", "timeout")
			select {
			case <-canceled:
			case <-time.After(time.Second):
				t.Fatal("frontend did not cancel stalled storage request")
			}
			stall.Store(false)
			form.Del("timeout")
			compare("* | sort by (n) limit 6 | fields n")

			form.Set("start", logdata.FormatTime(start+2e9))
			form.Set("end", logdata.FormatTime(start+3e9))
			compare("* | fields n | sort by (n desc) limit 9")
			compare("* | uniq by (n) with hits")
			compare("* | top 3 by (n) rank")
			form.Set("query", "* | uniq by (unsafe) with hits")
			released := vlTestRows(t, post(t, reference, path, id, form.Encode(), true))
			if !slices.Contains(released, `{"hits":"131","unsafe":"0.30000000000000004"}`) {
				t.Fatalf("expected numeric block normalization, got %v", released)
			}
			failure(form.Get("query"), errVLReadData.Error())
		})
	}
}
