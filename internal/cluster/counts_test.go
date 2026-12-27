package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/store"
)

var countStart = time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

func countClock() time.Time { return countStart.Add(90 * time.Second) }

func countData(t *testing.T, n int) (*store.DB, []*store.DB) {
	t.Helper()
	openDB := func() *store.DB {
		db, err := store.Open(t.TempDir(), store.Options{Now: countClock, DisableBackground: true, CacheBytes: 8 << 20})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := db.Close(); err != nil {
				t.Error(err)
			}
		})
		return db
	}
	reference := openDB()
	nodes := []*store.DB{openDB(), openDB()}
	input := make([][]logdata.Row, 2)
	all := make([]logdata.Row, 0, n)
	for i := range n {
		// Both peers contribute to each series. Ties, nanosecond bucket
		// edges, sparse keys and overlapping IDs exercise the reducers.
		ns := countStart.Add(time.Duration(i%60)*time.Second + []time.Duration{0, 1, 999999999}[i/60%3]).UnixNano()
		service := []string{"orders", "auth", "gateway"}[i/7%3]
		zone := "z" + strconv.Itoa(i/11%3)
		stream := fmt.Sprintf(`{app=%q,zone=%q}`, service, zone)
		fields := map[string]string{
			"_stream": stream, "_stream_id": logdata.StreamID(tenant, stream), "_time": logdata.FormatTime(ns),
			"_msg": fmt.Sprintf("synthetic request %08d delivered to %s ⚙", i, service),
			"app":  service, "zone": zone, "serial": strconv.Itoa(i), "ms": strconv.Itoa(i % 73), "level": []string{"info", "warn", "error"}[i/5%3],
		}
		if i%7 == 1 {
			fields["detail"] = "sparse\x00column"
		}
		if i%13 == 0 {
			fields["zone"] = "shadow"
		} // Event fields may shadow stream labels.
		row := logdata.Row{Time: ns, Fields: fields}
		input[i%2] = append(input[i%2], row)
		all = append(all, row)
	}
	for i, db := range append(nodes, reference) {
		rows := all
		if i < 2 {
			rows = input[i]
		}
		// Keep a final batch in the WAL. Query both hot and cold storage.
		size := len(rows) * 3 / 4
		for part := range slices.Chunk(rows[:size], 4096) {
			if err := db.Write(t.Context(), tenant, part); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
		for part := range slices.Chunk(rows[size:], 4096) {
			if err := db.Write(t.Context(), tenant, part); err != nil {
				t.Fatal(err)
			}
		}
		other := logdata.Tenant{Account: tenant.Account, Project: tenant.Project + 1}
		if err := db.Write(t.Context(), other, rows[:2]); err != nil {
			t.Fatal(err)
		}
	}
	return reference, nodes
}

type measuredWriter struct {
	http.ResponseWriter
	bytes *atomic.Int64
}

func (w measuredWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w measuredWriter) Write(b []byte) (int, error) {
	n, err := w.ResponseWriter.Write(b)
	w.bytes.Add(int64(n))
	return n, err
}

type measuredPeer struct {
	url                             string
	legacy                          atomic.Bool
	bytes, calls, offered, accepted atomic.Int64
}

func measure(t *testing.T, reader Reader) *measuredPeer {
	t.Helper()
	p := &measuredPeer{}
	mux := http.NewServeMux()
	(&Server{Reader: reader}).Register(mux)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != rpcRoot+"select/scan" {
			t.Errorf("unexpected RPC %q", r.URL.Path)
		}
		p.calls.Add(1)
		if r.Header.Get(reductionHeader) == countVersion {
			p.offered.Add(1)
		}
		// Simulate a v1 reader that ignores the optional request extension.
		if p.legacy.Load() {
			r.Header.Del(reductionHeader)
		}
		mux.ServeHTTP(measuredWriter{w, &p.bytes}, r)
		if w.Header().Get(reductionHeader) == countVersion {
			p.accepted.Add(1)
		}
	}))
	t.Cleanup(s.Close)
	p.url = s.URL
	return p
}

func countClient(t *testing.T, plain bool, peers ...*measuredPeer) *Client {
	t.Helper()
	cfg := Config{Timeout: 5 * time.Second, DisableSelectCompression: plain}
	for _, peer := range peers {
		cfg.Nodes = append(cfg.Nodes, peer.url)
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func countPublic(t *testing.T, source search.Source, policy search.Policy) string {
	t.Helper()
	mux := http.NewServeMux()
	(&search.Server{Source: source, Now: countClock, MaxDuration: 20 * time.Second}).Register(mux)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mux.ServeHTTP(w, r.WithContext(search.WithPolicy(r.Context(), policy)))
	}))
	t.Cleanup(s.Close)
	return s.URL
}

type countCase struct {
	api, q string
	params url.Values
}

func countCall(t *testing.T, base string, tc countCase, code int, partial string) []byte {
	t.Helper()
	v := url.Values{"query": {tc.q}, "start": {countStart.Format(time.RFC3339Nano)}, "end": {countStart.Add(time.Minute).Format(time.RFC3339Nano)}}
	for k, x := range tc.params {
		v[k] = x
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+"/select/logsql/"+tc.api, strings.NewReader(v.Encode()))
	if err != nil {
		t.Fatal(err)
	}
	tenant.SetHeaders(req.Header)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	res, err := (&http.Client{Timeout: 25 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(io.LimitReader(res.Body, 4<<20))
	if err != nil || res.StatusCode != code || code == 200 && (res.Header.Get("VL-Partial-Response") != partial || res.Trailer.Get("X-Open-VLogs-Error") != "") {
		t.Fatalf("%s %s HTTP %d (want %d), partial=%q (want %q): %.350s %v", tc.api, tc.q, res.StatusCode, code, res.Header.Get("VL-Partial-Response"), partial, body, err)
	}
	return body
}

func TestCountsTransfer(t *testing.T) {
	const n = 60000
	ref, shards := countData(t, n)
	left, right := measure(t, shards[0]), measure(t, shards[1])
	c := countClient(t, false, left, right)
	local := countPublic(t, ref, search.Policy{})
	remote := countPublic(t, c, search.Policy{})
	for _, tc := range []countCase{
		{"query", "* | stats count() n", nil},
		{"query", "* | stats by (app) count() n | sort by (app)", nil},
		{"hits", "*", url.Values{"step": {"5s"}, "field": {"app"}}},
		{"query", "* | stats by (app) count(), count(detail), count_empty(detail), sum_len(_msg), rate() | sort by (app)", nil},
	} {
		want := countCall(t, local, tc, 200, "false")
		var sizes []int64
		for _, legacy := range []bool{true, false} {
			left.legacy.Store(legacy)
			right.legacy.Store(legacy)
			before := left.bytes.Load() + right.bytes.Load()
			old := c.Nodes()
			got := countCall(t, remote, tc, 200, "false")
			if !bytes.Equal(got, want) {
				t.Fatalf("%s legacy=%v body %.500s, want %.500s", tc.q, legacy, got, want)
			}
			sizes = append(sizes, left.bytes.Load()+right.bytes.Load()-before)
			for i, after := range c.Nodes() {
				if after.Requests != old[i].Requests+1 || after.Failures != 0 {
					t.Fatalf("probe or retry: %+v", after)
				}
				if legacy && (after.Read-old[i].Read != n/2 || after.ReducedScans != old[i].ReducedScans) ||
					!legacy && (after.Read != old[i].Read || after.ReducedScans != old[i].ReducedScans+1 || after.ReducedRows-old[i].ReducedRows != n/2 || after.ReducedGroups == old[i].ReducedGroups) {
					t.Fatalf("incorrect accounting on legacy=%v: before %+v after %+v", legacy, old[i], after)
				}
			}
		}
		if sizes[1] == 0 || sizes[0] < sizes[1]*50 {
			t.Fatalf("insufficient reduction %v", sizes)
		}
		t.Logf("%s %q rows=%d Snappy RPC response bytes raw=%d reduced=%d ratio=%.1fx", tc.api, tc.q, n, sizes[0], sizes[1], float64(sizes[0])/float64(sizes[1]))
	}
}

func TestCountsFrame(t *testing.T) {
	q := search.CountRequest{Labels: 2, Values: 2}
	input := []ql.CountGroup{
		{Time: math.MinInt64, Labels: []string{"", "A\x00B"}, Values: []uint64{0, math.MaxUint64}},
		{Time: math.MaxInt64, Labels: []string{"\t雪", "y"}, Values: []uint64{311, 211}},
	}
	for _, plain := range []bool{true, false} {
		var b bytes.Buffer
		var w io.Writer = &b
		if plain {
			w = uncompressed{&b}
		}
		if err := writeCounts(w, input, q, 0); err != nil {
			t.Fatal(err)
		}
		kind, data, err := readFrame(&b)
		if err != nil || kind != msgCounts {
			t.Fatal(err)
		}
		got, err := decodeCounts(data, q, 0)
		a, _ := json.Marshal(input)
		z, _ := json.Marshal(got)
		if err != nil || !bytes.Equal(a, z) {
			t.Fatal(got, err)
		}
		for i := 0; i < len(data); i++ {
			if _, err := decodeCounts(data[:i], q, 0); !errors.Is(err, errCorrupt) {
				t.Errorf("accepted truncated payload %d", i)
			}
		}
		if _, err := decodeCounts(append(data, 0), q, 0); !errors.Is(err, errCorrupt) {
			t.Fatal("accepted trailing bytes")
		}
		if _, err := decodeCounts(data, search.CountRequest{Labels: 2, Values: 3}, 0); !errors.Is(err, errCorrupt) {
			t.Fatal("accepted different shape")
		}
	}
}

func TestCountsTree(t *testing.T) {
	ref, shards := countData(t, 6143)
	a, b := measure(t, shards[0]), measure(t, shards[1])
	children := countClient(t, false, a, b)
	mid := measure(t, children)
	root := countClient(t, true, mid) // Uncompressed upstream, compressed downstream.
	local := countPublic(t, ref, search.Policy{})
	tree := countPublic(t, root, search.Policy{})
	edges := func(exact bool) url.Values {
		return url.Values{"step": {"10s"}, "offset": {"2s"}, "start": {countStart.Add(8500*time.Millisecond + 1).Format(time.RFC3339Nano)}, "end": {countStart.Add(23 * time.Second).Format(time.RFC3339Nano)}, "exact_time_range": {strconv.FormatBool(exact)}}
	}
	cases := []countCase{
		{"query", `* | count()`, nil},
		{"query", `* | stats by (zone, _stream) count() n | sort by (zone, _stream)`, nil},
		{"query", `level:=warn | where app:=auth | stats count(detail) sparse, count_empty(detail) empty, sum_len(_msg) bytes, rate() r`, nil},
		{"query", `* | stats by (app) count() if (level:=error) errors, count() switch (case (level:=warn) warnings, default rest) | sort by (app)`, nil},
		{"query", `* | stats by (_time:7s offset 250ms, ms:5, detail) count() n | sort by (_time, ms, detail)`, nil},
		{"query", `* | stats by (app) count() n | sort by (n desc,app) | limit 2 | fields app,n`, nil},
		{"query", `* | stats by (serial) count() n | stats count() groups, sum(n) rows`, nil},
		{"query", `* | stats by (detail) count() n | sort by (detail)`, nil},
		{"query", `level:=missing | stats count() n, sum_len(_msg) bytes, rate() r`, nil},
		{"query", `level:=missing | stats by (app) count() n`, nil},
		{"query", `_time:12s | stats count() n`, nil},
		{"stats_query", `* | stats count() n, rate() r`, url.Values{"extra_filters": {"_time:[2026-06-01T12:00:20Z,2026-06-01T12:00:30Z)"}}},
		{"query", `options(parallel_readers=2) * | stats count() n`, nil},
		{"query", `* | stats by (app) count() n | sort by (app)`, url.Values{"extra_filters": {`{"level":["warn","error"]}`, "ms:>5"}, "extra_stream_filters": {`{"zone":"z1"}`}}},
		{"query", `* | stats by (_stream_id) count() n | sort by (_stream_id)`, nil},
		{"stats_query", `* | stats by (app) count() n, rate() r | sort by (app)`, nil},
		{"stats_query_range", `* | stats by (_time:30s, app) count() n, rate() r | sort by (_time,app)`, edges(true)},
		{"stats_query_range", `* | stats count() n`, edges(false)},
		{"stats_query_range", `* | stats count() n`, edges(true)},
		{"hits", `*`, edges(false)},
		{"hits", `*`, edges(true)},
		{"hits", `app:=missing`, edges(true)},
		{"hits", `* | stats by (level) count() n`, url.Values{"step": {"7s"}, "field": {"zone", "app"}, "fields_limit": {"3"}}},
		{"hits", `level:=warn`, url.Values{"step": {"6s"}, "field": {"detail"}}},
	}
	for _, legacy := range []bool{false, true} {
		b.legacy.Store(legacy)
		var rounded []byte
		for _, tc := range cases {
			before := root.Nodes()[0]
			older := children.Nodes()
			want := countCall(t, local, tc, 200, "false")
			got := countCall(t, tree, tc, 200, "false")
			if !bytes.Equal(got, want) {
				t.Fatalf("%s %q mixed=%v: %.450s vs %.450s", tc.api, tc.q, legacy, got, want)
			}
			if tc.api == "hits" && tc.q == "*" {
				if tc.params.Get("exact_time_range") == "false" {
					rounded = got
				} else if bytes.Equal(rounded, got) {
					t.Fatal("exact window didn't exclude edge events")
				}
			}
			after := root.Nodes()[0]
			if after.ReducedScans-before.ReducedScans != 1 || after.Read != before.Read || after.Requests != before.Requests+1 {
				t.Fatalf("no root reduction for %s %q: %+v %+v", tc.api, tc.q, before, after)
			}
			for i, node := range children.Nodes() {
				wantReduction := !(legacy && i == 1)
				if (node.ReducedScans > older[i].ReducedScans) != wantReduction || node.Requests != older[i].Requests+1 {
					t.Fatalf("unexpected child route %d mixed=%v, %s: %+v %+v", i, legacy, tc.q, older[i], node)
				}
			}
		}
	}
	// A new parent may also sit above a legacy intermediate node.
	mid.legacy.Store(true)
	q := countCase{"query", `app:=auth | stats count() n`, nil}
	before := root.Nodes()[0]
	if !bytes.Equal(countCall(t, tree, q, 200, "false"), countCall(t, local, q, 200, "false")) {
		t.Fatal("legacy intermediary changed the result")
	}
	after := root.Nodes()[0]
	if after.ReducedScans != before.ReducedScans || after.Read <= before.Read || after.Requests != before.Requests+1 {
		t.Fatal("expected one legacy scan")
	}
}

func TestCountsFallback(t *testing.T) {
	ref, shards := countData(t, 1639)
	a, b := measure(t, shards[0]), measure(t, shards[1])
	c := countClient(t, false, a, b)
	local, remote := countPublic(t, ref, search.Policy{}), countPublic(t, c, search.Policy{})
	for _, tc := range []countCase{
		{"query", `* | stats by (app) count() n, sum(ms) total | sort by (app)`, nil},
		{"query", `* | stats count_uniq(serial), median(ms)`, nil},
		{"query", `* | keep level | stats count(level) n`, nil},
		{"query", `app:in(serial:=11 | fields app) | stats count() n`, nil},
		// The selector is relative to the historical end. Extra filters
		// use the original wall clock, which a single-clock shard cannot
		// reconstruct for a reduced scan.
		{"query", `_time:45s | stats count() n, rate() r`, url.Values{"extra_filters": {"_time:50s"}}},
		{"stats_query_range", `* | stats count() n`, url.Values{"extra_filters": {"_time:50s"}, "step": {"10s"}}},
		{"query", `options(time_offset=2s) * | stats count() n`, nil},
		{"query", `options(global_filter=(app:=auth)) * | stats count() n`, nil},
		{"query", `* | stats by (app) count() n`, url.Values{"hidden_fields_filters": {"app"}}},
		{"query", `* | stats count() n`, url.Values{"extra_filters": {`app:in(serial:=3 | fields app)`}}},
		{"hits", `* | fields level, _time`, url.Values{"step": {"6s"}, "field": {"level"}}},
		{"hits", `*`, url.Values{"step": {"5s"}, "field": {"app", "app"}}},
	} {
		want := countCall(t, local, tc, 200, "false")
		got := countCall(t, remote, tc, 200, "false")
		if !bytes.Equal(got, want) {
			t.Fatalf("%s fallback mismatch %.220s %.220s", tc.q, got, want)
		}
		if a.offered.Load() != 0 || b.offered.Load() != 0 {
			t.Fatalf("offered unsupported reduction for %q", tc.q)
		}
	}
	policy := search.Policy{Filters: []string{`app:=auth`}, Hidden: []string{"zone"}}
	local, remote = countPublic(t, ref, policy), countPublic(t, c, policy)
	for _, tc := range []countCase{
		{"query", `* | stats by (app, _stream) count() n | sort by (app,_stream)`, nil},
		{"hits", `*`, url.Values{"step": {"5s"}, "field": {"app", "zone"}}},
	} {
		want := countCall(t, local, tc, 200, "false")
		got := countCall(t, remote, tc, 200, "false")
		if !bytes.Equal(got, want) || bytes.Contains(got, []byte("orders")) || bytes.Contains(got, []byte("shadow")) || !bytes.Contains(got, []byte("auth")) {
			t.Fatalf("policy mismatch %.240s %.240s", got, want)
		}
		if a.offered.Load() != 0 || b.offered.Load() != 0 {
			t.Fatal("sent policy to a peer")
		}
	}
}

func TestCountsUnavailable(t *testing.T) {
	_, shards := countData(t, 127)
	a, b := measure(t, shards[0]), measure(t, shards[1])
	backend := countClient(t, false, a, b)
	mid := measure(t, backend)
	root := countClient(t, false, mid)
	leaf := countPublic(t, shards[0], search.Policy{})
	one := countPublic(t, backend, search.Policy{})
	two := countPublic(t, root, search.Policy{})
	if err := shards[1].Close(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []countCase{
		{"query", `* | stats count() n`, url.Values{}},
		{"stats_query_range", `* | stats count() n`, url.Values{"step": {"1m"}}},
		{"hits", `*`, url.Values{"step": {"5s"}, "field": {"level"}}},
	} {
		expect := countCall(t, leaf, tc, 200, "false")
		for _, front := range []string{one, two} {
			tc.params.Set("allow_partial_response", "false")
			countCall(t, front, tc, 502, "")
			tc.params.Set("allow_partial_response", "true")
			got := countCall(t, front, tc, 200, "true")
			if !bytes.Equal(got, expect) {
				t.Fatalf("partial answer %.220s, want %.220s", got, expect)
			}
		}
	}
	if err := shards[0].Close(); err != nil {
		t.Fatal(err)
	}
	for _, front := range []string{one, two} {
		countCall(t, front, countCase{"query", `* | stats count() n`, url.Values{"allow_partial_response": {"true"}}}, 502, "")
	}
}

func TestCountsProtocolMismatch(t *testing.T) {
	for _, mode := range []string{"stripped", "stripped-empty", "mixed", "raw-terminal", "unknown-version", "reused-count", "truncated", "error-after-data", "unexpected-partial"} {
		t.Run(mode, func(t *testing.T) {
			var requests atomic.Int64
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				if r.Header.Get(reductionHeader) != countVersion {
					t.Error("missing reduction negotiation")
				}
				w.Header().Set("Content-Type", mime)
				w.Header().Set(versionHeader, wireVersion)
				if !strings.HasPrefix(mode, "stripped") {
					w.Header().Set(reductionHeader, countVersion)
				}
				if mode == "unknown-version" {
					w.Header().Set(reductionHeader, "counts-other")
				}
				done := countsEnd{Version: countVersion, Found: 9, Groups: 1}
				if mode == "stripped-empty" {
					_ = writeJSON(w, msgCountsEnd, countsEnd{Version: countVersion})
					return
				}
				groups := []ql.CountGroup{{Values: []uint64{9}}}
				q := search.CountRequest{Values: 1}
				_ = writeCounts(w, groups, q, 0)
				switch mode {
				case "mixed":
					_ = writeRows(w, []logdata.Row{event(3)})
				case "raw-terminal":
					_ = writeJSON(w, msgEnd, completion{})
					return
				case "truncated":
					return
				case "reused-count":
					_ = writeCounts(w, groups, q, 0)
				case "error-after-data":
					_ = writeJSON(w, msgError, completion{Error: "stopped"})
					return
				case "unexpected-partial":
					done.Stats.Partial = true
				}
				_ = writeJSON(w, msgCountsEnd, done)
			}))
			t.Cleanup(s.Close)
			c := countClient(t, false, &measuredPeer{url: s.URL})
			front := countPublic(t, c, search.Policy{})
			body := countCall(t, front, countCase{"query", `* | stats count() n`, nil}, 502, "")
			if requests.Load() != 1 || bytes.Contains(body, []byte(`"n":"9"`)) {
				t.Fatal("unexpected partial publish or replay")
			}
		})
	}
}

type waitingReader struct {
	Reader
	started, stopped chan struct{}
}

func (r *waitingReader) Scan(ctx context.Context, _ logdata.Tenant, _ store.ScanOptions, _ func([]logdata.Row) error) error {
	close(r.started)
	<-ctx.Done()
	close(r.stopped)
	return ctx.Err()
}

func TestCountsCancellation(t *testing.T) {
	for _, deadline := range []bool{false, true} {
		worker := &waitingReader{started: make(chan struct{}), stopped: make(chan struct{})}
		leaf := measure(t, worker)
		middle := countClient(t, false, leaf)
		intermediate := measure(t, middle)
		root := countClient(t, false, intermediate)
		front := countPublic(t, root, search.Policy{})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		v := url.Values{"query": {"* | stats count() n"}}
		if deadline {
			v.Set("timeout", "500ms")
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, front+"/select/logsql/query?"+v.Encode(), nil)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			r, err := http.DefaultClient.Do(req)
			if err == nil {
				defer r.Body.Close()
				if !deadline || r.StatusCode != http.StatusGatewayTimeout {
					err = fmt.Errorf("unexpected HTTP %d", r.StatusCode)
				}
			}
			done <- err
		}()
		select {
		case <-worker.started:
		case <-time.After(3 * time.Second):
			t.Fatal("leaf did not receive scan")
		}
		if !deadline {
			cancel()
		}
		select {
		case <-worker.stopped:
		case <-time.After(3 * time.Second):
			t.Fatal("cancellation did not reach the leaf")
		}
		err = <-done
		if deadline && err != nil || !deadline && !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		cancel()
		until := time.Now().Add(3 * time.Second)
		for _, c := range []*Client{middle, root} {
			for c.Nodes()[0].Active != 0 && time.Now().Before(until) {
				time.Sleep(time.Millisecond)
			}
			n := c.Nodes()[0]
			if n.Requests != 1 || n.Active != 0 || n.ReducedScans != 0 || len(c.nodes[0].slots) != 0 {
				t.Fatalf("unclean cancellation %+v", n)
			}
		}
	}
}

func TestCountsBudget(t *testing.T) {
	ref, shards := countData(t, 2048)
	a, b := measure(t, shards[0]), measure(t, shards[1])
	c := countClient(t, false, a, b)
	for _, source := range []search.Source{ref, c} {
		for _, q := range []string{"* | stats by (serial) count() n", "* | stats by (app) count() n"} {
			p, err := search.Compile(t.Context(), source, search.Request{Query: q, Tenant: tenant, Now: countClock(), MaxBytes: 16 << 10})
			if err != nil {
				t.Fatal(err)
			}
			got, err := p.Collect()
			if strings.Contains(q, "serial") {
				if err == nil || !strings.Contains(err.Error(), "budget") || len(got.Rows) != 0 {
					t.Fatalf("unbounded group count: %d rows, %v", len(got.Rows), err)
				}
			} else if err != nil || len(got.Rows) != 3 || p.Found != 2048 || p.Stats.RowsRead != 2048 {
				t.Fatalf("aggregate after rejection: %v %+v %d rows", err, p.Stats, len(got.Rows))
			}
		}
		mux := http.NewServeMux()
		(&search.Server{Source: source, Now: countClock, MaxMemory: 16 << 10}).Register(mux)
		public := httptest.NewServer(mux)
		t.Cleanup(public.Close)
		countCall(t, public.URL, countCase{"hits", "*", url.Values{"step": {"5s"}, "field": {"serial"}}}, 422, "")
	}
}

func TestCountsDeclined(t *testing.T) {
	_, shards := countData(t, 73)
	child := measure(t, shards[0])
	c := countClient(t, false, child)
	base := search.CountRequest{Selector: "*", Stats: "stats count() n", Values: 1, Now: countClock().UnixNano()}
	for i, mutate := range []func(*search.CountRequest){
		func(q *search.CountRequest) { q.Selector = "app:in(* | fields app)" },
		func(q *search.CountRequest) { q.Extra = []string{"app:in(* | fields app)"} },
		func(q *search.CountRequest) { q.Stats = "count() if (app:in(* | fields app))" },
		func(q *search.CountRequest) { q.Stats = "stats sum(ms)" },
		func(q *search.CountRequest) { q.Stats = "stats count() n | limit 1" },
		func(q *search.CountRequest) { q.Values = 2 },
		func(q *search.CountRequest) { q.Values = 17 },
		func(q *search.CountRequest) { q.Stats = ""; q.Step = -1 },
		func(q *search.CountRequest) { q.Selector = strings.Repeat("a", 65537) },
	} {
		q := base
		mutate(&q)
		n := 0
		found, err := c.ScanCounts(t.Context(), tenant, store.ScanOptions{}, q, func(rows []ql.Row) error { n += len(rows); return nil }, func([]ql.CountGroup) error { return errors.New("accepted unsupported plan") })
		if err != nil || found != 0 || n != 37 || child.calls.Load() != int64(i+1) || child.accepted.Load() != 0 {
			t.Fatalf("instruction %d, expected one raw scan: found=%d rows=%d err=%v", i, found, n, err)
		}
	}
	// Extending a nearly full request must leave its baseline usable.
	near := request{Scan: store.ScanOptions{Columns: []string{strings.Repeat("x", maxRequestHeader-1024)}}, Reduce: &base}
	near.Reduce.Selector = strings.Repeat("y", 2048)
	var b bytes.Buffer
	if err := writeRequest(&b, &near); err != nil || near.Reduce != nil {
		t.Fatalf("did not fall back near header limit: %v", err)
	}
	if k, _, err := readBoundedFrame(&b, maxRequestHeader); err != nil || k != msgRequest {
		t.Fatal("original scan no longer fits", err)
	}
}

func FuzzCountPayload(f *testing.F) {
	var b bytes.Buffer
	q := search.CountRequest{Labels: 2, Values: 1}
	if err := writeCounts(&b, []ql.CountGroup{{Time: 1, Labels: []string{"", "app"}, Values: []uint64{157}}}, q, 0); err != nil {
		f.Fatal(err)
	}
	_, seed, _ := readFrame(&b)
	f.Add(seed)
	f.Add([]byte{0, 0, 255, 255})
	f.Fuzz(func(t *testing.T, p []byte) {
		if len(p) < 4 || len(p) > 1<<18 {
			return
		}
		q := search.CountRequest{Labels: int(p[2]), Values: int(p[3])}
		groups, err := decodeCounts(p, q, 0)
		if err != nil {
			return
		}
		var buf bytes.Buffer
		if err := writeCounts(&buf, groups, q, 0); err != nil {
			t.Fatal(err)
		}
		k, data, err := readFrame(&buf)
		if err != nil || k != msgCounts || buf.Len() != 0 {
			t.Fatal("invalid count encoding")
		}
		again, err := decodeCounts(data, q, 0)
		if err != nil || len(again) != len(groups) {
			t.Fatal("invalid count decoding")
		}
		for i, item := range groups {
			if again[i].Time != item.Time || !slices.Equal(again[i].Labels, item.Labels) || !slices.Equal(again[i].Values, item.Values) {
				t.Fatal("count state changed")
			}
		}
	})
}
