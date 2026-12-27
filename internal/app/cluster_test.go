package app

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/cluster"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

type node struct {
	app    *App
	server *httptest.Server
}

func leaf(t *testing.T, c Config) *node {
	a := database(t, c)
	srv := httptest.NewServer(a)
	t.Cleanup(srv.Close)
	return &node{a, srv}
}
func frontend(t *testing.T, cfg Config, leaves ...*node) *node {
	t.Helper()
	nodes := cluster.Config{Timeout: 3 * time.Second}
	for _, leaf := range leaves {
		nodes.Nodes = append(nodes.Nodes, leaf.server.URL)
	}
	rpc, err := cluster.New(nodes)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rpc.Close)
	cfg.Cluster = rpc
	a, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Close() })
	srv := httptest.NewServer(a)
	t.Cleanup(srv.Close)
	return &node{a, srv}
}
func records(n int, now time.Time) string {
	var b strings.Builder
	for i := range n {
		row := map[string]string{"_time": now.Add(time.Duration(i) * time.Millisecond).Format(time.RFC3339Nano), "_msg": fmt.Sprintf("log row %05d", i), "service": []string{"payment", "orders", "auth"}[i%3], "ms": strconv.Itoa(i), "session": strconv.Itoa(i / 5)}
		json.NewEncoder(&b).Encode(row)
	}
	return b.String()
}
func checkNode(t *testing.T, a *node, want int64) {
	if n := a.app.cfg.DB.Status().Rows; n != want {
		t.Errorf("%d, expected %d stored", n, want)
	}
}

func TestClusterVsSingle(t *testing.T) {
	ac := Config{DisableInsert: true, DisableSelect: true, EnableRPCDelete: true}
	left, right := leaf(t, ac), leaf(t, ac)
	front := frontend(t, Config{EnableDelete: true}, left, right)
	parent := frontend(t, Config{}, front)
	single := leaf(t, Config{})
	customer := logdata.Tenant{Account: 2, Project: 8}
	events := records(1371, time.Now().UTC().Truncate(10*time.Minute).Add(-time.Minute))
	for _, n := range []*node{parent, single} {
		request{tenant: customer, path: lineURL + "?_stream_fields=service", method: "POST", body: events}.call(t, n.app, 200)
		request{path: lineURL, method: "POST", body: jsonEvent("foreign")}.call(t, n.app, 200)
		request{path: "/internal/force_flush", method: "POST"}.call(t, n.app, 200)
	}
	checkNode(t, left, 686)
	checkNode(t, right, 686)
	if got, want := get(t, parent.app, "/select/tenant_ids"), get(t, single.app, "/select/tenant_ids"); got != want {
		t.Fatalf("tenant set %s vs %s", got, want)
	}
	for _, tc := range []struct{ q, params string }{
		{"*", "&limit=13&offset=2"},
		{"*", "&limit=56&offset=2&sort_direction=asc"},
		{"service:orders | fields service, _time, ms | sort by (ms desc) | limit 12", ""},
		{"* | stats by (service) count(), quantile(0.95, ms) as p95, count_uniq(session) as visitors | sort by (service)", ""},
		{"* | top 2 (service)", ""},
		{"session:in(ms:=112 | fields session) | sort by (_time)", ""},
		{"ms:=114 | stream_context before 3 after 4", ""},
		{"* | stats count() as n", "&extra_filters=ms%3A%3E500"},
		{"options(parallel_readers=2048) * | stats count() as n", ""},
		{"options(concurrency=2000) * | stats count() as n", ""},
	} {
		path := queryURL + url.QueryEscape(tc.q) + tc.params
		req := request{path: path, tenant: customer}
		got := req.call(t, parent.app, 200)
		want := req.call(t, single.app, 200)
		if got.Body.String() != want.Body.String() {
			t.Errorf("%s%s: %.210s vs %.210s", tc.q, tc.params, got.Body.String(), want.Body.String())
		}
		if got.Header().Get("VL-Partial-Response") != "false" {
			t.Error(got.Header())
		}
	}
	for _, ep := range []string{"streams", "stream_ids", "field_names", "stream_field_names", "stream_field_values?field=service", "field_values?field=service", "facets?max_values_per_field=5"} {
		p := "/select/logsql/" + ep
		if strings.Contains(p, "?") {
			p += "&"
		} else {
			p += "?"
		}
		r := request{path: p + "query=*", tenant: customer}
		got, want := r.call(t, parent.app, 200).Body.String(), r.call(t, single.app, 200).Body.String()
		if got != want {
			t.Errorf("%s: %.240s vs %.240s", ep, got, want)
		}
	}
	request{path: "/delete/run_task?filter=service:orders", method: "POST", tenant: customer}.call(t, front.app, 200)
	waitForDeletes(t, front.app, customer)
	if got := (request{path: queryURL + url.QueryEscape("* | count() as n"), tenant: customer}).call(t, front.app, 200).Body.String(); !strings.Contains(got, "914") {
		t.Fatal(got)
	}
	if !strings.Contains(get(t, parent.app, queryURL+"*"), "foreign") {
		t.Fatal("deleted other tenant")
	}
}

func TestClusterReductionMetrics(t *testing.T) {
	hub := frontend(t, Config{}, leaf(t, Config{}), leaf(t, Config{}))
	request{path: lineURL, method: "POST", body: records(24, time.Now().Add(-time.Minute))}.call(t, hub.app, 200)
	request{path: queryURL + url.QueryEscape("* | stats by (service) count() as n")}.call(t, hub.app, 200)
	snapshot := get(t, hub.app, "/metrics")
	for _, id := range []string{"0", "1"} {
		for name, value := range map[string]int{"events_read": 0, "reduced_scans": 1, "reduced_groups": 3, "reduced_rows": 12} {
			want := fmt.Sprintf("open_vlogs_node_%s_total{node=%q} %d\n", name, id, value)
			if !strings.Contains(snapshot, want) {
				t.Errorf("missing metric %q", want)
			}
		}
	}
}

func TestClusterFailurePolicy(t *testing.T) {
	left, right := leaf(t, Config{}), leaf(t, Config{})
	// Exercise a failed dial, which is safe to reroute. Reusing a stale
	// connection after Server.Close can instead look like a lost ACK.
	// TestDoNotReplayAmbiguousWrites covers that separate failure policy.
	left.server.Config.SetKeepAlivesEnabled(false)
	front := frontend(t, Config{}, left, right)
	parent := frontend(t, Config{}, front)
	put := func(n int, want int) {
		request{path: lineURL, method: "POST", body: records(n, time.Now().Add(-time.Minute))}.call(t, front.app, want)
	}
	put(10, 200)
	checkNode(t, left, 5)
	checkNode(t, right, 5)
	left.server.Close()
	put(20, 200)
	checkNode(t, right, 25)
	for _, n := range []*node{front, parent} {
		for _, spec := range []struct {
			q, stringExtra string
			code           int
		}{
			{"*", "", 502},
			{"* | stats count() as n", "&allow_partial_response=true", 200},
			{"options(allow_partial_response=true) * | stats count() as n", "&allow_partial_response=false", 200},
			{"options(allow_partial_response=false) *", "&allow_partial_response=true", 502},
		} {
			w := request{path: queryURL + url.QueryEscape(spec.q) + spec.stringExtra}.call(t, n.app, spec.code)
			if spec.code == 200 && (!strings.Contains(w.Body.String(), "25") || w.Header().Get("VL-Partial-Response") != "true") {
				t.Errorf("wrong partial response: %s %s", w.Header(), w.Body)
			}
		}
	}
	nodes := front.app.cfg.Cluster.Nodes()
	if nodes[0].Rerouted != 10 || nodes[0].State != "unavailable" || nodes[1].Inserted != 25 {
		t.Error(nodes)
	}
	right.server.Close()
	put(1, 503)
	request{path: queryURL + "*&allow_partial_response=true"}.call(t, front.app, 502)
}

func TestClusterTail(t *testing.T) {
	left, right := leaf(t, Config{}), leaf(t, Config{})
	front := frontend(t, Config{}, left, right)
	put := func(s string) { request{method: "POST", path: lineURL, body: s}.call(t, front.app, 200) }
	put(jsonEvent("past1") + "\n" + jsonEvent("past2"))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	r, _ := http.NewRequestWithContext(ctx, "GET", front.server.URL+"/select/logsql/tail?query=_time:5m&start_offset=20&offset=0&refresh_interval=10ms", nil)
	response, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		b, _ := io.ReadAll(response.Body)
		t.Fatalf("tail %d: %s", response.StatusCode, b)
	}
	put(jsonEvent("new") + "\n" + jsonEvent("new"))
	reader := bufio.NewReader(response.Body)
	var got []string
	for range 4 {
		line, err := reader.ReadBytes('\n')
		if err != nil {
			t.Fatal(err)
		}
		var item map[string]string
		if err := json.Unmarshal(line, &item); err != nil {
			t.Fatal(err)
		}
		got = append(got, item["_msg"])
	}
	slices.Sort(got)
	if !slices.Equal(got, []string{"new", "new", "past1", "past2"}) {
		t.Fatal(got)
	}
	cancel()
	deadline := time.Now().Add(time.Second)
	for _, leaf := range []*node{left, right} {
		for leaf.app.cfg.DB.Status().Subscribers != 0 {
			if time.Now().After(deadline) {
				t.Fatal("subscriber leak")
			}
			time.Sleep(time.Millisecond)
		}
	}
}
