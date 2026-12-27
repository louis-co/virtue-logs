package search

import (
	"bufio"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
)

var fixed = time.Date(2026, 6, 1, 12, 2, 0, 0, time.UTC)
var customer = logdata.Tenant{Account: 7, Project: 9}

type fixture struct {
	db  *store.DB
	in  *ingest.Server
	mux *http.ServeMux
	srv *Server
}

func setup(t *testing.T) *fixture {
	t.Helper()
	now := func() time.Time { return fixed }
	db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true, Now: now})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	f := &fixture{db: db, in: &ingest.Server{Write: db.Write, Now: now}, mux: http.NewServeMux(), srv: &Server{Source: db, Now: now}}
	f.srv.Register(f.mux)
	f.in.RegisterJSON(f.mux)
	for _, a := range []struct {
		delta                      time.Duration
		app, level, ms, trace, msg string
	}{
		{1, "cart", "info", "5", "t1", "start order 81"},
		{2, "cart", "error", "210", "t1", "payment error order 81"},
		{15 * time.Second, "mail", "warn", "20", "t1", "Error queued"},
		{30 * time.Second, "cart", "info", "9", "t1", "recovered order 81"},
		{time.Minute, "mail", "info", "", "t2", "errors=0 bytes=42"},
		{90 * time.Second, "cart", "error", "500", "t3", "upstream error, try \"retry\"\nthen fail"},
	} {
		b := f.in.NewBatch(t.Context(), "fixture", customer, ingest.Options{StreamFields: []string{"app", "zone"}})
		err = b.Add(ingest.Record{Timestamp: fixed.Add(-2*time.Minute + a.delta).UnixNano(), Fields: map[string]string{"_msg": a.msg, "level": a.level, "app": a.app, "zone": "eu", "ms": a.ms, "trace": a.trace, "secret": "private", "password.x": "hidden"}})
		if err != nil {
			t.Fatal(err)
		}
		if err = b.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	f.write(t, logdata.Tenant{Account: 7, Project: 10}, "another tenant", fixed.UnixNano())
	if err = db.Flush(); err != nil {
		t.Fatal(err)
	}
	return f
}
func (f *fixture) write(t *testing.T, tenant logdata.Tenant, msg string, ts int64) {
	t.Helper()
	b := f.in.NewBatch(t.Context(), "test", tenant, ingest.Options{})
	err := b.Add(ingest.Record{Timestamp: ts, Fields: map[string]string{"_msg": msg}})
	if err != nil {
		t.Fatal(err)
	}
	if err = b.Flush(); err != nil {
		t.Fatal(err)
	}
}
func (f *fixture) request(t *testing.T, endpoint string, v url.Values) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest("POST", "/select/logsql/"+endpoint, strings.NewReader(v.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	customer.SetHeaders(r.Header)
	w := httptest.NewRecorder()
	f.mux.ServeHTTP(w, r)
	return w
}
func (f *fixture) query(t *testing.T, q string, extra ...string) string {
	t.Helper()
	v := url.Values{"query": {q}}
	for i := 0; i < len(extra); i += 2 {
		v.Add(extra[i], extra[i+1])
	}
	w := f.request(t, "query", v)
	if w.Code != 200 {
		t.Fatalf("%s: %d %s", q, w.Code, w.Body.String())
	}
	return w.Body.String()
}
func lines(data string) []string {
	if data == "" {
		return nil
	}
	return strings.Split(strings.TrimSuffix(data, "\n"), "\n")
}

func TestQueryPipeline(t *testing.T) {
	f := setup(t)
	for _, tc := range []struct {
		q        string
		n        int
		contains string
	}{
		{"*", 6, "payment error"},
		{`{app="cart"} level:error`, 2, "payment error"},
		{"error", 2, "payment error"},
		{"i(error)", 3, "Error queued"},
		{"ms:>200", 2, "payment error"},
		{"_time:1m", 2, "errors=0"},
		{"trace:=t1 | fields _msg, level | sort by (level)", 4, `{"_msg":"payment error order 81","level":"error"}`},
		{"* | stats by (app) count() as n, sum(ms) as latency | sort by (n desc)", 2, `{"app":"cart","n":"4","latency":"724"}`},
		{"* | top 2 (app) rank as pos", 2, `{"app":"cart","hits":"4","pos":"1"}`},
		{"* | uniq by (app) with hits | sort by (app)", 2, `{"app":"mail","hits":"2"}`},
		{"* | sort by (ms desc) partition by (app) limit 1 rank as pos", 2, `"ms":"500"`},
		{"* | first 2 by (_time) | fields _msg", 2, "start order"},
		{"* | last 2 by (_time) | fields _msg", 2, "errors=0"},
		{"* | filter level:=info | offset 1 | limit 2", 2, "recovered order"},
		{`* | join by (app) rows({"app":"cart","team":"shop"}) inner | fields team`, 4, "shop"},
		{`* | union rows({"_msg":"more"})`, 7, "more"},
		{"* | generate_sequence 5", 5, `"_msg":"4"`},
		{`trace:in(level:error | fields trace)`, 5, "Error queued"},
		{"payment | stream_context before 1 after 1", 3, "recovered order"},
		{"* | query_stats", 1, `"RowsFound":"6"`},
		{"* | block_stats", 10, "part-"},
		{"* | blocks_count", 1, `"blocks_count":"1"`},
	} {
		t.Run(tc.q, func(t *testing.T) {
			data := f.query(t, tc.q)
			if len(lines(data)) != tc.n || !strings.Contains(data, tc.contains) {
				t.Errorf("wanted %d containing %s, got %s", tc.n, tc.contains, data)
			}
		})
	}
}

func TestAPIAndCSV(t *testing.T) {
	f := setup(t)
	data := f.query(t, "*", "limit", "2", "offset", "1")
	if len(lines(data)) != 2 || !strings.Contains(lines(data)[0], "errors=0") {
		t.Fatal(data)
	}
	data = f.query(t, "*", "limit", "1", "sort_direction", "asc")
	if len(lines(data)) != 1 || !strings.Contains(data, "start order 81") {
		t.Fatal(data)
	}
	data = f.query(t, "*", "start", "2026-06-01T12:00:00.000000002Z", "end", "2026-06-01T12:00:15Z")
	if len(lines(data)) != 1 || !strings.Contains(data, "payment") {
		t.Fatal(data)
	}
	data = f.query(t, "* | fields level, _msg", "format", "csv")
	csvData, err := csv.NewReader(strings.NewReader(data)).ReadAll()
	if err != nil || len(csvData) != 7 || !slices.Equal(csvData[0], []string{"level", "_msg"}) || !strings.Contains(csvData[6][1], "\n") {
		t.Fatal(csvData, err)
	}
	for _, q := range []string{"", "x:range(1)", "* | nonsense", "* | limit 2foo", "* | where (", "* | sort by (x blah)"} {
		w := f.request(t, "query", url.Values{"query": {q}})
		if w.Code != 400 {
			t.Errorf("%q: %d %s", q, w.Code, w.Body.String())
		}
	}
}

func TestScopedQueries(t *testing.T) {
	f := setup(t)
	opts := []string{"hidden_fields_filters", "secret", "hidden_fields_filters", `["password.*"]`, "extra_filters", `{"app":"cart"}`, "extra_stream_filters", `{"zone":["eu","uk"]}`}
	for _, q := range []string{"*", "* | union (*)", "* | join by (trace) (*) prefix joined.", "payment | stream_context before 5 after 5", "trace:in(* | fields trace)"} {
		data := f.query(t, q, opts...)
		if data == "" || strings.Contains(data, "another tenant") || strings.Contains(data, "secret") || strings.Contains(data, "hidden") || strings.Contains(data, "mail") {
			t.Error(q, data)
		}
	}
	if d := f.query(t, "secret:private", opts...); d != "" {
		t.Fatal(d)
	}
	req := httptest.NewRequest(http.MethodPost, "/select/logsql/query?hidden_fields_filters=secret", strings.NewReader("query=*&hidden_fields_filters=password.*"))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	customer.SetHeaders(req.Header)
	req = req.WithContext(WithPolicy(req.Context(), Policy{Filters: []string{`{"app":"mail"}`}, Hidden: []string{"trace"}}))
	w := httptest.NewRecorder()
	f.mux.ServeHTTP(w, req)
	got := w.Body.String()
	if len(lines(got)) != 2 || strings.Contains(got, "private") || strings.Contains(got, "hidden") || strings.Contains(got, "trace") {
		t.Fatal(got)
	}
}

func TestDiscovery(t *testing.T) {
	f := setup(t)
	for _, tc := range []struct {
		api, field string
		size       int
		contains   string
	}{
		{"field_names", "", 11, "trace"},
		{"stream_field_names", "", 2, "zone"},
		{"field_values", "trace", 3, "t1"},
		{"stream_field_values", "app", 2, "cart"},
		{"stream_ids", "", 2, "0000000700000009"},
		{"streams", "", 2, "mail"},
	} {
		w := f.request(t, tc.api, url.Values{"query": {"*"}, "field": {tc.field}})
		var response struct{ Values []propValue }
		if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil || len(response.Values) != tc.size || !strings.Contains(w.Body.String(), tc.contains) {
			t.Errorf("%s %s", tc.api, w.Body.String())
		}
	}
	w := f.request(t, "facets", url.Values{"query": {"*"}, "limit": {"2"}})
	if !strings.Contains(w.Body.String(), `"field_name":"level"`) || strings.Contains(w.Body.String(), `"field_name":"zone"`) {
		t.Fatal(w.Body.String())
	}
	req := httptest.NewRequest("GET", "/select/tenant_ids", nil)
	w = httptest.NewRecorder()
	f.mux.ServeHTTP(w, req)
	if !strings.Contains(w.Body.String(), `[{"account_id":7,"project_id":9},{"account_id":7,"project_id":10}]`) {
		t.Fatal(w.Body.String())
	}
}

func TestSeries(t *testing.T) {
	f := setup(t)
	v := url.Values{"query": {"* | limit 1"}, "ignore_pipes": {"1"}, "step": {"30s"}, "start": {"2026-06-01T12:00:00Z"}, "end": {"2026-06-01T12:02:00Z"}}
	w := f.request(t, "hits", v)
	if !strings.Contains(w.Body.String(), `"values":[3,1,1,1],"total":6`) {
		t.Fatal(w.Body.String())
	}
	v.Add("field", "app")
	v.Set("fields_limit", "1")
	w = f.request(t, "hits", v)
	if !strings.Contains(w.Body.String(), `"fields":{}`) || !strings.Contains(w.Body.String(), `"fields":{"app":"cart"}`) {
		t.Fatal(w.Body.String())
	}
	v.Set("query", "* | stats by (app) count() as n")
	v.Del("ignore_pipes")
	for _, api := range []string{"stats_query", "stats_query_range"} {
		w = f.request(t, api, v)
		if w.Code != 200 || !strings.Contains(w.Body.String(), `"__name__":"n"`) || !strings.Contains(w.Body.String(), `"app":"cart"`) {
			t.Errorf("%s: %d %s", api, w.Code, w.Body.String())
		}
		if api == "stats_query_range" && !strings.Contains(w.Body.String(), `[1780315200,"2"]`) {
			t.Error(w.Body.String())
		}
	}
	v.Set("query", "*")
	if w = f.request(t, "stats_query", v); w.Code != 422 {
		t.Fatal(w.Code)
	}
}

func TestTailSameTime(t *testing.T) {
	f := setup(t)
	ts := httptest.NewServer(f.mux)
	defer ts.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", ts.URL+"/select/logsql/tail?query=*&refresh_interval=10ms&offset=0&hidden_fields_filters=secret", nil)
	customer.SetHeaders(req.Header)
	res, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		b, _ := io.ReadAll(res.Body)
		t.Fatal(res.StatusCode, string(b))
	}
	now := fixed.Add(-time.Second).UnixNano()
	f.write(t, logdata.Tenant{}, "foreign", now)
	for range 2 {
		f.write(t, customer, "new", now)
	}
	reader := bufio.NewReader(res.Body)
	for range 2 {
		row, err := reader.ReadString('\n')
		if err != nil || !strings.Contains(row, `"_msg":"new"`) {
			t.Fatal(row, err)
		}
	}
}

func TestOptionsAndMemory(t *testing.T) {
	f := setup(t)
	data := f.query(t, `options(global_filter=(level:error),concurrency=2,parallel_readers=2) * | stats count() as n`)
	if !reflect.DeepEqual(lines(data), []string{`{"n":"2"}`}) {
		t.Fatal(data)
	}
	shifted := f.query(t, "options(time_offset=1h) *", "start", "2026-06-01T13:00:00Z", "end", "2026-06-01T13:02:00Z")
	if len(lines(shifted)) != 6 || !strings.Contains(shifted, "T13:00:00") {
		t.Fatal(shifted)
	}
	f.srv.MaxMemory = 16
	w := f.request(t, "query", url.Values{"query": {"* | sort by (app)"}})
	if w.Code != 422 {
		t.Fatal(w.Code, w.Body.String())
	}
	for i := range 5 {
		w = f.request(t, "query", url.Values{"query": {fmt.Sprintf("* | limit %s", strconv.Itoa(i))}})
		if len(lines(w.Body.String())) != i {
			t.Fatal(i, w.Body.String())
		}
	}
}

func TestRedactStreamLabelsBeforeFiltersAndMetadata(t *testing.T) {
	f := setup(t)
	for _, tc := range []struct{ api, query string }{
		{"query", "*"}, {"streams", "*"}, {"stream_field_names", "*"},
		{"query", "_msg:start | stream_context before 2 after 2"},
	} {
		w := f.request(t, tc.api, url.Values{"query": {tc.query}, "hidden_fields_filters": {"app"}})
		if w.Code != 200 || strings.Contains(w.Body.String(), "cart") || strings.Contains(w.Body.String(), "app=") || strings.Contains(w.Body.String(), "\"app\"") || !strings.Contains(w.Body.String(), "zone") {
			t.Errorf("%s %s: %d %s", tc.api, tc.query, w.Code, w.Body.String())
		}
	}
	if got := f.query(t, "_stream:{app=\"cart\"}", "hidden_fields_filters", "app"); got != "" {
		t.Fatal(got)
	}
}

func TestTailRollingTime(t *testing.T) {
	f := setup(t)
	var clock atomic.Int64
	clock.Store(fixed.UnixNano())
	f.srv.Now = func() time.Time { return time.Unix(0, clock.Load()) }
	ts := httptest.NewServer(f.mux)
	defer ts.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	query := "_time:5m | filter _time:[now-4m,now] | math (now()-_time)/1s age"
	req, _ := http.NewRequestWithContext(ctx, "GET", ts.URL+"/select/logsql/tail?query="+url.QueryEscape(query)+"&refresh_interval=10ms&offset=0", nil)
	customer.SetHeaders(req.Header)
	res, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		b, _ := io.ReadAll(res.Body)
		t.Fatal(string(b))
	}
	clock.Store(fixed.Add(10 * time.Minute).UnixNano())
	f.write(t, customer, "late", fixed.Add(-time.Second).UnixNano())
	f.write(t, customer, "fresh", fixed.Add(9*time.Minute).UnixNano())
	row, err := bufio.NewReader(res.Body).ReadString('\n')
	if err != nil || !strings.Contains(row, "fresh") || !strings.Contains(row, `"age":"60"`) {
		t.Fatal(row, err)
	}
}

func TestTimeLimitAppliesToNestedQuery(t *testing.T) {
	f := setup(t)
	f.srv.MaxTimeRange = 5 * time.Minute
	for _, q := range []string{"options(ignore_global_time_filter=true) *", "* | union (options(ignore_global_time_filter=true) *)", "trace:in(options(ignore_global_time_filter=true) * | fields trace)"} {
		w := f.request(t, "query", url.Values{"query": {q}, "start": {"-4m"}, "end": {"now"}})
		if w.Code != 400 || !strings.Contains(w.Body.String(), "maximum time range") {
			t.Errorf("%s: got %d %.150s", q, w.Code, w.Body.String())
		}
	}
	if n := len(lines(f.query(t, "_time:4m"))); n != 6 {
		t.Fatal(n)
	}
}

func TestFinalSeriesSchema(t *testing.T) {
	f := setup(t)
	base := "* | stats by (app) count() as n, count() if (level:=error) as failed"
	for _, api := range []string{"stats_query", "stats_query_range"} {
		q := base + " | math failed/n as ratio | fields ratio, app | rename app as service | copy ratio as dup | delete ratio | format \"eu\" as zone"
		w := f.request(t, api, url.Values{"query": {q}, "step": {"5m"}, "start": {"-5m"}, "end": {"now"}})
		var res struct {
			Data struct{ Result []seriesResult }
		}
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &res) != nil || len(res.Data.Result) != 2 {
			t.Fatalf("%s: %d %s", api, w.Code, w.Body.String())
		}
		for _, entry := range res.Data.Result {
			labels := entry.Metric
			if len(labels) != 3 || labels["__name__"] != "dup" || labels["service"] == "" || labels["zone"] != "eu" {
				t.Fatal(labels)
			}
			if labels["service"] == "cart" {
				if api == "stats_query" {
					if entry.Value == nil || entry.Value[1] != "0.5" {
						t.Fatal(entry)
					}
				} else if len(entry.Values) != 1 || entry.Values[0][1] != "0.5" || entry.Values[0][0] != float64(fixed.Truncate(5*time.Minute).Unix()) {
					t.Fatal(entry)
				}
			}
		}
		w = f.request(t, api, url.Values{"query": {base + " | fields app"}, "step": {"5m"}})
		if w.Code != 422 {
			t.Error("stats without measurement:", w.Body)
		}
	}
}

func TestStreamDiscoveryTotalBeforeLimit(t *testing.T) {
	f := setup(t)
	params := url.Values{"query": {"*"}, "field": {"app"}, "limit": {"1"}}
	check := func(ep string, total, hits int, value string) {
		t.Helper()
		w := f.request(t, ep, params)
		var got struct {
			Values []propValue
			Total  *int
		}
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &got) != nil || (total < 0) != (got.Total == nil) || (got.Total != nil && *got.Total != total) {
			t.Fatal(params, w.Body.String())
		}
		if value == "" {
			if len(got.Values) != 0 {
				t.Fatal(w.Body.String())
			}
		} else if len(got.Values) != 1 || got.Values[0] != (propValue{value, hits}) {
			t.Fatal(params, w.Body.String())
		}
	}
	check("stream_field_values", -1, 0, "cart")
	params.Set("include_total", "1")
	check("stream_field_values", 2, 4, "cart")
	check("stream_field_names", 2, 6, "app")
	params.Set("filter", "CA")
	check("stream_field_values", 0, 0, "")
	params.Set("filter_ignore_case", "1")
	check("stream_field_values", 1, 4, "cart")
	params.Del("filter")
	params.Set("extra_filters", "app:=mail")
	check("stream_field_values", 1, 2, "mail")
	params.Set("hidden_fields_filters", "app")
	check("stream_field_values", 0, 0, "")
	params.Set("include_total", "maybe")
	if w := f.request(t, "stream_field_names", params); w.Code != 400 {
		t.Fatal(w.Code, w.Body.String())
	}
}
