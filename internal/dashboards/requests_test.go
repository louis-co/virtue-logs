package dashboards

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/app"
	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/store"
)

var now = time.Date(2026, 6, 1, 13, 0, 0, 0, time.UTC)

func server(t *testing.T) *httptest.Server {
	t.Helper()
	clock := func() time.Time { return now }
	db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true, Now: clock})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	a, err := app.New(app.Config{DB: db, DisableSamples: true, Search: &search.Server{Source: db, Now: clock}, Ingest: &ingest.Server{Now: clock}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := a.Close(); err != nil {
			t.Error(err)
		}
	})
	s := httptest.NewServer(a)
	t.Cleanup(s.Close)
	return s
}

func httpCall(t *testing.T, s *httptest.Server, method, path, body string, headers map[string]string) []byte {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, s.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	res, err := s.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	if err != nil || res.StatusCode/100 != 2 {
		t.Fatalf("%s %s %s: HTTP %d %s (%v)", method, path, body, res.StatusCode, b, err)
	}
	return b
}

func insert(t *testing.T, s *httptest.Server, rows []map[string]any, account string) {
	t.Helper()
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	for _, row := range rows {
		if err := enc.Encode(row); err != nil {
			t.Fatal(err)
		}
	}
	httpCall(t, s, "POST", "/insert/jsonline?_stream_fields=service,region,host", b.String(), map[string]string{"Content-Type": "application/x-ndjson", "AccountID": account})
}

// Reproduce the observed wire formats. Grafana submits nanosecond bounds on
// GET queries, but millisecond bounds on its metadata POST. Perses submits
// RFC3339 bounds as form fields through the datasource proxy.
func (d dashboard) query(t *testing.T, s *httptest.Server, endpoint string, v url.Values) []byte {
	t.Helper()
	path := "/select/logsql/" + endpoint
	start := now.Add(-time.Hour)
	switch d.name {
	case "grafana":
		if endpoint == "field_values" {
			v.Set("start", strconv.FormatInt(start.UnixMilli(), 10))
			v.Set("end", strconv.FormatInt(now.UnixMilli(), 10))
			return httpCall(t, s, "POST", path+"?"+v.Encode(), "", nil)
		}
		v.Set("start", strconv.FormatInt(start.UnixNano(), 10))
		v.Set("end", strconv.FormatInt(now.UnixNano(), 10))
		if endpoint == "stats_query" {
			v.Set("time", v.Get("end"))
		}
		if endpoint == "stats_query_range" {
			v.Set("step", "30s")
			v.Set("offset", "1h")
		}
		return httpCall(t, s, "GET", path+"?"+v.Encode(), "", nil)
	case "perses":
		v.Set("start", start.Format(time.RFC3339Nano))
		v.Set("end", now.Format(time.RFC3339Nano))
		if endpoint == "stats_query_range" {
			v.Set("step", "15s")
		}
		return httpCall(t, s, "POST", path, v.Encode(), map[string]string{"Content-Type": "application/x-www-form-urlencoded"})
	default:
		t.Fatal("unknown client", d.name)
		return nil
	}
}

type selections map[string][]string

func (d dashboard) choices(t *testing.T, s *httptest.Server) selections {
	t.Helper()
	vars := selections{}
	for name, want := range map[string]string{"service": "service", "region": "region", "severity": "level"} {
		opt := d.variables[name]
		if opt.Field != want || opt.Query == "" {
			t.Fatalf("missing field selector %s in %s", name, d.name)
		}
		v := url.Values{"query": {opt.Query}, "field": {opt.Field}}
		if opt.Limit > 0 {
			v.Set("limit", strconv.Itoa(opt.Limit))
		}
		data := d.query(t, s, "field_values", v)
		var choices struct {
			Values []struct {
				Value string
				Hits  int
			}
		}
		if err := json.Unmarshal(data, &choices); err != nil {
			t.Fatal(err)
		}
		for _, c := range choices.Values {
			if c.Hits < 1 || c.Value == "" {
				t.Fatal(c)
			}
			vars[name] = append(vars[name], c.Value)
		}
		slices.Sort(vars[name])
	}
	return vars
}

func (d dashboard) render(t *testing.T, panel string, all, selected selections) target {
	t.Helper()
	q, ok := d.panels[panel]
	if !ok {
		t.Fatal("missing panel", panel)
	}
	for name, v := range d.variables {
		values := selected[name]
		if len(values) == 0 {
			values = all[name]
		}
		quoted := make([]string, 0, len(values))
		for _, x := range values {
			quoted = append(quoted, strconv.Quote(x))
		}
		list := strings.Join(quoted, ",")
		if d.name == "grafana" {
			if len(selected[name]) == 0 {
				list = "*"
			}
			q.Expr = strings.ReplaceAll(q.Expr, v.Field+":$"+name, v.Field+":in("+list+")")
		} else {
			q.Expr = strings.ReplaceAll(q.Expr, "${"+name+":doublequote}", list)
		}
	}
	if strings.Contains(q.Expr, "$") {
		t.Fatalf("unresolved variable %s", q.Expr)
	}
	return q
}

func (d dashboard) metrics(t *testing.T, s *httptest.Server, q target) map[string]int {
	t.Helper()
	raw := d.query(t, s, q.API, url.Values{"query": {q.Expr}})
	type sample [2]json.RawMessage
	var result struct {
		Status string
		Data   struct {
			ResultType string
			Result     []struct {
				Metric map[string]string
				Value  sample
				Values []sample
			}
		}
	}
	if err := json.Unmarshal(raw, &result); err != nil {
		t.Fatal(err)
	}
	instant := q.API == "stats_query"
	if result.Status != "success" || instant && result.Data.ResultType != "vector" || !instant && result.Data.ResultType != "matrix" {
		t.Fatal(string(raw))
	}
	sums := map[string]int{}
	for _, series := range result.Data.Result {
		key := series.Metric["service"]
		if series.Metric["__name__"] == "" {
			t.Fatal("missing series name", q.Expr)
		}
		values := series.Values
		if instant {
			values = []sample{series.Value}
		}
		var prev float64
		for _, pair := range values {
			var ts float64
			var v string
			if json.Unmarshal(pair[0], &ts) != nil || json.Unmarshal(pair[1], &v) != nil || ts <= prev {
				t.Fatalf("invalid series sample %s: %s", q.Expr, raw)
			}
			prev = ts
			n, err := strconv.Atoi(v)
			if err != nil {
				t.Fatalf("%s: %v", q.Expr, err)
			}
			sums[key] += n
		}
	}
	return sums
}

func (d dashboard) logs(t *testing.T, s *httptest.Server, q target) []map[string]string {
	t.Helper()
	v := url.Values{"query": {q.Expr}}
	if q.Limit > 0 {
		v.Set("limit", strconv.Itoa(q.Limit))
	}
	raw := d.query(t, s, q.API, v)
	var result []map[string]string
	dec := json.NewDecoder(bytes.NewReader(raw))
	for dec.More() {
		var row map[string]string
		if err := dec.Decode(&row); err != nil {
			t.Fatal(err)
		}
		if row["_msg"] == "" || row["trace_id"] == "" || row["host"] == "" {
			t.Fatal("incomplete event detail", row)
		}
		result = append(result, row)
	}
	return result
}

func TestServiceDashboards(t *testing.T) {
	s := server(t)
	data := httpCall(t, s, "GET", "/select/buildinfo", "", nil)
	var info struct {
		Status string
		Data   struct{ Product, Version, BuildVersion string }
	}
	if json.Unmarshal(data, &info) != nil || info.Status != "success" || info.Data.Product != "Open VLogs" || info.Data.Version == "" || info.Data.BuildVersion == "" {
		t.Fatal("invalid Grafana capability check", string(data))
	}
	var events []map[string]any
	for i := range 120 {
		service := []string{"checkout", "edge", "worker.api"}[i%3]
		region := []string{"eu-central-1", "us-east-1"}[i%2]
		tag, ms, status := "info", 15+i, 200
		if i%7 == 1 {
			tag, ms, status = "error", 600+i, 503
		} else if i%5 == 4 {
			tag, ms = "warn", 600+i
		}
		events = append(events, map[string]any{"_time": now.Unix() - 1850 + int64(15*i), "_msg": fmt.Sprintf("%s request %d", service, i), "level": tag, "duration_ms": ms, "service": service, "region": region, "trace_id": fmt.Sprintf("%032x", i/3), "http.status": status, "host": service + "-01"})
	}
	insert(t, s, events, "0")
	insert(t, s, events[:3], "1")
	for _, d := range []dashboard{grafana(t), perses(t)} {
		t.Run(d.name, func(t *testing.T) {
			if len(d.panels) != 9 || len(d.variables) != 3 {
				t.Fatal("missing dashboard panels or filters")
			}
			all := d.choices(t, s)
			if !slices.Equal(all["service"], []string{"checkout", "edge", "worker.api"}) || !slices.Equal(all["severity"], []string{"error", "info", "warn"}) || len(all["region"]) != 2 {
				t.Fatalf("unexpected choices %v", all)
			}
			for _, tc := range []struct {
				name     string
				selects  selections
				totals   [4]int
				services map[string]int
				logs     int
			}{
				{"all", nil, [4]int{120, 17, 21, 38}, map[string]int{"checkout": 40, "edge": 40, "worker.api": 40}, 120},
				{"focused", selections{"service": {"checkout"}, "region": {"eu-central-1"}, "severity": {"error"}}, [4]int{20, 2, 4, 6}, map[string]int{"checkout": 20}, 2},
				{"single", selections{"service": {"checkout"}}, [4]int{40, 5, 7, 12}, map[string]int{"checkout": 40}, 40},
			} {
				t.Run(tc.name, func(t *testing.T) {
					for title, want := range map[string]int{
						"Events": tc.totals[0], "Errors": tc.totals[1],
						"Warnings": tc.totals[2], "Over 500 ms": tc.totals[3], "Errors over time": tc.totals[1],
					} {
						q := d.render(t, title, all, tc.selects)
						if totals := d.metrics(t, s, q); !maps.Equal(totals, map[string]int{"": want}) {
							t.Fatalf("%s: %v, want %d", title, totals, want)
						}
					}
					for _, title := range []string{"Top services", "Event volume by service"} {
						q := d.render(t, title, all, tc.selects)
						if totals := d.metrics(t, s, q); !maps.Equal(totals, tc.services) {
							t.Fatalf("%s: %v, want %v", title, totals, tc.services)
						}
					}
					// Events from a given service are 45s apart, so every 15s or 30s
					// bucket contains at most one observation per service.
					latencies := map[string]int{}
					for _, e := range events {
						name := e["service"].(string)
						if tc.services[name] > 0 && (len(tc.selects["region"]) == 0 || tc.selects["region"][0] == e["region"]) {
							latencies[name] += e["duration_ms"].(int)
						}
					}
					p95 := d.render(t, "95th percentile duration", all, tc.selects)
					if got := d.metrics(t, s, p95); !maps.Equal(got, latencies) {
						t.Fatalf("p95 totals %v, want %v", got, latencies)
					}
					logs := d.logs(t, s, d.render(t, "Latest events", all, tc.selects))
					if len(logs) != tc.logs {
						t.Fatalf("got %d events, want %d", len(logs), tc.logs)
					}
					if tc.name == "focused" {
						if logs[0]["_msg"] != "checkout request 78" || logs[1]["_msg"] != "checkout request 36" {
							t.Fatalf("wrong log order %v", logs)
						}
						if d.trace != "" {
							q := strings.ReplaceAll(d.trace, "$${__value.raw}", logs[0]["trace_id"])
							related := d.logs(t, s, target{API: "query", Expr: q, Limit: 250})
							if len(related) != 3 {
								t.Fatalf("related events %v", related)
							}
						}
					}
				})
			}
		})
	}
}

func TestTopTenAcrossEntireRange(t *testing.T) {
	s := server(t)
	var rows []map[string]any
	want := map[string]int{}
	for i := range 12 {
		service := fmt.Sprintf("node.%02d", i)
		n := 12 - i
		if i < 10 {
			want[service] = n
		}
		for k := range n {
			rows = append(rows, map[string]any{"_time": now.Unix() - 1 - int64(k*65), "_msg": "probe", "service": service, "level": "info", "region": "north"})
		}
	}
	insert(t, s, rows, "0")
	for _, d := range []dashboard{grafana(t), perses(t)} {
		all := d.choices(t, s)
		q := d.render(t, "Top services", all, nil)
		if got := d.metrics(t, s, q); !maps.Equal(got, want) {
			t.Errorf("%s top ten %v, want %v", d.name, got, want)
		}
		sel := selections{"service": {"node.01", "node.11"}}
		q = d.render(t, "Top services", all, sel)
		if got := d.metrics(t, s, q); !maps.Equal(got, map[string]int{"node.01": 11, "node.11": 1}) {
			t.Errorf("multiple selected services %v", got)
		}
	}
}
