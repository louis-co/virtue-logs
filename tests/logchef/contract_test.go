// Package logchef replays the VictoriaLogs requests observed from Logchef
// 2.9.0. The optional release test exercises Logchef's side of the contract.
package logchef

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/app"
	"github.com/louis-co/open-vlogs/internal/store"
)

const scope = `{service="checkout"} env:="prod"`
const examples = "../../examples/logchef/"

type node struct {
	*httptest.Server
	now time.Time
}

func open(t *testing.T, path string) (*node, func()) {
	t.Helper()
	db, err := store.Open(path, store.Options{DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := app.New(app.Config{DB: db, DisableSamples: true})
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	httpd := httptest.NewServer(srv)
	httpd.Client().Timeout = 8 * time.Second
	return &node{httpd, time.Now().UTC().Truncate(time.Second)}, func() {
		httpd.Close()
		if err := srv.Close(); err != nil {
			t.Error(err)
		}
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}
}

func (n *node) request(t *testing.T, path, media, body, project string) *http.Response {
	t.Helper()
	method := "POST"
	if media == "" {
		method = "GET"
	}
	req, err := http.NewRequestWithContext(t.Context(), method, n.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if media != "" {
		req.Header.Set("Content-Type", media)
	}
	req.Header.Set("AccountID", "7")
	req.Header.Set("ProjectID", project)
	r, err := n.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if r.StatusCode != 200 {
		defer r.Body.Close()
		b, _ := io.ReadAll(io.LimitReader(r.Body, 512))
		t.Fatalf("%s: HTTP %d, %q", path, r.StatusCode, b)
	}
	return r
}

func (n *node) insert(t *testing.T, project string, rows ...map[string]any) {
	t.Helper()
	var buf bytes.Buffer
	for _, row := range rows {
		if err := json.NewEncoder(&buf).Encode(row); err != nil {
			t.Fatal(err)
		}
	}
	r := n.request(t, "/insert/jsonline?_stream_fields=service,region", "application/x-ndjson", buf.String(), project)
	defer r.Body.Close()
	if r.Header.Get("X-Open-VLogs-Ingested") != fmt.Sprint(len(rows)) {
		t.Fatal("incomplete fixture write")
	}
}

func persisted(t *testing.T) *node {
	t.Helper()
	path := t.TempDir()
	func() {
		n, close := open(t, path)
		defer close()
		data, err := os.ReadFile(examples + "orders.ndjson")
		if err != nil {
			t.Fatal(err)
		}
		var rows []map[string]any
		for i, line := range bytes.Split(bytes.TrimSpace(data), []byte("\n")) {
			var row map[string]any
			if err := json.Unmarshal(line, &row); err != nil {
				t.Fatal(err)
			}
			row["_time"] = n.now.Add(time.Duration(i*17-170) * time.Second).Format(time.RFC3339Nano)
			rows = append(rows, row)
		}
		n.insert(t, "42", rows...)
		// This record matches both clauses of the scope in another tenant.
		n.insert(t, "43", map[string]any{"_msg": "foreign", "service": "checkout", "env": "prod", "region": "tenant-only", "level": "error", "order_id": "excluded-tenant", "foreign_only": true})
		r := n.request(t, "/internal/force_flush", "application/octet-stream", "", "42")
		r.Body.Close()
	}()
	n, close := open(t, path)
	t.Cleanup(close)
	return n
}

func (n *node) form(t *testing.T, api, query string, opts ...string) *http.Response {
	t.Helper()
	v := url.Values{"query": {query}, "extra_filters": {scope}}
	switch api {
	case "tail":
	case "stats_query":
		v.Set("time", n.now.Format(time.RFC3339Nano))
		v.Set("timeout", "60s")
	default:
		v.Set("start", n.now.Add(-15*time.Minute).Format(time.RFC3339Nano))
		v.Set("end", n.now.Format(time.RFC3339Nano))
	}
	for i := 0; i < len(opts); i += 2 {
		v.Add(opts[i], opts[i+1])
	}
	return n.request(t, "/select/logsql/"+api, "application/x-www-form-urlencoded", v.Encode(), "42")
}

func (n *node) result(t *testing.T, dst any, api, query string, opts ...string) {
	t.Helper()
	r := n.form(t, api, query, opts...)
	defer r.Body.Close()
	data, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "excluded-") || r.Trailer.Get("X-Open-VLogs-Error") != "" {
		t.Fatalf("unexpected %s response %.220q", api, data)
	}
	if err := json.Unmarshal(data, dst); err != nil {
		t.Fatalf("invalid %s response %v", api, err)
	}
}

type row map[string]string

func (n *node) rows(t *testing.T, query string, opts ...string) []row {
	t.Helper()
	r := n.form(t, "query", query, opts...)
	defer r.Body.Close()
	var result []row
	decoder := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	for {
		var item row
		if err := decoder.Decode(&item); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		result = append(result, item)
	}
	if e := r.Trailer.Get("X-Open-VLogs-Error"); e != "" {
		t.Fatal(e)
	}
	return result
}

func TestLogchefProtocol(t *testing.T) {
	n := persisted(t)
	health := n.request(t, "/health", "", "", "42")
	health.Body.Close()
	if got := n.rows(t, "*", "limit", "1"); len(got) != 1 || got[0]["order_id"] != "order-35" {
		t.Fatalf("validation query: %v", got)
	}
	for _, tc := range []struct {
		api   string
		extra []string
		want  map[string]int
	}{
		{"field_names", []string{"ignore_pipes", "1"}, map[string]int{"_msg": 5, "_time": 5, "_stream": 5, "_stream_id": 5, "service": 5, "env": 5, "level": 5, "order_id": 5, "region": 5, "status": 5, "duration_ms": 5}},
		{"stream_field_names", nil, map[string]int{"service": 5, "region": 5}},
		{"field_values", []string{"ignore_pipes", "1", "field", "region", "limit", "10"}, map[string]int{"east": 3, "west": 2}},
	} {
		var data struct {
			Values []struct {
				Value string
				Hits  int
			}
		}
		n.result(t, &data, tc.api, "*", tc.extra...)
		got := map[string]int{}
		for _, x := range data.Values {
			got[x.Value] = x.Hits
		}
		if !maps.Equal(got, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.api, got, tc.want)
		}
	}
	compiled := `(level:="error") AND (service:="checkout")`
	hits := n.rows(t, compiled+" | sort by (_time desc)", "limit", "101", "timeout", "30s")
	if len(hits) != 2 || hits[0]["order_id"] != "order-33" || hits[1]["order_id"] != "order-32" {
		t.Fatalf("LogchefQL: %v", hits)
	}
	if got := n.rows(t, `env:="dev" or service:="catalog" | sort by (_time desc)`, "limit", "101"); len(got) != 0 {
		t.Fatal("scope escaped", got)
	}
	native := n.rows(t, "* | stats by (region) count() as events | sort by (events desc)", "limit", "101")
	if len(native) != 2 || native[0]["region"] != "east" || native[0]["events"] != "3" || native[1]["region"] != "west" || native[1]["events"] != "2" {
		t.Fatalf("native: %v", native)
	}

	var hist struct {
		Hits []struct {
			Fields     row
			Timestamps []string
			Values     []int
			Total      int
		}
	}
	n.result(t, &hist, "hits", "*", "field", "level", "fields_limit", "10", "step", "1m", "offset", "3600s", "ignore_pipes", "1", "timeout", "30s")
	counts := map[string]int{}
	for _, h := range hist.Hits {
		if len(h.Timestamps) != len(h.Values) {
			t.Fatal("histogram bucket mismatch")
		}
		for _, x := range h.Values {
			counts[h.Fields["level"]] += x
		}
		if counts[h.Fields["level"]] != h.Total {
			t.Fatal("invalid group total")
		}
	}
	if !maps.Equal(counts, map[string]int{"error": 2, "warn": 1, "info": 2}) {
		t.Fatalf("histogram: %v", counts)
	}

	var vector struct {
		Status string
		Data   struct {
			ResultType string
			Result     []struct {
				Metric row
				Value  [2]any
			}
		}
	}
	n.result(t, &vector, "stats_query", "_time:5m "+compiled+" | stats by (region) count() as __lc_v0 | sort by (__lc_v0 desc, region)")
	got := map[string]string{}
	for _, v := range vector.Data.Result {
		if v.Metric["__name__"] != "__lc_v0" {
			t.Errorf("metric label %v", v.Metric)
		}
		got[v.Metric["region"]] = fmt.Sprint(v.Value[1])
	}
	if vector.Status != "success" || vector.Data.ResultType != "vector" || !maps.Equal(got, map[string]string{"east": "1", "west": "1"}) {
		t.Fatalf("alert vector: %v", vector)
	}
}

func TestLogchefWindowed(t *testing.T) {
	n := persisted(t)
	const picker = `{"region":["east"]}`
	const packed = "* | pack_json as _logchef_row | sort by (_time desc, _logchef_row) offset 0 limit 101 | fields _logchef_row"
	var ids []string
	for _, entry := range n.rows(t, packed, "extra_stream_filters", picker, "timeout", "30s") {
		var unpacked row
		if err := json.Unmarshal([]byte(entry["_logchef_row"]), &unpacked); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, unpacked["order_id"])
	}
	if !slices.Equal(ids, []string{"order-35", "order-34", "order-32"}) {
		t.Fatalf("stream picker: %v", ids)
	}
	probe := n.rows(t, "* | sort by (_time desc) offset 2 limit 1 | fields _time", "extra_stream_filters", picker)
	if len(probe) != 1 || probe[0]["_time"] == "" {
		t.Fatalf("page boundary: %v", probe)
	}
	values := n.rows(t, `* | stats by ("region") count() as _logchef_hits | sort by (_logchef_hits desc) limit 10000`)
	if len(values) != 2 || values[0]["region"] != "east" || values[0]["_logchef_hits"] != "3" {
		t.Fatalf("sidebar: %v", values)
	}
}

func TestLogchefTail(t *testing.T) {
	n := persisted(t)
	r := n.form(t, "tail", "*")
	defer r.Body.Close()
	// Send controls first. Backdate synthetic messages to clear the receiver's
	// default five-second buffer while preserving their chronological order.
	push := func(project, env, id string, age int) {
		n.insert(t, project, map[string]any{"_msg": "live", "service": "checkout", "region": "west", "env": env, "order_id": id, "_time": n.now.Add(-time.Duration(age) * time.Second).Format(time.RFC3339Nano)})
	}
	push("43", "prod", "excluded-tenant", 11)
	push("42", "dev", "excluded-dev", 10)
	push("42", "prod", "order-36", 9)
	push("42", "prod", "order-37", 8)
	d := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	for _, want := range []string{"order-36", "order-37"} {
		var item row
		if err := d.Decode(&item); err != nil {
			t.Fatal(err)
		}
		if item["order_id"] != want {
			t.Fatalf("unexpected tail row: %v", item)
		}
	}
}
