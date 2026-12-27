package search

import (
	"bytes"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

// Compare sorted, fully specified results. Tied rankings without a secondary
// key depend on each storage engine's physical order and are covered locally.
func TestTimePipelineOracle(t *testing.T) {
	release, client := testoracle.Start(t)
	const n = 1536
	db := timePipelineData(t, n, 4<<20)
	mux := http.NewServeMux()
	(&Server{Source: db, Now: func() time.Time { return fixed }}).Register(mux)
	local := httptest.NewServer(mux)
	t.Cleanup(local.Close)
	post := func(host, path, typ string, body []byte) []byte {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, host+path, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", typ)
		customer.SetHeaders(req.Header)
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		raw, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
		if err != nil || res.StatusCode/100 != 2 || len(raw) >= 1<<20 || res.Header.Get("VL-Partial-Response") == "true" || res.Trailer.Get("X-Open-VLogs-Error") != "" {
			t.Fatalf("%s: %v HTTP %d: %.260s", path, err, res.StatusCode, raw)
		}
		return raw
	}
	all, err := Compile(t.Context(), originalRows{db}, Request{Tenant: customer, Now: fixed, Query: "*"})
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	err = all.Run(func(rows []ql.Row) error {
		for _, r := range rows {
			f := maps.Clone(r.Fields)
			delete(f, "_stream")
			delete(f, "_stream_id")
			if err := enc.Encode(f); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil || all.Found != n {
		t.Fatal(err, all.Found)
	}
	post(release, "/insert/jsonline?_stream_fields=kind,commit.operation,commit.collection", "application/stream+json", buf.Bytes())
	post(release, "/internal/force_flush", "text/plain", nil)
	query := func(host, q string) []map[string]string {
		t.Helper()
		body := url.Values{"query": {q}}.Encode()
		data := post(host, "/select/logsql/query", "application/x-www-form-urlencoded", []byte(body))
		dec := json.NewDecoder(bytes.NewReader(data))
		var rows []map[string]string
		for {
			var row map[string]string
			if err := dec.Decode(&row); err == io.EOF {
				return rows
			} else if err != nil {
				t.Fatal(err)
			}
			rows = append(rows, row)
		}
	}
	for _, q := range []string{
		"* | stats count() n",
		hourlyPipeline, spanPipeline,
		"* | math floor(_time/1m)%60 minute | by (minute) count() n | sort (minute)",
		"* | by (did) max(_time) end, min(_time) start | math floor((end-start)/1s) seconds | keep did, seconds | sort (seconds desc, did) limit 11",
		"* | by (did) min(_time) start | math floor(start/1h)%24 hour | fields hour,did | last 8 (hour,did)",
	} {
		want, got := query(release, q), query(local.URL, q)
		if len(want) == 0 || !reflect.DeepEqual(got, want) {
			t.Errorf("%s: got %.550v want %.550v", q, got, want)
		}
	}
}
