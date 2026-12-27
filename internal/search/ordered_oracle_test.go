package search

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

// Use unique primary values or an explicit secondary key for cross-server
// comparison. Physical encounter order among ties can differ by engine.
// TestOrderedColumnParity exercises ambiguous ties against the row reader.
func TestOrderedPageOracle(t *testing.T) {
	release, client := testoracle.Start(t)
	f := setup(t)
	local := httptest.NewServer(f.mux)
	t.Cleanup(local.Close)
	tenant := logdata.Tenant{Account: 185, Project: 17}
	post := func(t *testing.T, host, path, contentType string, body []byte) []byte {
		t.Helper()
		r, err := http.NewRequestWithContext(t.Context(), http.MethodPost, host+path, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Content-Type", contentType)
		tenant.SetHeaders(r.Header)
		resp, err := client.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if err != nil || resp.StatusCode/100 != 2 || len(raw) >= 1<<20 || resp.Header.Get("VL-Partial-Response") == "true" || resp.Trailer.Get("X-Open-VLogs-Error") != "" {
			t.Fatalf("%s: %v HTTP %d, %.250s", path, err, resp.StatusCode, raw)
		}
		return raw
	}
	const n = 1543
	for part := range 3 {
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		for i := part; i < n; i += 3 {
			ts := fixed.Add(-time.Minute + time.Duration(i)*time.Nanosecond).UnixNano()
			row := map[string]any{"_time": logdata.FormatTime(ts), "_msg": "event", "app": []string{"one", "two", "three", "other"}[i%4], "id": i + 1, "cost": 1 + (i*139)%n, "group": i % 13}
			if i%5 != 0 {
				row["hint"] = fmt.Sprintf("tag %d", i%17)
			}
			if err := enc.Encode(row); err != nil {
				t.Fatal(err)
			}
		}
		for _, host := range []string{local.URL, release} {
			post(t, host, "/insert/jsonline?_stream_fields=app", "application/stream+json", buf.Bytes())
		}
		if err := f.db.Flush(); err != nil {
			t.Fatal(err)
		}
		post(t, release, "/internal/force_flush", "text/plain", nil)
	}
	query := func(t *testing.T, host, q string) []map[string]string {
		t.Helper()
		v := url.Values{"query": {q}}
		raw := post(t, host, "/select/logsql/query", "application/x-www-form-urlencoded", []byte(v.Encode()))
		var result []map[string]string
		dec := json.NewDecoder(bytes.NewReader(raw))
		for {
			var row map[string]string
			if err := dec.Decode(&row); err == io.EOF {
				break
			} else if err != nil {
				t.Fatal(q, err)
			}
			result = append(result, row)
		}
		return result
	}
	for _, filter := range []string{"*", "app:=one", "hint:*"} {
		for _, pipe := range []string{
			"first 10 (_time) | keep id,hint",
			"last 17 (_time) | fields app,id,_time",
			"first 6 (_time desc) | fields id",
			"last 6 (_time desc) | keep id",
			"sort by (_time) desc | offset 23 | limit 29 | fields app,id,cost",
			"sort by (_time) limit 100 | fields id",
			"first 7 (cost desc) | fields id",
			"last 7 (cost desc) | fields id",
			"sort by (cost) desc offset 7 limit 13 | fields id,cost",
			"first 30 (group desc,id) | keep id,group",
			"sort by (app,id desc) limit 8 | fields id",
		} {
			q := filter + " | " + pipe
			t.Run(q, func(t *testing.T) {
				got, want := query(t, local.URL, q), query(t, release, q)
				if len(want) == 0 || !reflect.DeepEqual(got, want) {
					t.Errorf("different ordered page: got %.450v want %.450v", got, want)
				}
			})
		}
	}
}
