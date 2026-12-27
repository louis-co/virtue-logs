package aggregate_test

import (
	"bytes"
	"encoding/json"
	"io"
	"maps"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

func TestTimeColumnsReference(t *testing.T) {
	base, client := testoracle.Start(t)
	post := func(path, contentType, body string) []byte {
		t.Helper()
		res, err := client.Post(base+path, contentType, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		data, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != 200 && res.StatusCode != 204 || res.Header.Get("VL-Partial-Response") == "true" {
			t.Fatalf("%s: %v %v %.250s", path, res.Status, err, data)
		}
		return data
	}
	// The first event is one nanosecond before midnight on a leap day.
	// In math mode float64 and exact integer timestamp buckets can differ.
	start := time.Date(2024, 2, 29, 0, 0, 0, 0, time.UTC)
	db := timeStore(t, start)
	rows := timeRows(start.UnixNano(), 367)
	var payload strings.Builder
	enc := json.NewEncoder(&payload)
	for _, r := range rows {
		fields := maps.Clone(r.Fields)
		delete(fields, "_stream")
		delete(fields, "_stream_id")
		if err := enc.Encode(fields); err != nil {
			t.Fatal(err)
		}
	}
	post("/insert/jsonline?_stream_fields=app", "application/x-ndjson", payload.String())
	post("/internal/force_flush", "application/x-www-form-urlencoded", "")
	if err := db.WriteStrict(t.Context(), timeTenant, rows); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	for _, query := range []string{
		"* | math floor(_time/1h)%24 slot | stats by (app,slot) count() n | sort (slot,app)",
		"status:=success | eval floor((_time+15m)/45m)%32 window | by (window,app) count() n | sort (window,app)",
		"* | by (_time:15m offset -5m,app) count() n, rate() r | sort (_time,app)",
		"status:=error | by (app,_time:1h) rate() n | sort (app,_time)",
		"* | by (_time:day) count() n | sort (_time)",
		"* | by (_time:month offset 1h) count() n | sort (_time)",
	} {
		raw := post("/select/logsql/query", "application/x-www-form-urlencoded", url.Values{"query": {query}}.Encode())
		var want []map[string]string
		decoder := json.NewDecoder(bytes.NewReader(raw))
		for decoder.More() {
			var row map[string]string
			if err := decoder.Decode(&row); err != nil {
				t.Fatal(err)
			}
			want = append(want, row)
		}
		result := assertTimeQuery(t, db, search.Request{Query: query, Now: start})
		var got []map[string]string
		for _, r := range result.Rows {
			got = append(got, r.Fields)
		}
		if len(want) == 0 || !reflect.DeepEqual(got, want) {
			t.Errorf("%s: expected %d rows %.310v, got %d %.310v", query, len(want), want, len(got), got)
		}
	}
}
