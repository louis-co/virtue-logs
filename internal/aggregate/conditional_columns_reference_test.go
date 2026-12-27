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

func TestConditionalColumnsReference(t *testing.T) {
	base, client := testoracle.Start(t)
	post := func(path, contentType, body string) []byte {
		t.Helper()
		resp, err := client.Post(base+path, contentType, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if err != nil || resp.StatusCode/100 != 2 || resp.Header.Get("VL-Partial-Response") == "true" {
			t.Fatalf("%s: %s %v %.250s", path, resp.Status, err, data)
		}
		return data
	}

	start := time.Date(2024, 2, 29, 1, 0, 0, 0, time.UTC)
	db := timeStore(t, start)
	rows := conditionalRows(start.UnixNano(), 521)
	var payload strings.Builder
	enc := json.NewEncoder(&payload)
	for _, row := range rows {
		f := maps.Clone(row.Fields)
		delete(f, "_stream")
		delete(f, "_stream_id")
		if err := enc.Encode(f); err != nil {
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
		conditionalTotals,
		"* | stats count() if (level:=missing) missing",
		"* | by (app) count() if (app:=worker) workers | sort (app)",
		"* | stats count() switch (case (level:=warn) warn, case (app:=beta) beta, case (app:=beta level:=warn) both)",
		"* | stats count() if ({app=\"alpha\"} status:=error) errors, count(*) if (_msg:request) requests",
		"status:=success | by (app) count() if (level:=error) errs, count(sparse) if (level:=info) present, count_empty(sparse) if (level:=info) missing, sum(event.id) total | sort (app)",
	} {
		data := post("/select/logsql/query", "application/x-www-form-urlencoded", url.Values{"query": {query}}.Encode())
		dec := json.NewDecoder(bytes.NewReader(data))
		var want, got []map[string]string
		for dec.More() {
			var row map[string]string
			if err := dec.Decode(&row); err != nil {
				t.Fatal(err)
			}
			want = append(want, row)
		}
		for _, row := range assertTimeQuery(t, db, search.Request{Query: query, Now: start}).Rows {
			got = append(got, row.Fields)
		}
		if len(want) == 0 || !reflect.DeepEqual(got, want) {
			t.Errorf("%s: expected %.500v, got %.500v", query, want, got)
		}
	}
}
