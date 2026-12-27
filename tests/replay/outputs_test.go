package replay_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"testing"
)

// Replay checks exact numeric equality and every point. Check independent
// fixture totals too, so identical empty or wrong answers cannot pass.
func checkStats(t *testing.T, r request, data []byte) {
	t.Helper()
	type sample [2]json.RawMessage
	var result struct {
		Data struct {
			Result []struct {
				Metric map[string]string
				Value  sample
				Values []sample
			}
		}
	}
	if err := json.Unmarshal(data, &result); err != nil {
		t.Fatal(err)
	}
	got := map[string]float64{}
	for _, series := range result.Data.Result {
		key := series.Metric["service"]
		if region := series.Metric["region"]; region != "" {
			key = region + "/" + key
		}
		points := series.Values
		if r.API == "stats_query" {
			points = []sample{series.Value}
		}
		if _, exists := got[key]; exists || series.Metric["__name__"] != r.metric || len(points) == 0 {
			t.Fatalf("unexpected or empty series: %s", data)
		}
		for _, p := range points {
			var value string
			if err := json.Unmarshal(p[1], &value); err != nil {
				t.Fatal(err)
			}
			n, err := strconv.ParseFloat(value, 64)
			if err != nil {
				t.Fatal(err)
			}
			if r.metric == "p95" {
				// The largest bucket percentile is known for each service.
				got[key] = max(n, got[key])
			} else {
				got[key] += n
			}
		}
	}
	if !maps.Equal(got, r.want) {
		t.Errorf("%s: got %v, want %v (%s)", r.Query, got, r.want, data)
	}
}

// Require all the original fields and multiplicities even in the raw
// comparison where the storage-specific stream identifiers differ.
func checkRows(t *testing.T, r request, seed string, data []byte) {
	t.Helper()
	key := func(row map[string]string) string {
		b, err := json.Marshal(row)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	want := map[string]int{}
	d := json.NewDecoder(strings.NewReader(seed))
	for d.More() {
		var event map[string]any
		if err := d.Decode(&event); err != nil {
			t.Fatal(err)
		}
		if r.focused && (event["service"] != "checkout" || event["region"] != "east" || event["level"] != "error") {
			continue
		}
		row := map[string]string{}
		for k, v := range event {
			row[k] = fmt.Sprint(v)
		}
		row["_stream"] = fmt.Sprintf(`{host=%q,region=%q,service=%q}`, row["host"], row["region"], row["service"])
		want[key(row)]++
	}
	got := map[string]int{}
	d = json.NewDecoder(bytes.NewReader(data))
	var previous string
	for d.More() {
		var row map[string]string
		if err := d.Decode(&row); err != nil {
			t.Fatal(err)
		}
		if r.raw {
			if row["_stream_id"] == "" {
				t.Fatal("missing raw stream id")
			}
			delete(row, "_stream_id")
		}
		if r.Order == "ordered" && previous != "" && previous < row["_time"] {
			t.Fatalf("not newest first: %s", data)
		}
		previous = row["_time"]
		got[key(row)]++
	}
	if !maps.Equal(got, want) {
		t.Errorf("%s: got %v, want %v", r.Query, got, want)
	}
}
