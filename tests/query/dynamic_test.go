package query_test

import (
	"bufio"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

func counts(t *testing.T, s server, p probe) map[string]int {
	t.Helper()
	var result struct {
		Values []struct {
			Value string
			Hits  int
		}
	}
	if err := json.Unmarshal(read(t, s, p.request(t, s), 200), &result); err != nil {
		t.Fatal(err)
	}
	if result.Values == nil {
		t.Fatal("missing values array")
	}
	out := map[string]int{}
	for _, v := range result.Values {
		if _, ok := out[v.Value]; ok {
			t.Fatal("duplicate metadata entry")
		}
		out[v.Value] = v.Hits
	}
	return out
}

func compareIDs(t *testing.T, pair [2]server) {
	// Stream ID suffixes are database-specific. Compare the mapping back
	// to full stream labels and actual matching rows in each database.
	var signatures [2]string
	for i, s := range pair {
		byID := counts(t, s, probe{endpoint: "stream_ids", query: "*"})
		byStream := counts(t, s, probe{endpoint: "streams", query: "*"})
		if len(byID) != 4 || len(byID) != len(byStream) {
			t.Fatalf("%s stream counts %v, %v", s.label, byID, byStream)
		}
		matches := map[string][]string{}
		for id, n := range byID {
			if _, err := hex.DecodeString(id); err != nil || len(id) != 48 || !strings.HasPrefix(id, "0000000700000009") {
				t.Fatalf("%s invalid ID %q", s.label, id)
			}
			p := probe{endpoint: "query", query: "_stream_id:" + id + " | fields _stream,_stream_id,id"}
			raw := read(t, s, p.request(t, s), 200)
			var ids []string
			var label string
			dec := json.NewDecoder(strings.NewReader(string(raw)))
			for dec.More() {
				var row map[string]string
				if err := dec.Decode(&row); err != nil {
					t.Fatal(err)
				}
				if row["_stream_id"] != id || row["id"] == "" || label != "" && label != row["_stream"] {
					t.Fatal("stream ID selected unrelated row")
				}
				label = row["_stream"]
				ids = append(ids, row["id"])
			}
			if len(ids) != n || byStream[label] != n || matches[label] != nil {
				t.Fatalf("%s inconsistent label counts for %s", s.label, id)
			}
			slices.Sort(ids)
			matches[label] = ids
		}
		signatures[i] = normalize(matches)
	}
	if signatures[0] != signatures[1] {
		t.Errorf("stream selections differ: %v", signatures)
	}
}

func compareTenantCoverage(t *testing.T, pair [2]server) {
	// The reference finds all tenants for the selected UTC day. Open
	// VLogs requires an event inside the actual requested interval.
	p := probe{endpoint: "tenant_ids", query: "*", params: options("start", "2026-06-01T12:00:10Z")}
	for i, s := range pair {
		want := []string{
			`application/json [{"account_id":7,"project_id":10},{"account_id":7,"project_id":9},{"account_id":9,"project_id":0}]`,
			`application/json [{"account_id":7,"project_id":9}]`,
		}[i]
		if got := p.observe(t, s); got != want {
			t.Errorf("%s tenant coverage %s, expected %s", s.label, got, want)
		}
	}
}

func compareCoverage(t *testing.T, pair [2]server) {
	// Explicitly pin a known difference. A physical column in a stream
	// block and a nonempty event field answer different coverage questions.
	p := probe{endpoint: "field_names", query: "*"}
	for i, s := range pair {
		values := counts(t, s, p)
		want := []map[string]int{
			{"app": 12, "extra.flag": 12, "user": 12, "trace": 12, "payload": 10, "tags": 8, "ms": 11},
			{"app": 12, "extra.flag": 7, "user": 10, "trace": 11, "payload": 4, "tags": 4, "ms": 11},
		}[i]
		for key, n := range want {
			if values[key] != n {
				t.Errorf("%s field_names %s got %d, expected %d", s.label, key, values[key], n)
			}
		}
	}
	t.Log("known physical coverage difference: extra.flag is populated on seven events in blocks containing twelve selected events")
}

func compareTruncation(t *testing.T, pair [2]server) {
	// The documented limit-overflow sample may vary on every reference
	// request. Check actual membership, cardinality and zeroed hit counts.
	for _, s := range pair {
		for _, api := range []string{"field_values", "stream_field_values", "streams", "stream_ids"} {
			p := probe{endpoint: api, query: "*", params: options("field", "app")}
			all := counts(t, s, p)
			p.params.Set("limit", "2")
			values := counts(t, s, p)
			if len(values) != 2 || len(all) <= len(values) {
				t.Errorf("%s %s: unexpected result size", s.label, api)
			}
			for key, hits := range values {
				if all[key] == 0 || hits != 0 {
					t.Errorf("%s %s: value %s had %d hits", s.label, api, key, hits)
				}
			}
		}
	}
}

func compareTail(t *testing.T, pair [2]server) {
	const path = "/insert/jsonline?_stream_fields=app"
	row := func(id string, ns int64) string {
		return fmt.Sprintf(`{"_time":"%s","id":"%s","_msg":"tail %s","app":"streaming"}`+"\n", time.Unix(0, ns).UTC().Format(time.RFC3339Nano), id, id)
	}
	for _, s := range pair {
		t.Run(s.label, func(t *testing.T) {
			past := time.Now().Add(-4 * time.Second).UnixNano()
			s.write(t, path, primary, row("history1", past)+row("history2", past+1))
			s.write(t, "/internal/force_flush", tenant{}, "")
			v := url.Values{"query": {"app:=streaming | fields _time,id"}, "start_offset": {"30s"}, "offset": {"0s"}, "refresh_interval": {"100ms"}}
			res := s.query(t, "GET", "tail", v, primary)
			defer res.Body.Close()
			if res.StatusCode != 200 || res.Header.Get("Content-Type") != "application/x-ndjson" {
				t.Fatalf("tail HTTP %d %s", res.StatusCode, res.Header.Get("Content-Type"))
			}
			sc := bufio.NewScanner(res.Body)
			next := func(expected int64) string {
				t.Helper()
				if !sc.Scan() {
					t.Fatal("tail ended", sc.Err())
				}
				var m map[string]string
				if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
					t.Fatal(err)
				}
				ts, err := time.Parse(time.RFC3339Nano, m["_time"])
				if err != nil || ts.UnixNano() != expected || len(m) != 2 {
					t.Fatal("invalid projected event", m)
				}
				return m["id"]
			}
			for i := range 2 {
				if id := next(past + int64(i)); id != "history"+strconv.Itoa(i+1) {
					t.Fatalf("unexpected history %q", id)
				}
			}
			ns := time.Now().UnixNano()
			s.write(t, path, other, row("foreign", ns))
			s.write(t, path, primary, row("first", ns)+row("second", ns))
			s.write(t, "/internal/force_flush", tenant{}, "")
			ids := []string{next(ns), next(ns)}
			slices.Sort(ids)
			if !slices.Equal(ids, []string{"first", "second"}) {
				t.Fatalf("lost simultaneous events or crossed tenant: %v", ids)
			}
		})
	}
}

// Each fixture includes an old sentinel that must never be emitted, and
// events either side of the delivery boundary. Both servers read from a
// flushed snapshot with no writes after the tail starts.
func compareTailWindow(t *testing.T, pair [2]server, history, delay string, first, second int) {
	for _, s := range pair {
		t.Run(s.label, func(t *testing.T) {
			app := "window" + strconv.Itoa(first)
			now := time.Now().UTC()
			ts := func(age int) string { return now.Add(-time.Duration(age) * time.Second).Format(time.RFC3339Nano) }
			var rows strings.Builder
			ages := []int{second, first + 12, first}
			if first == 45 {
				ages = append(ages, 20, 5)
			}
			if first == 8 {
				ages = append(ages, 4, 2)
			}
			for _, age := range ages {
				fmt.Fprintf(&rows, `{"_time":%q,"_msg":"age%d","app":%q}`+"\n", ts(age), age, app)
			}
			s.write(t, "/insert/jsonline?_stream_fields=app", primary, rows.String())
			s.write(t, "/internal/force_flush", tenant{}, "")
			v := url.Values{"query": {"app:=" + app + " | fields _time,_msg"}, "refresh_interval": {"100ms"}}
			if history != "" {
				v.Set("start_offset", history)
			}
			if delay != "" {
				v.Set("offset", delay)
			}
			res := s.query(t, "GET", "tail", v, primary)
			defer res.Body.Close()
			if res.StatusCode != 200 {
				t.Fatalf("tail HTTP %d", res.StatusCode)
			}
			dec := json.NewDecoder(res.Body)
			for _, age := range []int{first, second} {
				var event map[string]string
				if err := dec.Decode(&event); err != nil {
					t.Fatalf("reading age%d: %v", age, err)
				}
				got, err := time.Parse(time.RFC3339Nano, event["_time"])
				if err != nil || got.UnixNano() != now.Add(-time.Duration(age)*time.Second).UnixNano() || event["_msg"] != "age"+strconv.Itoa(age) {
					t.Fatalf("expected age%d, got %v", age, event)
				}
				lag := 5 * time.Second
				if delay != "" {
					lag, _ = time.ParseDuration(delay)
				}
				if time.Now().Before(got.Add(lag - 50*time.Millisecond)) {
					t.Fatalf("premature delivery of age%d", age)
				}
			}
		})
	}
}

// The selection window trails real time, but now() in math still measures
// actual age. The older sentinel is in the history window, outside the filter.
func compareDelayedClock(t *testing.T, pair [2]server) {
	for _, s := range pair {
		t.Run(s.label, func(t *testing.T) {
			now := time.Now().UTC()
			var rows strings.Builder
			for _, age := range []int{49, 36, 3} {
				stamp := now.Add(-time.Duration(age) * time.Second).Format(time.RFC3339Nano)
				fmt.Fprintf(&rows, `{"_time":%q,"_msg":"age%d","app":"delayedclock"}`+"\n", stamp, age)
			}
			s.write(t, "/insert/jsonline?_stream_fields=app", primary, rows.String())
			s.write(t, "/internal/force_flush", tenant{}, "")
			v := url.Values{
				"query":  {"_time:11s app:=delayedclock | filter _time:[now-10s,now] | math (now()-_time)/1s age | fields _time,_msg,age"},
				"offset": {"30s"}, "start_offset": {"21s"}, "refresh_interval": {"100ms"},
				"time": {now.Add(-50 * time.Second).Format(time.RFC3339Nano)},
			}
			res := s.query(t, "GET", "tail", v, primary)
			defer res.Body.Close()
			if res.StatusCode != 200 {
				t.Fatalf("tail HTTP %d", res.StatusCode)
			}
			var event map[string]string
			if err := json.NewDecoder(res.Body).Decode(&event); err != nil {
				t.Fatal(err)
			}
			stamp := now.Add(-36 * time.Second)
			age, err := strconv.ParseFloat(event["age"], 64)
			if err != nil || !(age >= 35.95 && age <= time.Since(stamp).Seconds()+0.05) || event["_msg"] != "age36" || event["_time"] != stamp.Format(time.RFC3339Nano) {
				t.Fatalf("expected the message aged 36s and wall-clock age, got %v", event)
			}
		})
	}
}

// At first delivery the source row is too young for the age predicate.
// A later refresh must consider it again, even when the caller skipped history.
// time_add affects the output timestamp only, never delivery eligibility.
func compareRollingOverlap(t *testing.T, pair [2]server) {
	for _, s := range pair {
		t.Run(s.label, func(t *testing.T) {
			stamp := time.Now().UTC().Add(-time.Second)
			row := fmt.Sprintf(`{"_time":%q,"app":"tailoverlap","_msg":"moving"}`+"\n", stamp.Format(time.RFC3339Nano))
			s.write(t, "/insert/jsonline?_stream_fields=app", primary, row)
			s.write(t, "/internal/force_flush", tenant{}, "")
			v := url.Values{"query": {"_time:>1s app:=tailoverlap | time_add -20s | fields _time,_msg"}, "offset": {"2s"}, "start_offset": {"0s"}, "refresh_interval": {"100ms"}}
			res := s.query(t, "GET", "tail", v, primary)
			defer res.Body.Close()
			if res.StatusCode != 200 {
				t.Fatalf("tail HTTP %d", res.StatusCode)
			}
			var event map[string]string
			if err := json.NewDecoder(res.Body).Decode(&event); err != nil {
				t.Fatal(err)
			}
			got, err := time.Parse(time.RFC3339Nano, event["_time"])
			if err != nil || !got.Equal(stamp.Add(-20*time.Second)) || event["_msg"] != "moving" || time.Since(stamp) < 2950*time.Millisecond {
				t.Fatalf("wrong delivery clock or result for age %v: %v", time.Since(stamp), event)
			}
		})
	}
}
