package logmcp

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/testoracle"
)

// The reference launcher never talks to the operator's production endpoint.
func TestReferenceTools(t *testing.T) {
	base, client := testoracle.Start(t)
	write := func(path, body string) {
		t.Helper()
		r, err := http.NewRequestWithContext(t.Context(), "POST", base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Content-Type", "application/stream+json")
		r.Header.Set("AccountID", "7")
		r.Header.Set("ProjectID", "9")
		res, err := client.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, res.Body)
		_ = res.Body.Close()
		if res.StatusCode/100 != 2 {
			t.Fatalf("%s HTTP %d", path, res.StatusCode)
		}
	}
	now := time.Now().UTC()
	var rows strings.Builder
	encoder := json.NewEncoder(&rows)
	for i, app := range []string{"api", "db", "api", "outside"} {
		stamp := now.Add(time.Duration(i-4) * time.Minute)
		if app == "outside" {
			stamp = now.Add(-48 * time.Hour)
		}
		if err := encoder.Encode(object{"app": app, "trace_id": "example", "_msg": app + " test", "_time": stamp.Format(time.RFC3339Nano)}); err != nil {
			t.Fatal(err)
		}
	}
	write("/insert/jsonline?_stream_fields=app", rows.String())
	write("/internal/force_flush", "")
	s := newTestServer(t, configEnv{"VL_INSTANCE_ENTRYPOINT": base, "VL_DEFAULT_TENANT_ID": "7:9"})
	s.now = func() time.Time { return now }
	stats := "* | stats by (app) count() events"
	queries := map[string]object{
		"documentation":       {"query": "facets"},
		"facets":              {"query": "*", "start": "15m", "end": "now", "keep_const_fields": true},
		"field_names":         {"query": "*", "start": "15m"},
		"field_values":        {"query": "*", "start": "15m", "field": "app"},
		"flags":               {},
		"hits":                {"query": "*", "start": "15m", "step": "1m", "field": []string{"app"}},
		"query":               {"query": "*", "start": "15m"},
		"stats_query":         {"query": stats},
		"stats_query_range":   {"query": stats, "start": "15m", "step": "1m"},
		"stream_field_names":  {"query": "*", "start": "15m"},
		"stream_field_values": {"query": "*", "start": "15m", "field": "app"},
		"stream_ids":          {"query": "*", "start": "15m"},
		"streams":             {"query": "*", "start": "15m"},
		"investigate":         {"trace_id": "example", "start": "15m", "limit": 2},
		"compare_counts":      {"query": "trace_id:=example", "start": "6m"},
	}
	if len(queries) != len(s.tools) {
		t.Fatal("missing reference case")
	}
	for name, args := range queries {
		t.Run(name, func(t *testing.T) {
			result := call(t, s, name, args)
			text := result.Content[0].Text
			if result.IsError {
				t.Fatal(text)
			}
			if strings.Contains(text, "outside") {
				t.Fatal("out-of-range data returned")
			}
			var resultMap object
			if err := json.Unmarshal([]byte(text), &resultMap); err != nil {
				t.Fatal(err)
			}
			if name == "documentation" {
				if len(resultMap["sections"].([]any)) == 0 {
					t.Fatal("missing guide")
				}
				return
			}
			if name == "flags" {
				if len(resultMap["settings"].(object)) == 0 {
					t.Fatal("missing safe settings")
				}
				return
			}
			if resultMap["tenant"] != "7:9" || resultMap["notice"] != trustNotice {
				t.Error("incorrect scope")
			}
			if name == "query" {
				if len(resultMap["data"].([]any)) != 3 {
					t.Error("incorrect sample count")
				}
				return
			}
			data := resultMap["data"].(object)
			switch name {
			case "compare_counts":
				if data["earlier"] != "1" || data["later"] != "2" || data["change"] != "1" || data["change_percent"] != float64(100) {
					t.Fatalf("unexpected counts %v", data)
				}
			case "investigate":
				events := data["recent_events_oldest_first"].([]any)
				if len(events) != 2 || events[0].(object)["app"] != "db" || events[1].(object)["app"] != "api" {
					t.Fatal("invalid event order")
				}
			case "facets":
				if len(data["facets"].([]any)) == 0 {
					t.Error("missing facets")
				}
			case "stats_query", "stats_query_range":
				if len(data["data"].(object)["result"].([]any)) != 2 {
					t.Error("missing stats groups")
				}
			case "hits":
				if len(data["hits"].([]any)) != 2 {
					t.Error("missing hit groups")
				}
			default:
				if len(data["values"].([]any)) == 0 {
					t.Error("missing field or stream metadata")
				}
			}
		})
	}
}
