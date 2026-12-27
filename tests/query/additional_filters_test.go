package query_test

import (
	"net/url"
	"testing"

	"github.com/louis-co/open-vlogs/internal/testoracle"
)

func TestAdditionalFilterPipes(t *testing.T) {
	base, client := testoracle.Start(t)
	oracle, localServer := server{"VictoriaLogs", base, client}, local(t)
	oracle.seed(t)
	localServer.seed(t)
	compare := func(p probe) {
		t.Run(p.endpoint+"/"+p.name, func(t *testing.T) {
			want := p.observe(t, oracle)
			if got := p.observe(t, localServer); got != want {
				t.Errorf("%s %v\nVictoriaLogs: %s\nOpen VLogs: %s", p.query, p.params, want, got)
			}
		})
	}
	const (
		extra  = "extra_filters"
		stream = "extra_stream_filters"
		rows   = "* | fields id"
		count  = "* | stats count() n"
	)
	for _, api := range []struct {
		endpoint, query string
		params          url.Values
		bad             int
	}{
		{"query", rows, nil, 400},
		{"stats_query", count, options("time", end), 422},
		{"stats_query_range", count, options("step", "10s"), 422},
		{"hits", "*", options("step", "10s", "field", "level"), 400},
		{"field_values", "*", options("field", "level", "ignore_pipes", "1"), 400},
		{"streams", "*", nil, 400},
	} {
		for _, tc := range []struct {
			name, key, filter string
			status            int
		}{
			{"explicit", extra, "app:cart | filter level:error", 200},
			{"shorthand", extra, "app:cart | level:error", 200},
			{"stream", stream, `{app="cart"} | filter level:error`, 200},
			{"projection", extra, "app:cart | filter level:error | fields id", api.bad},
			{"aggregation", stream, `{app="cart"} | stats count()`, api.bad},
		} {
			params := options(tc.key, tc.filter)
			for k, v := range api.params {
				params[k] = v
			}
			compare(probe{endpoint: api.endpoint, name: tc.name, query: api.query, params: params, status: tc.status})
		}
	}
	for _, tc := range []struct {
		name   string
		params url.Values
	}{
		{"grouped", options(extra, "app:cart or app:worker | WHERE (level:error or level:warn) | zone:eu")},
		{"quoted-pipe", options(stream, `{app=~"cart|worker"} | "level":~"error|warn"`)},
		{"quoted-message", options(extra, `app:cart | "error"`)},
		{"negation", options(extra, "app:cart | not level:info | -level:debug")},
		{"nested", options(extra, "app:cart | trace:in(app:queue | fields trace)")},
		{"repeated", options(extra, "app:cart | level:error", extra, `{"user":"C"}`, stream, `{zone="eu"} | id:h`)},
		{"hidden", options(extra, "app:cart | level:error", "hidden_fields_filters", "level")},
		{"comment", options(extra, "app:cart # ignore | fields id\n | filter level:error;")},
		{"empty-selector", options(stream, "{} | level:error")},
	} {
		compare(probe{endpoint: "query", name: tc.name, query: rows, params: tc.params, get: true})
	}
	for _, tc := range []struct{ name, filter string }{
		{"missing-first", "| level:error"},
		{"missing-last", "app:cart |"},
		{"missing-middle", "app:cart || level:error"},
		{"empty-filter", "app:cart | filter"},
		{"missing-keyword", "app:cart | error"},
		{"missing-space", "app:cart | filter(level:error)"},
		{"json-tail", `{"app":"cart"} | level:error`},
		{"paging", "app:cart | limit 1 | level:error"},
		{"union", "app:cart | filter level:error | union (*)"},
		{"reserved", "app:cart | fields:id"},
	} {
		compare(probe{endpoint: "query", name: tc.name, query: rows, params: options(extra, tc.filter), status: 400})
	}
	// Raw events e and f fall in [10s,13s). Their shifted timestamps
	// are 15s and 17s, and no shifted event falls in the original window.
	const window = "_time:[2026-06-01T12:00:10Z,2026-06-01T12:00:13Z)"
	for _, tc := range []struct{ name, filter string }{
		{"raw-time", window},
		{"piped-raw-time", "* | filter " + window},
	} {
		compare(probe{endpoint: "stats_query", name: tc.name, query: "options(time_offset=5s) " + count, params: options("time", end, extra, tc.filter)})
	}
}
