package query_test

import (
	"net/url"
	"testing"

	"github.com/louis-co/open-vlogs/internal/testoracle"
)

func TestProjectedLabels(t *testing.T) {
	checkProjectedLabels(t, local(t))
}

func TestProjectedLabelsOracle(t *testing.T) {
	base, client := testoracle.Start(t)
	checkProjectedLabels(t, server{"VictoriaLogs", base, client})
}

// Pin the same labels on both binaries. Decode only the outer response:
// re-marshalling example as a JSON object would erase alert identity.
func checkProjectedLabels(t *testing.T, s server) {
	s.seed(t)
	check := func(name, query, count, label string) {
		for _, api := range []string{"stats_query", "stats_query_range"} {
			t.Run(api+"/"+name, func(t *testing.T) {
				p := probe{endpoint: api, query: query, params: url.Values{"time": {end}}}
				want := map[string]any{"metric": map[string]string{"__name__": "n", "example": label}}
				if api == "stats_query" {
					want["value"] = []any{1780315240, count}
				} else {
					p.params = url.Values{"step": {"40s"}}
					want["values"] = [][]any{{1780315200, count}}
				}
				body := decode(t, read(t, s, p.request(t, s), 200)).(map[string]any)
				got := body["data"].(map[string]any)["result"]
				if normalize(got) != normalize([]any{want}) {
					t.Errorf("%s %s\ngot %s\nwant %s", s.label, query, normalize(got), normalize([]any{want}))
				}
			})
		}
	}
	const (
		maxLabel = `{"id":"k","_msg":"worker error"}`
		reversed = `{"_msg":"worker error","id":"k"}`
	)
	check("max", "* | stats count() n, row_max(ms,id,_msg) example", "12", maxLabel)
	check("max-reversed", "* | stats count() n, row_max(ms,_msg,id) example", "12", reversed)
	check("max-repeated", "* | stats count() n, row_max(ms,id,_msg,id) example", "12", maxLabel)
	check("max-sparse", "* | stats count() n, row_max(ms,missing,id,payload,_msg) example", "12", maxLabel)
	check("max-missing", "* | stats count() n, row_max(ms,missing) example", "12", "{}")
	check("max-escaped", "app:=cart | stats count() n, row_max(ms,id,_msg) example", "9", `{"id":"h","_msg":"bad, \"quote\"\ncontrol"}`)
	check("max-prefix", "* | stats count() n, row_max(ms,id,extra.*) example", "12", `{"extra.flag":"blue","id":"k"}`)
	// Scope the minimum to avoid the tie between b and i. Pin row_any to
	// one event so the comparison never depends on block arrival order.
	check("min", "app:=cart | stats count() n, row_min(ms,id,_msg) example", "9", `{"id":"b","_msg":"begin attempt"}`)
	check("min-reversed", "app:=cart | stats count() n, row_min(ms,_msg,id) example", "9", `{"_msg":"begin attempt","id":"b"}`)
	check("min-sparse-repeated", "id:=g | stats count() n, row_min(ms,id,user,ms,id,trace,_msg) example", "1", `{"id":"g","ms":"2","_msg":"trace missing"}`)
	check("any", "id:=k | stats count() n, row_any(id,_msg) example", "1", reversed)
	check("any-reversed", "id:=k | stats count() n, row_any(_msg,id) example", "1", reversed)
	check("any-sparse-repeated", "id:=g | stats count() n, row_any(id,trace,id,_msg,user) example", "1", `{"_msg":"trace missing","id":"g"}`)
	check("any-unicode", "id:=c | stats count() n, row_any(id,_msg) example", "1", `{"_msg":"error timeout — Ünicode","id":"c"}`)
	check("earlier-metric", "* | stats count(_msg) n, row_max(ms,id,_msg) example", "12", reversed)
	check("input-order", "id:=k | fields _time,id,ms,_msg | stats count() n, row_min(ms,_msg,id) example", "1", maxLabel)

	// Add the escape fixture only after the unfiltered 12-event probes.
	s.write(t, "/insert/jsonline?_stream_fields=app,zone", primary,
		`{"_time":"2026-06-01T12:00:08Z","id":"x","app":"cart","zone":"eu","ms":"8","a\"b":"O'Reilly <x>&\\u0026\t\r\n\b\f\u0001"}`)
	s.write(t, "/internal/force_flush", tenant{}, "")
	check("escaped-key-value", `id:=x | stats count() n, row_max(ms,id,"a\"b") example`, "1", `{"id":"x","a\"b":"O\u0027Reilly \u003cx>&\\u0026\t\r\n\b\f\u0001"}`)
}
