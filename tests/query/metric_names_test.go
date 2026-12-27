package query_test

import (
	"testing"

	"github.com/louis-co/open-vlogs/internal/testoracle"
)

func TestMetricNames(t *testing.T) {
	checkMetricNames(t, local(t))
}

func TestMetricNamesOracle(t *testing.T) {
	base, client := testoracle.Start(t)
	checkMetricNames(t, server{"VictoriaLogs", base, client})
}

// The release writes the generated __name__ first and the dimension last.
// Pin what JSON clients decode, including the multiplicity of series with
// identical visible labels. Only the order of whole series is immaterial.
func checkMetricNames(t *testing.T, s server) {
	s.write(t, "/insert/jsonline?_stream_fields=app", primary, `{"_time":"2026-06-01T12:00:01Z","__name__":"rejects","app":"cart","cost":"2","ms":"1"}
{"_time":"2026-06-01T12:00:02Z","__name__":"retries","app":"mail","cost":"3","ms":"1"}
{"_time":"2026-06-01T12:00:21Z","__name__":"rejects","app":"cart","cost":"5","ms":"1"}
{"_time":"2026-06-01T12:00:22Z","__name__":"retries","app":"mail","cost":"7","ms":"1"}
{"_time":"2026-06-01T12:00:23Z","__name__":"rejects","app":"cart","cost":"11","ms":"1"}`)
	s.write(t, "/internal/force_flush", tenant{}, "")

	type labels = map[string]string
	type series struct {
		metric                 labels
		instant, first, second string
	}
	check := func(name, query string, expected ...series) {
		for _, api := range []string{"stats_query", "stats_query_range"} {
			t.Run(api+"/"+name, func(t *testing.T) {
				p := probe{endpoint: api, query: query, params: options("time", end)}
				kind := "vector"
				if api == "stats_query_range" {
					kind = "matrix"
					p.params = options("step", "20s")
				}
				var result []any
				for _, e := range expected {
					row := map[string]any{"metric": e.metric}
					if kind == "vector" {
						row["value"] = []any{1780315240, e.instant}
					} else {
						row["values"] = [][]any{{1780315200, e.first}, {1780315220, e.second}}
					}
					result = append(result, row)
				}
				sortMultiset(result)
				want := "application/json " + normalize(map[string]any{"status": "success", "data": map[string]any{"resultType": kind, "result": result}})
				if got := p.observe(t, s); got != want {
					t.Errorf("%s %s\ngot %s\nwant %s", s.label, query, got, want)
				}
			})
		}
	}

	rejects := series{labels{"__name__": "rejects"}, "3", "1", "2"}
	retries := series{labels{"__name__": "retries"}, "2", "1", "1"}
	cart := series{labels{"__name__": "cart"}, "3", "1", "2"}
	mail := series{labels{"__name__": "mail"}, "2", "1", "1"}
	const byApp = "* | stats by (app) count() c | "
	check("group", "* | stats by (__name__) count() c", rejects, retries)
	check("rename", byApp+"rename app as __name__", cart, mail)
	check("copy", byApp+"copy app as __name__",
		series{labels{"__name__": "cart", "app": "cart"}, "3", "1", "2"},
		series{labels{"__name__": "mail", "app": "mail"}, "2", "1", "1"})
	// Keep the range bucket without creating a missing _time column on instant queries.
	check("project-copy", byApp+"copy app as __name__ | fields _time*,__name__,c", cart, mail)
	check("format", byApp+`format "errors_<app>" as __name__`,
		series{labels{"__name__": "errors_cart", "app": "cart"}, "3", "1", "2"},
		series{labels{"__name__": "errors_mail", "app": "mail"}, "2", "1", "1"})
	check("escaped-format", `* | stats count() c | format "a\"\nλ" as __name__`,
		series{labels{"__name__": "a\"\nλ"}, "5", "2", "3"})
	check("multiple-values", "* | stats by (__name__) count() c, sum(cost) total", rejects, retries,
		series{labels{"__name__": "rejects"}, "18", "2", "16"},
		series{labels{"__name__": "retries"}, "10", "3", "7"})
	check("identical-values", "* | stats by (__name__) count() c, sum(ms) total", rejects, retries, rejects, retries)
	check("projected-row", "* | stats by (app) count() c, row_max(cost,app) __name__ | delete app",
		series{labels{"__name__": `{"app":"cart"}`}, "3", "1", "2"},
		series{labels{"__name__": `{"app":"mail"}`}, "2", "1", "1"})

	const bucket = "8.799e-01...1.000e+00"
	check("histogram", "* | stats by (__name__) histogram(ms) h",
		series{labels{"__name__": "rejects", "vmrange": bucket}, "3", "1", "2"},
		series{labels{"__name__": "retries", "vmrange": bucket}, "2", "1", "1"})
	bins := series{labels{"__name__": "latency", "vmrange": bucket}, "5", "2", "3"}
	check("multiple-histograms", `* | stats histogram(ms) a, histogram(ms) b | format "latency" as __name__`, bins, bins)
	check("default-bucket", "* | stats histogram(ms) h", series{labels{"__name__": "h_bucket", "vmrange": bucket}, "5", "2", "3"})
	check("inferred", "* | stats count()", series{labels{"__name__": "count(*)"}, "5", "2", "3"})
	check("inferred-with-group", "* | stats by (__name__) count()", rejects, retries)
	empty := series{labels{"__name__": ""}, "5", "2", "3"}
	check("missing-group", "* | delete __name__ | stats by (__name__) count() c", empty)
	check("empty-format", `* | stats count() c | format "" as __name__`, empty)
	check("drop-name", `* | stats count() c | format "discard" as __name__ | delete __name__`, series{labels{"__name__": "c"}, "5", "2", "3"})
	check("measurement-name", "* | stats count() __name__, sum(cost) total",
		series{labels{"__name__": "__name__"}, "5", "2", "3"},
		series{labels{"__name__": "total"}, "28", "5", "23"})
}
