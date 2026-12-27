package query_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"testing"

	"github.com/louis-co/open-vlogs/internal/testoracle"
)

// Use a separate stream for each input series so that the reference can
// distinguish constant fields from dictionaries and higher-cardinality text.
func TestNonfiniteOracle(t *testing.T) {
	base, client := testoracle.Start(t)
	ref, got := server{"VictoriaLogs", base, client}, local(t)
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	write := func(series string, values ...string) {
		for i, x := range values {
			y := "30"
			if i == 0 {
				y = "-Inf"
			}
			if err := enc.Encode(map[string]string{
				"_time": fmt.Sprintf("2026-06-01T12:00:01.%09dZ", i), "_msg": "sample",
				"series": series, "idx": strconv.Itoa(i), "part": strconv.Itoa(i % 2),
				"latency": x, "other": y, "fixed": "Inf", "cost": "10",
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
	spellings := []struct{ name, value string }{
		{"long", "Infinity"}, {"pluslong", "+Infinity"}, {"minuslong", "-Infinity"},
		{"mixedlong", "iNFiNiTy"}, {"short", "Inf"}, {"plus", "+Inf"}, {"minus", "-Inf"},
		{"lower", "inf"}, {"mixed", "-iNF"}, {"upper", "+INF"},
		{"space", " Inf"}, {"trailing", "-Inf "}, {"nan", "NaN"}, {"signednan", "+NaN"},
		{"overflow", "1e999"}, {"word", "unknown"}, {"unit", "2ms"}, {"exponent", "1e2"},
		{"normal", "75"}, {"decimal", "-0.5"}, {"negativenan", "-NaN"}, {"boundary", "1e18"},
	}
	for _, tc := range spellings {
		write(tc.name, "50", "100", tc.value)
	}
	write("opposed", "50", "100", "+Inf", "-Inf")
	write("reverse", "-Inf", "+Inf", "50", "100")
	write("constant", "Inf", "Inf", "Inf")
	write("negative", "-Inf", "-Inf", "-Inf")
	write("empty", "NaN", "Infinity", "invalid")
	write("tokens", "Inf", "nonnumeric", "NaN")
	write("zeros", "0", "1", "2")
	write("signs", "-1", "1", "0")
	for _, tc := range []struct{ name, tail string }{{"text", "Infinity"}, {"textinf", "Inf"}, {"numbers", "301"}} {
		var values []string
		for i := 1; i <= 300; i++ {
			values = append(values, strconv.Itoa(i))
		}
		write(tc.name, append(values, tc.tail)...)
	}
	for _, s := range []server{ref, got} {
		s.write(t, "/insert/jsonline?_stream_fields=series", primary, body.String())
		s.write(t, "/internal/force_flush", tenant{}, "")
	}

	compare := func(p probe) {
		t.Run(p.endpoint+"/"+p.name, func(t *testing.T) {
			want := p.observe(t, ref)
			if actual := p.observe(t, got); actual != want {
				t.Errorf("%s\nVictoriaLogs: %s\nOpen VLogs: %s", p.query, want, actual)
			}
		})
	}
	check := func(name, series, pipes string) {
		compare(probe{endpoint: "query", name: name, query: "series:=" + series + " | " + pipes})
	}
	const totals = "sum(latency) s, rate_sum(latency) r, avg(latency) a"
	const metrics = totals + ", stddev(latency) d, min(latency) lo, max(latency) hi"
	const histogram = "histogram(latency) h"
	for _, tc := range spellings {
		check("reduction-"+tc.name, tc.name, "stats "+metrics)
		check("histogram-"+tc.name, tc.name, "stats "+histogram)
	}
	for _, series := range []string{"opposed", "reverse", "constant", "negative", "empty", "tokens", "text", "textinf", "numbers"} {
		check("reduction-"+series, series, "stats "+metrics)
		check("histogram-"+series, series, "stats "+histogram)
	}
	check("threshold-average", "long", "stats avg(latency) a | filter a:<90")
	check("threshold-deviation", "short", "stats stddev(latency) d | filter d:>20")
	check("series-key", "short", "stats by (series) "+metrics)
	check("row-key", "short", "stats by (part) "+metrics+", "+histogram)
	check("row-key-direct", "minus", "stats by (part) "+metrics)
	check("time-key", "short", "stats by (_time:10s) "+metrics)
	check("conditional", "short", "stats sum(latency) if (idx:=2) s, avg(latency) if (idx:=2) a")
	check("window", "short", "running_stats sum(latency) s | fields idx,s")
	check("constant-and-variable", "short", "stats sum(fixed,cost) s, avg(fixed,cost) a, stddev(fixed,cost) d, histogram(fixed) h")
	for _, tc := range []struct{ name, series, fields string }{
		{"across", "short", "latency,other"}, {"across-reverse", "short", "other,latency"},
		{"after-cancellation", "short", "latency,other,cost"}, {"before-cancellation", "short", "cost,latency,other"},
		{"after-opposed", "opposed", "latency,cost"}, {"before-opposed", "opposed", "cost,latency"},
		{"long-and-finite", "long", "latency,cost"},
	} {
		check(tc.name, tc.series, fmt.Sprintf("stats sum(%[1]s) s, rate_sum(%[1]s) r, avg(%[1]s) a, stddev(%[1]s) d", tc.fields))
	}
	for _, tc := range []struct{ name, series, expr string }{
		{"positive", "short", "latency"}, {"negative", "minus", "latency"}, {"opposed", "signs", "latency/0"},
		{"long", "long", "latency"}, {"nan", "zeros", "latency/latency"}, {"all-nan", "zeros", "0/0"},
	} {
		check("math-"+tc.name, tc.series, "math "+tc.expr+" latency | stats "+metrics+", "+histogram)
	}

	for _, ep := range []string{"stats_query", "stats_query_range"} {
		params := options("time", end)
		if ep == "stats_query_range" {
			params.Set("step", "10s")
		}
		for _, series := range []string{"long", "short", "minus", "opposed", "constant", "normal"} {
			compare(probe{endpoint: ep, name: series, params: params, query: "series:=" + series + " | stats " + totals + ", stddev(latency) d"})
		}
	}
}
