package query_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"testing"

	"github.com/louis-co/open-vlogs/internal/testoracle"
)

func TestNumericProjectionOracle(t *testing.T) {
	base, client := testoracle.Start(t)
	ref, got := server{"VictoriaLogs", base, client}, local(t)
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	write := func(set, series string, values ...string) {
		for i, x := range values {
			if err := enc.Encode(map[string]string{
				"_time": fmt.Sprintf("2026-06-01T12:00:01.%09dZ", i), "_msg": "sample",
				"series": series, "set": set, "env": "prod", "x": x, "z": strconv.Itoa(i),
				"keep": strconv.FormatBool(i == 1 || i == 2 || set == "cross"),
				"part": strconv.FormatBool(i == 1 || i == 2), "size": fmt.Sprintf("%dKB", i+1),
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
	flush := func() {
		for _, s := range []server{ref, got} {
			s.write(t, "/insert/jsonline?_stream_fields=series", primary, body.String())
			s.write(t, "/internal/force_flush", tenant{}, "")
		}
		body.Reset()
	}
	write("units", "api", "10ms", "20ms")
	write("units", "web", "30ms", "40ms")
	write("spellings", "exponent", "1e2", "2e2", "3e2")
	write("spellings", "signed", "+10", "+20", "+30")
	write("spellings", "padded", "01", "02", "03")
	write("mixed", "constant", "Inf", "Inf", "Inf")
	write("mixed", "finite", "50", "100")
	write("both", "first", "Inf", "50", "100")
	write("both", "second", "Inf", "10", "20")
	write("filtered", "duration", "10ms", "20ms", "20ms", "30ms")
	write("filtered", "infinity", "50", "Inf", "Inf", "100")
	write("cross", "same", "Inf", "Inf")
	flush()
	write("excluded", "same", "50")
	write("cross", "other", "10")
	flush()

	check := func(name, q string, params ...string) {
		t.Run(name, func(t *testing.T) {
			p := probe{endpoint: "query", query: q, params: options(params...)}
			if p.params.Has("step") {
				p.endpoint = "stats_query_range"
			}
			want := p.observe(t, ref)
			actual := p.observe(t, got)
			if actual != want {
				t.Errorf("%s\nVictoriaLogs: %s\nOpen VLogs: %s", q, want, actual)
			}
			t.Log(actual)
		})
	}
	const totals = "sum(x) s, avg(x) a"
	check("spellings", "set:=spellings | fields series,x | stats by (series) "+totals)
	check("dashboard", "set:=units | fields series,x,size | stats by (series) sum(x) s, sum(size) b")
	check("count", "set:=units keep:=true | stats by (series,env) count() n, sum(x) s, sum(size) b")
	for _, pipe := range []string{"fields series,x", "keep series,x", "delete _stream"} {
		check(pipe, "set:=both | "+pipe+" | stats by (series) "+totals)
	}
	check("math", "set:=both | fields series,z | math z/z v | stats by (series) avg(v) a, max(v) hi")
	check("math-range", "set:=both | fields _time,series,z | math z/z v | stats by (series) avg(v) a, max(v) hi", "step", "10s")
	check("projected", "set:=mixed | fields x | stats "+totals)
	check("hidden-label", "set:=mixed | stats "+totals, "hidden_fields_filters", "series")
	check("hidden-stream", "set:=both | stats by (series) "+totals, "hidden_fields_filters", "_stream")
	for _, series := range []string{"duration", "infinity"} {
		q := "series:=" + series + " keep:=true | "
		check(series+"-time", q+"stats by (_time:10s) "+totals)
		check(series+"-range", q+"stats "+totals, "step", "10s")
		check(series+"-condition", q+"stats sum(x) if (keep:=true) s, count() n")
		check(series+"-extra", "series:="+series+" | stats "+totals, "extra_filters", "keep:=true")
		check(series+"-group", q+"stats by (part) "+totals)
		check(series+"-project", q+"fields series,x | stats by (series) "+totals)
	}
	check("deferred", "series:=duration keep:=true | stats rate_sum(x) r, sum(x) if (keep:=true) s, count_uniq(series) n, any(env) e")
	check("collections", "series:=duration keep:=true | stats sum(x) s, sum_len(x) l, values(x) v, uniq_values(x) u")
	check("split", "set:=cross keep:=true | stats by (series) "+totals)
	check("split-total", "set:=cross keep:=true | stats "+totals)
	check("split-condition", "set:=cross keep:=true | stats sum(x) if (keep:=true) s, count() n")
}
