package query_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/louis-co/open-vlogs/internal/testoracle"
)

func TestNumericGroupingOracle(t *testing.T) {
	base, client := testoracle.Start(t)
	ref, got := server{"VictoriaLogs", base, client}, local(t)
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	seq := 0
	write := func(set, series, part string, fields map[string]string) {
		seq++
		fields["_time"] = fmt.Sprintf("2026-06-01T12:00:01.%09dZ", seq)
		fields["_msg"], fields["set"], fields["series"], fields["part"] = "sample", set, series, part
		if err := enc.Encode(fields); err != nil {
			t.Fatal(err)
		}
	}
	write("gmm", "gmm", "0", map[string]string{"keep": "true", "z": "0", "y": "10"})
	write("gmm", "gmm", "0", map[string]string{"keep": "true", "z": "2", "y": "20"})
	write("gmm", "gmm", "1", map[string]string{"keep": "true", "z": "3", "y": "30"})
	write("gmm", "gmm", "1", map[string]string{"keep": "false", "z": "0", "y": "40"})

	write("nan2s", "h1", "0", map[string]string{"z": "0", "y": "10"})
	write("nan2s", "h1", "0", map[string]string{"z": "0", "y": "15"})
	write("nan2s", "h2", "0", map[string]string{"z": "1", "y": "20"})
	write("nan2s", "h2", "0", map[string]string{"z": "2", "y": "25"})

	write("mixgrp", "mg_s1", "0", map[string]string{"a": "10", "sign": "1", "c": "20"})
	write("mixgrp", "mg_s1", "0", map[string]string{"a": "10", "sign": "-1", "c": "20"})
	write("mixgrp", "mg_s2", "0", map[string]string{"a": "5", "sign": "1", "c": "5"})
	write("mixgrp", "mg_s2", "1", map[string]string{"a": "5", "sign": "1", "c": "5"})

	write("colord", "colord", "0", map[string]string{"a": "+Inf", "c": "20", "y": "10"})
	write("colord", "colord", "0", map[string]string{"a": "-Inf", "c": "20", "y": "20"})
	write("order3", "order3", "0", map[string]string{"a": "Inf", "y": "-Inf", "c": "10"})
	write("order3", "order3", "0", map[string]string{"a": "50", "y": "30", "c": "10"})
	write("order3", "order3", "0", map[string]string{"a": "100", "y": "30", "c": "10"})
	for _, s := range []server{ref, got} {
		s.write(t, "/insert/jsonline?_stream_fields=series", primary, body.String())
		s.write(t, "/internal/force_flush", tenant{}, "")
	}
	check := func(name, q string) {
		t.Run(name, func(t *testing.T) {
			p := probe{endpoint: "query", name: name, query: q}
			want := p.observe(t, ref)
			if actual := p.observe(t, got); actual != want {
				t.Errorf("%s\nVictoriaLogs: %s\nOpen VLogs: %s", q, want, actual)
			}
		})
	}
	check("prefix", "set:=gmm | math z/z v1 | stats by (part) min(v*) lo, max(v*) hi")
	check("conditional", "set:=gmm | math z/z v | stats by (part) min(v,y) if (keep:=true) lo, max(v,y) if (keep:=true) hi")
	const extrema = "min(v,y) lo, max(v,y) hi, max(v) mv, min(v) lv"
	check("streams", "set:=nan2s | math z/z v | stats "+extrema)
	check("grouped-streams", "set:=nan2s | math z/z v | stats by (part) "+extrema)
	check("conditional-whole", "set:=gmm | math z/z v1 | stats max(v1,y) if (keep:=true) hi, max(v*) if (keep:=true) hp, max(v*) h")

	const totals = " | math sign/0 b | stats by (part) sum(a,b,c) s, rate_sum(a,b,c) r, avg(a,b,c) av"
	check("mixed", "set:=mixgrp"+totals)
	check("whole-only", "series:=mg_s1"+totals)
	check("rows-only", "series:=mg_s2"+totals)

	check("order", "set:=colord | stats sum(a,c) ac, sum(c,a) ca, rate_sum(c,a) r")
	check("order-reverse", "set:=colord | stats sum(c,a) ca, sum(a,c) ac, rate_sum(a,c) r")
	check("order-three", "set:=order3 | stats sum(a,y,c) s, rate_sum(a,y,c) r, sum(c,a,y) reverse, avg(a,y,c) av")
	check("order-projected", "set:=colord | fields c, a | stats sum(a,c) ac, sum(c,a) ca")
	check("order-prefix", "set:=colord | stats sum(c,a) ca, sum(a,c) ac, sum(*) all")
	check("order-earlier-metric", "set:=colord | stats max(c) mc, sum(a,c) ac")
	check("order-rate-first", "set:=colord | stats rate_sum(a,c) r, sum(c,a) ca")
}
