package query_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"testing"

	"github.com/louis-co/open-vlogs/internal/testoracle"
)

func TestRankingOracle(t *testing.T) {
	base, client := testoracle.Start(t)
	ref, got := server{"VictoriaLogs", base, client}, local(t)
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	write := func(series string, values ...string) {
		for i, x := range values {
			if err := enc.Encode(map[string]string{
				"_time": fmt.Sprintf("2026-06-01T12:00:01.%09dZ", i), "_msg": "sample",
				"series": series, "x": x, "id": "r" + strconv.Itoa(i), "part": strconv.Itoa(i % 2),
				"y": [...]string{"-5", "10", "20", "40"}[i%4],
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
	write("plus", "50", "100", "+Infinity")
	write("negative", "-5", "10", "+Infinity")
	write("minus", "-5", "10", "-Infinity")
	write("padded", "-5", "10", "-Inf ")
	write("short", "-5", "10", "-Inf")
	write("cycle", "50abc", "-Infinity", "-bar")
	write("natural", "50", "100", "50abc")
	write("ties", "Inf", "+Inf", "inf")
	write("same", "+Infinity", "50", "+Infinity")
	write("math", "0", "1", "2", "3")
	for _, s := range []server{ref, got} {
		s.write(t, "/insert/jsonline?_stream_fields=series", primary, body.String())
		s.write(t, "/internal/force_flush", tenant{}, "")
	}
	check := func(name, series, pipes string) {
		t.Run(name, func(t *testing.T) {
			p := probe{endpoint: "query", query: "series:=" + series + " | " + pipes}
			want := p.observe(t, ref)
			if actual := p.observe(t, got); actual != want {
				t.Errorf("%s\nVictoriaLogs: %s\nOpen VLogs: %s", p.query, want, actual)
			}
		})
	}
	const ranks = "stats min(x) lo, max(x) hi, field_min(x,id) flo, field_max(x,id) fhi, row_min(x,id) rlo, row_max(x,id) rhi, median(x) med, quantile(0.1,x) q10, quantile(0.9,x) q90, uniq_values(x) uq"
	for _, series := range []string{"plus", "minus", "padded", "short", "cycle", "natural"} {
		check("ranks-"+series, series, ranks)
	}
	for _, series := range []string{"plus", "negative", "minus", "padded", "short", "cycle", "natural"} {
		check("objects-"+series, series, "stats json_values(id,x) sort by (x asc,id asc) j")
	}
	check("limited", "plus", "stats uniq_values(x) limit 2 u, json_values(id,x) sort by (x desc,id asc) limit 2 j")
	check("ties", "ties", "stats field_min(x,id) lo, field_max(x,id) hi, json_values(id,x) sort by (x asc) j")
	check("secondary", "same", "stats json_values(id,x) sort by (x asc,id desc) j")
	const extrema = "stats min(v) lo, max(v) hi, min(v,y) mlo, max(v,y) mhi, max(y,v) rev"
	const conditional = "stats min(v) if (part:=0) lo, max(v) if (part:=0) hi, max(v) if (part:=1) other, max(v,y) if (part:=0) mixed, max(v,y) if (id:=r0) first"
	for _, tc := range []struct{ name, expr string }{{"mixed", "x/x"}, {"all", "0/0"}} {
		check("float-"+tc.name, "math", "math "+tc.expr+" v | "+extrema)
		check("conditional-"+tc.name, "math", "math "+tc.expr+" v | "+conditional)
	}
	check("two-floats", "math", "math 0/0 v, x/x w | stats min(v,w) lo, max(v,w) hi, max(w,v) rev")
	check("float-prefix", "math", "math 0/0 val1, x/x val2 | stats min(val*) lo, max(val*) hi")
}
