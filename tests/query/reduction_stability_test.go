package query_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"testing"

	"github.com/louis-co/open-vlogs/internal/testoracle"
)

func TestReductionStabilityOracle(t *testing.T) {
	base, client := testoracle.Start(t)
	ref, got := server{"VictoriaLogs", base, client}, local(t)
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	write := func(set, series string, values ...string) {
		for i, x := range values {
			if err := enc.Encode(map[string]string{
				"_time": fmt.Sprintf("2026-06-01T12:00:01.%09dZ", i), "_msg": "sample", "series": series, "set": set,
				"x": x, "z": strconv.Itoa(i), "part": strconv.Itoa(i / 2), "keep": strconv.FormatBool(i == 1 || i == 2),
				"sign": []string{"1", "-1", "1", "1"}[i%4], "fixed": "Inf", "unit": "2ms", "exp": "1e2", "plus": "+50", "zero": "05",
				"p1": x, "p2": []string{"-Inf", "30", "30", "30"}[i%4], "p3": "10",
				"a": "10", "c": "20",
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
	write("both", "first", "Inf", "50", "100")
	write("both", "second", "Inf", "10", "20")
	write("filtered", "vary", "50", "Inf", "Inf", "100")
	write("mixed", "constant", "Inf", "Inf", "Inf")
	write("mixed", "finite", "50", "100")
	write("decimal", "units", "10ms", "20ms", "30ms")
	write("decimal", "exponents", "1e2", "2e2", "3e2")
	write("decimal", "bytes", "1KB", "2KB", "3KB")
	write("decimal", "signs", "+10", "+20", "+30")
	write("decimal", "padded", "01", "02", "03")
	flush()
	write("split", "separate", "Inf", "Inf", "Inf")
	flush()
	write("split", "other", "50", "100")
	flush()
	check := func(name, q string) {
		t.Run(name, func(t *testing.T) {
			p := probe{endpoint: "query", name: name, query: q}
			if name == "range" {
				p.endpoint = "stats_query_range"
				p.params = options("step", "10s")
			}
			want := p.observe(t, ref)
			if actual := p.observe(t, got); actual != want {
				t.Errorf("%s\nVictoriaLogs: %s\nOpen VLogs: %s", q, want, actual)
			}
		})
	}
	const totals = "sum(x) s, avg(x) a, rate_sum(x) r, stddev(x) d"
	check("streams", "set:=both | stats by (series) "+totals)
	check("range", "set:=both | stats by (series) "+totals)
	check("math", "set:=both | math z/z v | stats by (series) avg(v) a, max(v) hi")
	check("all-nan", "set:=both | math 0/0 v | stats by (series) sum(v) s, avg(v) a")
	check("selector", "series:=vary keep:=true | stats "+totals)
	check("filtered-constant", "series:=constant keep:=true | stats "+totals)
	check("filter", "series:=vary | filter keep:=true | stats "+totals)
	check("condition", "series:=vary | stats sum(x) if (keep:=true) s, avg(x) if (keep:=true) a, sum(fixed) if (keep:=true) f")
	check("prefix", "series:=vary | stats sum(fix*) f, avg(fix*) a")
	check("filtered-prefix", "series:=vary keep:=true | stats sum(x*) s")
	check("filtered-fields", "series:=vary keep:=true | stats sum(x,c) s")
	check("filtered-condition", "series:=vary keep:=true | stats sum(x) if (keep:=true) s")
	check("filtered-median", "series:=vary keep:=true | stats sum(x) s, median(x) med")
	check("mixed-condition", "set:=mixed | stats sum(x) if (keep:=true) s")
	check("mixed", "set:=mixed | stats "+totals)
	check("mixed-row-fallback", "set:=mixed | stats sum(x) if (_msg:=sample) s, count_uniq(series) n")
	check("split", "set:=split | stats "+totals)
	check("row-fields", "series:=first | math sign/0 b | stats by (part) sum(a,b,c) s, rate_sum(a,b,c) r, avg(a,b,c) av")
	check("row-math-fields", "series:=first | math sign/0 b, c+0 d | stats by (part) sum(a,b,d) s, rate_sum(a,b,d) r, avg(a,b,d) av")
	check("row-math-reversed", "series:=first | math c+0 d, sign/0 b | stats by (part) sum(b,d) s, rate_sum(b,d) r, avg(b,d) av")
	check("row-math-reversed-selectors", "series:=first | math c+0 d, sign/0 b | stats by (part) sum(d,b) s, rate_sum(d,b) r, avg(d,b) av")
	check("row-math-other-order", "series:=first | math sign/0 b, c+0 d | stats by (part) sum(d,b) s, rate_sum(d,b) r, avg(d,b) av")
	check("row-math-separate-stages", "series:=first | math c+0 d | math sign/0 b | stats by (part) sum(b,d) s, rate_sum(b,d) r, avg(b,d) av")
	check("wildcard", "series:=first | stats sum(p*) s, rate_sum(p*) r, avg(p*) av")
	check("appended", "series:=first | math p1+0 ma | stats sum(ma,p2,p3) s, rate_sum(ma,p2,p3) r, avg(ma,p2,p3) av")
	check("constant-spellings", "series:=first | stats sum(unit) u, avg(exp) e, sum(plus) p, avg(zero) z")
	check("grouped-spellings", "set:=decimal | stats by (series,part) "+totals)
	check("whole-spellings", "set:=decimal | stats by (series) "+totals)
}
