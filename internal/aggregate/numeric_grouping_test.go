package aggregate

import (
	"testing"

	"github.com/louis-co/open-vlogs/internal/ql"
)

func TestNumericGroupingExtrema(t *testing.T) {
	var rows []ql.Row
	for i, part := range []string{"0", "0", "1", "2"} {
		rows = append(rows, makeRow(testBaseTime.UnixNano()+int64(i), map[string]string{
			"_stream": []string{`{series="s1"}`, `{series="s2"}`}[i/2], "part": part, "v": []string{"NaN", "1"}[i%2],
		}))
	}
	db := openTestStore(t, rows, nil, nil)
	env := ql.Env{FloatColumns: map[string]bool{"v": true}}
	out, _, _ := runColumnVsRow(t, db, "stats by (part) min(v) lo, max(v) hi", env, 0, 0, nil)
	if len(out) != 3 {
		t.Fatal(out)
	}
	checkFields(t, out[0], map[string]string{"part": "0", "lo": "1", "hi": "1"})
}

func TestNumericGroupingMixedTotals(t *testing.T) {
	row := func(series, part, b string) ql.Row {
		return ql.Row{Fields: map[string]string{"_stream": series, "part": part, "a": "10", "b": b, "c": "20"}}
	}
	// Only the second stream changes group. Its row-level NaN reset
	// must not apply to the first stream, even across Apply calls.
	one, two := row("single", "0", "+Inf"), row("single", "0", "-Inf")
	three, four := row("multiple", "0", "+Inf"), row("multiple", "1", "+Inf")
	for _, rows := range [][]ql.Row{{one, two, three, four}, {three, four, one, two}, {one, three, two, four}} {
		env := ql.Env{FloatColumns: map[string]bool{"b": true}}
		out := execute(t, stage(t, "stats by (part) sum(a,b,c) s, rate_sum(a,b,c) r, avg(a,b,c) av", env), rows)
		if len(out) != 2 {
			t.Fatal(out)
		}
		checkFields(t, out[0], map[string]string{"part": "0", "s": "NaN", "r": "NaN", "av": "NaN"})
		checkFields(t, out[1], map[string]string{"part": "1", "s": "+Inf", "r": "+Inf", "av": "+Inf"})
	}
}
