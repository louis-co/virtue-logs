package aggregate

import (
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

func TestNonfiniteText(t *testing.T) {
	const bins = `[{"vmrange":"4.642e+01...5.275e+01","hits":1},{"vmrange":"8.799e+01...1.000e+02","hits":1}]`
	overflow := `[{"vmrange":"1.000e+18...+Inf","hits":1},` + bins[1:]
	for _, tc := range []struct{ input, sum, rate, mean, hist string }{
		{"Infinity", "150", "3.75", "75", bins}, {"-Infinity", "150", "3.75", "75", bins},
		{"+INFINITY", "150", "3.75", "75", bins}, {" Inf", "150", "3.75", "75", bins},
		{"NaN", "150", "3.75", "75", bins}, {"1e999", "150", "3.75", "75", bins},
		{"Inf", "+Inf", "+Inf", "+Inf", overflow}, {"+inf", "+Inf", "+Inf", "+Inf", overflow},
		{"-iNF", "-Inf", "-Inf", "-Inf", bins},
	} {
		t.Run(tc.input, func(t *testing.T) {
			rows := []ql.Row{{Fields: map[string]string{"x": tc.input}}, {Fields: map[string]string{"x": "50"}}, {Fields: map[string]string{"x": "100"}}}
			env := ql.Env{Start: 1, End: 1 + int64(40*time.Second)}
			out := execute(t, stage(t, "stats sum(x) s, rate_sum(x) r, avg(x) a, stddev(x) d, histogram(x) h", env), rows)
			checkFields(t, out[0], map[string]string{"s": tc.sum, "r": tc.rate, "a": tc.mean, "d": "25", "h": tc.hist})
		})
	}
}

func TestNonfiniteFields(t *testing.T) {
	rows := []ql.Row{
		{Fields: map[string]string{"x": "Inf", "y": "-Inf", "z": "10", "fixed": "Inf"}},
		{Fields: map[string]string{"x": "50", "y": "30", "z": "10", "fixed": "Inf"}},
		{Fields: map[string]string{"x": "100", "y": "30", "z": "10", "fixed": "Inf"}},
	}
	env := ql.Env{Start: 1, End: 1 + int64(40*time.Second)}
	out := execute(t, stage(t, `stats sum(x,y,z) s, rate_sum(x,y,z) r, sum(z,x,y) reverse, avg(x,y,z) a,
		sum(fixed) c, sum(fixed,z) cz, stddev(x) d, stddev(fixed) cd`, env), rows)
	checkFields(t, out[0], map[string]string{"s": "30", "r": "0.75", "reverse": "30", "a": "NaN", "c": "NaN", "cz": "30", "d": "25", "cd": "NaN"})
	env.FloatColumns = map[string]bool{"x": true, "fixed": true}
	out = execute(t, stage(t, "stats sum(fixed) s, stddev(x) d, stddev(y) text", env), rows)
	checkFields(t, out[0], map[string]string{"s": "+Inf", "d": "NaN", "text": "0"})
}

func TestNonfiniteVectors(t *testing.T) {
	rows := make([]logdata.Row, 512)
	for i := range rows {
		raw := strconv.Itoa(i)
		if i == 0 {
			raw = "Infinity"
		}
		rows[i] = makeRow(testBaseTime.UnixNano()+int64(i), map[string]string{
			"fixed": "-Inf", "short": []string{"Inf", "50", "100", "NaN"}[i%4],
			"long": []string{"Infinity", "50", "100", "-Infinity"}[i%4],
			"raw":  raw, "small": strconv.Itoa(i % 320), "wide": strconv.Itoa(100000 + i),
		})
	}
	for _, kind := range []string{"stored", "pending", "packed"} {
		t.Run(kind, func(t *testing.T) {
			var db *store.DB
			switch kind {
			case "stored":
				db = openTestStore(t, rows, nil, nil)
			case "pending":
				db = openTestStore(t, nil, rows, nil)
			case "packed":
				db = openTestStore(t, nil, nil, buildPackedBatch(rows))
			}
			if kind == "stored" {
				err := db.ScanBlocks(t.Context(), testTenant, store.ScanOptions{}, func(b *store.ColumnBlock) error {
					for _, field := range []string{"fixed", "short", "long", "small", "wide", "raw"} {
						v, err := b.Column(field)
						if err != nil {
							return err
						}
						_, constant := v.Constant()
						wide, _, _ := v.Unsigned64()
						if field == "fixed" && !constant || (field == "short" || field == "long") && v.Codes() == nil ||
							field == "small" && v.Unsigned16() == nil || field == "wide" && wide == nil ||
							field == "raw" && (v.Codes() != nil || constant || wide != nil || v.Unsigned16() != nil) {
							return fmt.Errorf("unexpected representation of %s", field)
						}
					}
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
			}
			const q = "stats sum(short) s, avg(short) a, stddev(short) d, sum(long) l, avg(long) m, sum(fixed) f, sum(raw) r, sum(small) u, sum(wide) w"
			out, _, _ := runColumnVsRow(t, db, q, ql.Env{}, 0, 0, nil)
			checkFields(t, out[0], map[string]string{"s": "+Inf", "a": "+Inf", "d": "25", "l": "19200", "m": "75", "f": "NaN", "r": "130816", "u": "69376", "w": "51330816"})
		})
	}
}
