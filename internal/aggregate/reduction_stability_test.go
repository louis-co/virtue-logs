package aggregate

import (
	"errors"
	"fmt"
	"strconv"
	"testing"

	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

func TestReductionBatchStability(t *testing.T) {
	rows := []ql.Row{
		{Fields: map[string]string{"part": "0", "x": "Inf", "v": "NaN", "u": "10ms", "a": "10", "b": "+Inf", "c": "20"}},
		{Fields: map[string]string{"part": "1", "x": "50", "v": "1", "u": "20ms", "a": "10", "b": "+Inf", "c": "20"}},
		{Fields: map[string]string{"part": "0", "x": "100", "v": "2", "u": "30ms", "a": "10", "b": "-Inf", "c": "20"}},
		{Fields: map[string]string{"part": "1", "x": "20", "v": "NaN", "u": "40ms", "a": "10", "b": "+Inf", "c": "20"}},
	}
	for _, width := range []int{1, 2, 3, 4} {
		t.Run(strconv.Itoa(width), func(t *testing.T) {
			s := stage(t, "stats by (part) sum(x) s, avg(v) av, max(v) hi, sum(u) u, sum(a,b,c) total, rate_sum(a,b,c) rate", ql.Env{FloatColumns: map[string]bool{"v": true, "b": true}})
			for i := 0; i < len(rows); i += width {
				if _, err := s.Apply(rows[i:min(i+width, len(rows))]); err != nil {
					t.Fatal(err)
				}
			}
			out, err := s.Finish()
			if err != nil || len(out) != 2 {
				t.Fatal(out, err)
			}
			checkFields(t, out[0], map[string]string{"part": "0", "s": "100", "av": "2", "hi": "NaN", "u": "NaN", "total": "NaN", "rate": "NaN"})
			checkFields(t, out[1], map[string]string{"part": "1", "s": "70", "av": "1", "hi": "NaN", "u": "NaN", "total": "+Inf", "rate": "+Inf"})
		})
	}
}

func TestReductionStreams(t *testing.T) {
	rows := make([]ql.Row, 0, 384)
	for i := range 384 {
		stream, x := "fixed", "Inf"
		if i%2 == 1 {
			stream, x = "vary", []string{"Inf", "50", "100"}[i%3]
		}
		rows = append(rows, makeRow(testBaseTime.UnixNano()+int64(i), map[string]string{"_stream": fmt.Sprintf(`{key="%s"}`, stream), "key": stream, "x": x}))
	}
	const query = "stats by (key) sum(x) s, avg(x) a"
	for name, db := range map[string]*store.DB{
		"cold": openTestStore(t, rows, nil, nil), "hot": openTestStore(t, nil, rows, nil), "packed": openTestStore(t, nil, nil, buildPackedBatch(rows)),
	} {
		t.Run(name, func(t *testing.T) {
			out, _, _ := runColumnVsRow(t, db, query, ql.Env{}, 0, 0, nil)
			if len(out) != 2 {
				t.Fatal(out)
			}
			for _, row := range out {
				key := row.Fields["key"]
				v := map[string]string{"fixed": "NaN", "vary": "+Inf"}[key]
				checkFields(t, row, map[string]string{"key": key, "s": v, "a": v})
			}
		})
	}
}

func TestReductionAcrossVectors(t *testing.T) {
	db := openTestStore(t, nil, nil, nil)
	var rows []ql.Row
	const query = "stats sum(x) s, avg(x) a"
	for i, values := range [][]string{{"Inf"}, {"50", "100"}, nil, {"bad1", "bad2"}, {"-Inf", "10"}} {
		var batch []ql.Row
		for j := range 320 {
			x := strconv.Itoa(j + 1)
			if values != nil {
				x = values[j%len(values)]
			}
			batch = append(batch, makeRow(testBaseTime.UnixNano()+int64(len(rows)+j), map[string]string{"_stream": fmt.Sprintf(`{source="%d"}`, i), "x": x}))
		}
		rows = append(rows, batch...)
		if err := db.Write(t.Context(), testTenant, batch); err != nil {
			t.Fatal(err)
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			want := map[string]string{"s": []string{"NaN", "24000", "75360", "75360", "-Inf"}[i], "a": []string{"NaN", "75", "117.75", "117.75", "-Inf"}[i]}
			out := execute(t, stage(t, query, ql.Env{}), rows)
			checkFields(t, out[0], want)
			out, _, _ = runColumnVsRow(t, db, query, ql.Env{}, 0, 0, nil)
			checkFields(t, out[0], want)
		})
	}
}

func TestReductionLateVariation(t *testing.T) {
	// The first vector alone looks constant. Seeing an ordinary integer
	// in the same stream promotes every earlier sample, including repeats.
	var fixed, ordinary []ql.Row
	for i := range 320 {
		fixed = append(fixed, makeRow(testBaseTime.UnixNano()+int64(i), map[string]string{"x": "+10"}))
		ordinary = append(ordinary, makeRow(testBaseTime.UnixNano()+int64(i+320), map[string]string{"x": strconv.Itoa(i + 1)}))
	}
	const q = "stats sum(x) s,avg(x) a"
	for _, reverse := range []bool{false, true} {
		first, last := fixed, ordinary
		if reverse {
			first, last = last, first
		}
		db := openTestStore(t, first, last, nil)
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
		out, _, _ := runColumnVsRow(t, db, q, ql.Env{}, 0, 0, nil)
		checkFields(t, out[0], map[string]string{"s": "54560", "a": "85.25"})
	}
}

func TestReductionBudget(t *testing.T) {
	fields := map[string]string{}
	for i := range 256 {
		fields[fmt.Sprintf("x%d", i)] = "Inf"
	}
	s := stage(t, "stats sum(x*) s", ql.Env{MaxBytes: 4096})
	if _, err := s.Apply([]ql.Row{{Fields: fields}}); !errors.Is(err, ql.ErrMemory) {
		t.Fatalf("wildcard budget: %v", err)
	}
}

func TestReductionMathOrder(t *testing.T) {
	rows := []ql.Row{
		{Fields: map[string]string{"part": "a", "b": "+Inf", "d": "20"}},
		{Fields: map[string]string{"part": "a", "b": "-Inf", "d": "20"}},
		{Fields: map[string]string{"part": "b", "b": "+Inf", "d": "20"}},
	}
	for _, tc := range []struct {
		columns []string
		want    string
	}{
		{[]string{"b", "d"}, "20"},
		{[]string{"d", "b"}, "NaN"},
	} {
		env := ql.Env{FloatColumns: map[string]bool{"b": true, "d": true}, Columns: tc.columns}
		out := execute(t, stage(t, "stats by (part) sum(d,b) s, sum(b,d) t", env), rows)
		checkFields(t, out[0], map[string]string{"part": "a", "s": tc.want, "t": tc.want})
	}
}
