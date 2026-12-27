package transform

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"strconv"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
)

func parseTimeArithmetic(t testing.TB, s string) *expression {
	t.Helper()
	r := mathReader{rest: s}
	r.advance()
	expr := r.parse(1, 0)
	if r.err != nil || r.token != "" {
		t.Fatalf("parse %s: %v (%q)", s, r.err, r.token)
	}
	return expr
}

func TestTimeArithmeticMatchesOrdinaryEval(t *testing.T) {
	inputs := []int64{math.MinInt64, math.MinInt64 + 1, -1<<53 - 1, -1 << 53, -1, 0, 1, 1 << 53, 1<<53 + 1, math.MaxInt64 - 1, math.MaxInt64}
	for _, base := range []int64{-int64(24 * time.Hour), 0, int64(24 * time.Hour), 1_800_000_000_000_000_000} {
		for _, delta := range []int64{-500001, -500000, -499999, -129, -128, -1, 0, 1, 127, 128, 129, 499999, 500000, 500001} {
			inputs = append(inputs, base+delta)
		}
	}
	rng := rand.New(rand.NewPCG(131, 596))
	for range 256 {
		inputs = append(inputs, int64(rng.Uint64()))
	}
	for _, formula := range []string{
		"floor(_time/1h)%24", "floor((_time+15m)/1d)%7", "ceil(_time/1s)%60", "-_time%9",
		"round(_time/0.5)%17", "_time%1m", "(_time*0)%86400", "(_time/0)%10", "_time/7/11",
		"round((last-first)/1e6)", "floor((first-last)/1us)%60", "ceil((first-last)/1d)*2",
		"round((first-first)/0)", "(last-first)/0", "(last-first)%1", "(last-first)%9007199254740992",
	} {
		expr := parseTimeArithmetic(t, formula)
		names := []string{"first", "last"}
		if expr.timeOnly() {
			names = []string{"_time"}
		}
		fast := compileTimeArithmetic(expr, names)
		if fast == nil {
			t.Fatal("not bound", formula)
		}
		for i, ns := range inputs {
			other := inputs[(i+1)%len(inputs)]
			f := fields{"_time": logdata.FormatTime(ns), "first": logdata.FormatTime(ns), "last": logdata.FormatTime(other)}
			want, got := expr.eval(f, 0, nil), fast(ns, other)
			if math.Float64bits(want) != math.Float64bits(got) && !(math.IsNaN(want) && math.IsNaN(got)) {
				t.Fatalf("%s(%d,%d) got %v want %v", formula, ns, other, got, want)
			}
		}
	}
	for _, formula := range []string{"now()", "rand()", "_time%0", "_time%0.5", "_time%9007199254740994", "_time%nan", "_time%inf", "_time/other", "_time default 1", "round(_time, 0.1)", "_time^2"} {
		if compileTimeArithmetic(parseTimeArithmetic(t, formula), []string{"_time"}) != nil {
			t.Errorf("expected fallback for %s", formula)
		}
	}
}

func TestTimeGroupBindingAndBudgets(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stage, err := Compile("math round((last-first)/1e6) span", ql.Env{Context: ctx, MaxBytes: 200})
	if err != nil || stage.TimeMath == nil {
		t.Fatal(err)
	}
	eval := stage.TimeMath([]string{"first", "last"})
	if eval == nil || stage.TimeMath([]string{"first", "other"}) != nil {
		t.Fatal("incorrect field binding")
	}
	row := ql.TimeGroup{Size: 91, Times: [2]int64{0, 1e6}}
	rows := []ql.TimeGroup{row, row}
	if err := eval(rows); err != nil || rows[0].Value != "1" {
		t.Fatal(rows, err)
	}
	rows[0].Size++
	if !errors.Is(eval(rows), errBudget) {
		t.Fatal("batch byte limit ignored")
	}
	cancel()
	if !errors.Is(eval(rows), context.Canceled) {
		t.Fatal("ignored cancellation")
	}
	stage, err = Compile("math first span", ql.Env{MaxBytes: 1 << 30})
	if err != nil || !errors.Is(stage.TimeMath([]string{"first"})([]ql.TimeGroup{{Size: maxExpansion}}), errBudget) {
		t.Fatal("row expansion limit", err)
	}
	for _, s := range []string{"math now() a", "math rand() a", "math (first-last) _time", "math first a, last b", "math other value"} {
		stage, err := Compile(s, ql.Env{})
		if err != nil || stage.TimeMath != nil && stage.TimeMath([]string{"first", "last"}) != nil {
			t.Fatal(s, err)
		}
	}
	stage, err = Compile("math first span", ql.Env{Elapsed: new(time.Duration)})
	if err != nil || stage.TimeMath != nil {
		t.Fatal("live stage must stay row-local", err)
	}
}

func FuzzTimeArithmetic(f *testing.F) {
	for _, ns := range []int64{math.MinInt64, -1 << 53, -86400000000000, -1, 0, 1, 1 << 53, math.MaxInt64} {
		f.Add(ns, ns+500000, int64(24))
	}
	f.Fuzz(func(t *testing.T, first, last, period int64) {
		expr := &expression{op: "%", args: []*expression{
			{op: "-", args: []*expression{{op: "column", text: "a"}, {op: "column", text: "b"}}},
			{op: "number", value: float64(period % ((1 << 53) + 1))},
		}}
		fn := compileTimeArithmetic(expr, []string{"a", "b"})
		if fn == nil {
			return
		}
		got := fn(first, last)
		want := math.Mod(float64(first)-float64(last), expr.args[1].value)
		if math.Float64bits(got) != math.Float64bits(want) {
			t.Fatalf("%d,%d mod %s got %v want %v", first, last, strconv.FormatFloat(expr.args[1].value, 'g', -1, 64), got, want)
		}
	})
}
