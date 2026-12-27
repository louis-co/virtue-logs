package transform

import (
	"math"
	"math/rand/v2"
	"strconv"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
)

func TestTimeMathPrecision(t *testing.T) {
	timestamps := []int64{
		math.MinInt64, math.MinInt64 + 1, -(1 << 53) - 1, -1 << 53, -2, -1, 0, 1, 2, 1 << 53, 1<<53 + 1,
		math.MaxInt64 - 1, math.MaxInt64,
	}
	for _, day := range []int64{-2208988800, 0, 1709164800, 9000000000} {
		for _, delta := range []int64{-129, -128, -127, -1, 0, 1, 127, 128, 129} {
			timestamps = append(timestamps, day*int64(time.Second)+delta)
		}
	}
	rng := rand.New(rand.NewPCG(242, 29))
	for range 100 {
		timestamps = append(timestamps, int64(rng.Uint64()))
	}
	for _, formula := range []string{
		"_time", "floor(_time/1h)%24", "floor((_time+15m)/1d)",
		"round(_time, 30m)", "ceil(_time / 1s) * 3", "_time*0",
		"1 / _time", "ln(_time) default 5", "(_time - _time)/0",
		"min(_time, 0, abs(_time))", "(_time & 0xFF) xor 13",
		"round((_time%1m)/1s,0.001)", "(-_time)^2", "_time/7 / 11",
	} {
		reader := mathReader{rest: formula}
		reader.advance()
		expr := reader.parse(1, 0)
		if reader.err != nil || !expr.timeOnly() || reader.token != "" {
			t.Fatal(formula, reader.err)
		}
		stage, err := Compile("math "+formula+" as y", ql.Env{})
		if err != nil || stage.TimeValue == nil {
			t.Fatal(formula, err)
		}
		for _, ns := range timestamps {
			rows, err := stage.Apply([]ql.Row{{Time: ns, Fields: fields{"_time": logdata.FormatTime(ns)}}})
			if err != nil {
				t.Fatal(formula, ns, err)
			}
			want := rows[0].Fields["y"]
			got := strconv.FormatFloat(expr.eval(nil, 0, &ns), 'f', -1, 64)
			if got != want {
				t.Fatalf("%s at %d: got %q, expected %q", formula, ns, got, want)
			}
		}
	}
}

func TestTimeMathEligibility(t *testing.T) {
	for _, formula := range []string{
		"_time as _time", "floor(event / 1s) x", "max(_time, event) x",
		"rand() + _time x", "_time default now() y", "_time x, x+1 y",
	} {
		stage, err := Compile("math "+formula, ql.Env{})
		if err != nil {
			t.Fatal(formula, err)
		}
		if stage.TimeValue != nil {
			t.Fatalf("accepted %q", formula)
		}
	}
	for _, env := range []ql.Env{{MaxBytes: 32<<20 - 1}, {Elapsed: new(time.Duration)}} {
		s, err := Compile("eval floor(_time/1m) x", env)
		if err != nil || s.TimeValue != nil {
			t.Fatalf("wrong gate for %+v: %v", env, err)
		}
	}
}
