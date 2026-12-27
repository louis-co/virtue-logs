package transform

import (
	"math"
	"strconv"
	"strings"
	"testing"
)

func TestMath(t *testing.T) {
	f := fields{"a": "3", "b": "4", "n": "1.25", "f": "abc", "d": "1h30m", "ip": "192.0.2.4", "ts": "2026-07-14T10:02:00.123456789Z", "data.size": "2.5MiB", "odd field": "7", "num": "1_000", "3": "42", "round": "18"}
	for query, want := range map[string]string{
		"1+2*3": "7", "2^3^2": "64", "-2^2": "4", "-(2^2)": "-4", "2^-2": "0.25", "1+-2": "-1",
		"a*b+a": "15", "10-3-1": "6", "5/2%2": "0.5", "5%2*3": "3", "1+2&2": "2", "1&3+4": "1",
		"7 or 0 & 1": "7", "7 or 0 xor 1": "7", "1 xor 0 or 1": "1", "1 or 1 + 1": "3", "1 xor 2 & 4": "1",
		"a default b + 1": "3", "missing default b + 1": "5", "a + missing default 7*3": "21", "1 default 2 or 4": "1",
		"0 default 2": "0", "0/0 default 4": "4", "1/0 default 4": "+Inf", "abs(-a)": "3", "1/0": "+Inf", "-1/0": "-Inf", "0/0": "NaN",
		"ceil(-0.125)": "-0", "floor(-1.25)": "-2", "ln(0)": "-Inf", "exp(0)": "1", "ln(exp(1))": "1",
		"max(a,b,1,2)": "4", "min(a,b,10,5)": "3", "min(f,a,b)": "3", "max(f,missing)": "NaN",
		"5.7 & 3.1": "1", "-1 & 7": "0", "-1 or 1": "1", "(0/0) & 7": "NaN",
		"round(-2.5)": "-3", "round(2.5)": "3", "round(1.25,0.1)": "1.2", "round(1.35,0.1)": "1.4", "round(2.3,0.1)": "2.3",
		"round(1.75,0.5)": "2", "round(5,0)": "NaN", "round(5,-2)": "6", "round(1001,1000)": "1000", "round(-0.1)": "-0",
		"round(2.675,0.01)": "2.67", "round(1.005,0.01)": "1", "round(3.95,0.1)": "3.9",
		"0xFF": "255", "0b101": "5", "0o10": "8", "1_000": "1000", "1MiB+2KB": "1050576", "1h30m / 1s": "5400", "1e9": "1000000000",
		"'a'": "3", "'3'": "3", "'1.25'": "1.25", "'1e-2'": "0.01", "'odd field'": "7", "'round'": "18", "data.size": "2621440",
		"'12.34.56.78'": "203569230", "ip": "3221225988", "d": "5400000000000", "ts": "1784023320123456800",
		"'2024-05-15T10:20:30.934324Z'": "1715768430934324000", "num": "1000",
	} {
		if got := transformOne(t, "math "+query+" as result", f)["result"]; got != want {
			t.Errorf("%s = %s want %s", query, got, want)
		}
	}
	got := transformOne(t, "eval (d / 1s) as total, round(total / 60) as minutes, minutes / 60 hours", f)
	if got["total"] != "5400" || got["minutes"] != "90" || got["hours"] != "1.5" {
		t.Fatal(got)
	}
	got = transformOne(t, "math a as 'first output', 'first output'+b as 'new-value'", f)
	if got["first output"] != "3" || got["new-value"] != "7" {
		t.Fatal(got)
	}
	got = transformOne(t, "math a+b*2, (a+b)*2, round(n,0.1), max(a,b)/min(a,b),a-(b-a),data.size+1", f)
	for key, want := range (fields{"a + b * 2": "11", "(a + b) * 2": "14", "round(n, 0.1)": "1.2", "max(a, b) / min(a, b)": "1.3333333333333333", "a - (b - a)": "2", "\"data.size\" + 1": "2621441"}) {
		if got[key] != want {
			t.Errorf("%s = %s want %s", key, got[key], want)
		}
	}
}

func TestMathClock(t *testing.T) {
	got := apply(t, "math now() as current, rand() as sample", fields{}, fields{})
	for _, row := range got {
		now, err := strconv.ParseFloat(row.Fields["current"], 64)
		if err != nil || now != float64(testEnv().Now.UnixNano()) {
			t.Fatal(row)
		}
		n, err := strconv.ParseFloat(row.Fields["sample"], 64)
		if err != nil || n < 0 || n >= 1 || math.IsNaN(n) {
			t.Fatal(row)
		}
	}
}
func TestMathInvalid(t *testing.T) {
	for _, query := range []string{"", "1+", "a=b+1", "a == b", "1 2 3", "x as", "a,", "round()", "round(a,2,3)", "min(3)", "max()", "rand(2)", "now(2)", "abs", "abs(1,2)", "abs(1,)", "foo(1)", "(1+2", "2%*3", "a + (b, c)", "1x", "'2025-01-02'", strings.Repeat("1+", 140) + "1", strings.Repeat("-", 140) + "1"} {
		if _, err := Compile("math "+query, testEnv()); err == nil {
			t.Errorf("accepted %q", query)
		}
	}
}
