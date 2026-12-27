package ql

import (
	"slices"
	"testing"
	"time"
)

func TestSplitAndUnquote(t *testing.T) {
	q := Clean("  {app=\"web\"} _time:[now-2h, now) | filter x:~\"a|b\" # pipe |\n | stats by (x, y) count() as n;")
	got, err := Split(q, '|')
	if err != nil || !slices.Equal(got, []string{`{app="web"} _time:[now-2h, now)`, `filter x:~"a|b"`, "stats by (x, y) count() as n"}) {
		t.Fatal(got, err)
	}
	args, err := Split("  foo    in  ('a b', 2)  \"x y\" ", ' ')
	if err != nil || len(args) != 4 {
		t.Fatal(args, err)
	}
	for raw, want := range map[string]string{"'a\\'b'": "a'b", "`a\\b`": "a\\b", "\"\\n\"": "\n", "'你好'": "你好", "plain": "plain"} {
		if got, err := Unquote(raw); err != nil || got != want {
			t.Error(raw, got, err)
		}
	}
	for _, bad := range []string{"{app=\"oops\"", "(a,b", "a)", "x:'aaa"} {
		if _, err := Split(bad, '|'); err == nil {
			t.Error(bad)
		}
	}
}

func TestQuantities(t *testing.T) {
	for raw, want := range map[string]float64{"4MiB500KiB": 4*(1<<20) + 500*1024, "-2.5s": -2.5e9, "1d2h": 26 * 3600e9, "12.003e-3": .012003, "1_000": 1000, "1.5GB": 1.5e9} {
		if got, ok := Number(raw); !ok || got != want {
			t.Error(raw, got, ok)
		}
	}
	for _, bad := range []string{"no", "1_", "_1", "3mo", "1.1.1.1", "NaN"} {
		if _, ok := Number(bad); ok {
			t.Error(bad)
		}
	}
	if d, err := Duration("-2w3d4h"); err != nil || d != -(17*24+4)*time.Hour {
		t.Fatal(d, err)
	}
	if Bucket(-9, 10, 2) != -12 || Bucket(16, 10, 3) != 7 {
		t.Fatal("offset bucket math")
	}
	for _, pair := range [][2]string{{"10", "2"}, {"host11", "host2"}, {"5KiB", "3KB"}, {"1766000000000000012", "1766000000000000011"}, {"10.0.0.20", "10.0.0.3"}, {"2026-01-01T00:00:00.3Z", "2026-01-01T00:00:00Z"}} {
		if Compare(pair[0], pair[1]) <= 0 || Compare(pair[1], pair[0]) >= 0 {
			t.Error(pair)
		}
	}
}
