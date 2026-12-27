package ql

import (
	"cmp"
	"slices"
	"strings"
	"testing"
)

func TestRankingOrder(t *testing.T) {
	// Adjacent classes must remain distinct against every third value,
	// even when numeric spellings or natural digit runs tie.
	groups := [][]string{
		{""}, {"-Inf", "-iNF"}, {"-5"}, {"0", "-0", "+0"}, {"1e999"},
		{"10", "1e1", "10.0"}, {"50"}, {"50abc", "050abc"}, {"100"}, {"2ms", "2000000"},
		{"9007199254740992", "9007199254740992.0"}, {"9007199254740993"},
		{"18446744073709551614"}, {"18446744073709551615"}, {"18446744073709551616"},
		{" Inf"}, {"+"}, {"+Infinity"}, {"-"}, {"-Inf "}, {"-Infinity"}, {"-bar"},
		{"Inf", "+Inf", "inf"}, {"NaN"}, {"host2", "host002"}, {"host10"},
	}
	checkRankGroups(t, groups)
}

func TestRankingMixedTypes(t *testing.T) {
	t.Run("addresses", func(t *testing.T) {
		checkRankGroups(t, [][]string{
			{"10"}, {"10.0.0.1"}, {"10.0.0.1:80"}, {"10.0.0.1:443"}, {"10.0.0.2"},
			{"10.1"}, {"10.1.0.1"}, {"10.2.0.1"}, {"10.10.0.1"}, {"10:80"},
			{"100"}, {"255.255.255.255"}, {"::1", "0:0:0:0:0:0:0:1"},
			{"2001:db8::ff", "2001:0DB8::00ff"}, {"2001:db8::100"}, {"Inf"}, {"host:80"}, {"host:443"},
		})
	})
	t.Run("instants", func(t *testing.T) {
		checkRankGroups(t, [][]string{
			{"2025-12-31"}, {"2025-12-31T23:59:59Z", "2026-01-01T00:59:59+01:00"},
			{"2026"}, {"2026-01-01"}, {"2026-01-01T00:00:00Z", "2025-12-31T16:00:00-08:00"},
			{"2026-01-01T00:00:00.000000001Z"}, {"2026-01-01T00:00:00.09Z"},
			{"2026-01-01T00:00:00.1Z", "2026-01-01T00:00:00.100Z"},
			{"2026-01-02"}, {"2026-02-30T00:00:00Z"}, {"2027"}, {"Inf"},
		})
	})
	t.Run("decimals", func(t *testing.T) {
		checkRankGroups(t, [][]string{
			{"-Inf"}, {"-1.5"}, {"-1"}, {"0", "-0"}, {"1"}, {"1-abc"},
			{"1.1", "1.10"}, {"1.2.3"}, {"1.25"}, {"1.5", "+1.5", "15e-1"},
			{"1.5abc", "1.05abc"}, {"1.6"}, {"1.9abc"}, {"1.10abc"}, {"1:80"},
			{"1abc"}, {"2"}, {"+"}, {"-"}, {"Inf", "+Inf"}, {"a2"}, {"a+"}, {"a-"},
		})
	})
}

func checkRankGroups(t *testing.T, groups [][]string) {
	t.Helper()
	for i, left := range groups {
		for j, right := range groups {
			for _, a := range left {
				for _, b := range right {
					if got, want := CompareRank(a, b), cmp.Compare(i, j); got != want {
						t.Fatalf("CompareRank(%q,%q) = %d, want %d", a, b, got, want)
					}
				}
			}
		}
	}
}

func TestRankingTransitive(t *testing.T) {
	values := append(comparisonExamples(), "50abc", "-bar", "-Inf ", "+Infinity", "10.0", "1e1", "1e999", "1a", "-5", "50", "100", "00x", "-Inf",
		"-1", "+1", "+Inf", "A", "1.10", "1.5abc", "1.05abc", "1.10abc", "1.6", "1.9abc", "1:80",
		"10.0.0.1", "10.0.0.1:80", "10.0.0.2", "10.1", "10.2.0.1", "10.10.0.1", "[::1]:80",
		"2025-12-31T16:00:00-08:00", "2026", "2026-01-01", "2026-01-01T00:00:00.10Z",
		"0000-01-01T00:00:00+01:00", "9999-12-31T23:59:59-02:00",
		"9007199254740993.1x", "18446744073709551615x", strings.Repeat("9", 400)+"x")
	slices.SortFunc(values, CompareRank)
	// A sorted sequence must have no inversions, including non-adjacent
	// pairs. Tied values must compare equally against every other sample.
	for i, a := range values {
		tied := i > 0 && CompareRank(values[i-1], a) == 0
		for j, b := range values {
			c := CompareRank(a, b)
			if c != -CompareRank(b, a) || i < j && c > 0 {
				t.Fatalf("inconsistent ordering at %d %q and %d %q", i, a, j, b)
			}
			if tied && CompareRank(values[i-1], b) != c || !tied && j < i && c == 0 {
				t.Fatalf("tie %q and %q differs against %q", values[i-1], a, b)
			}
		}
	}
	t.Logf("checked %d ordered pairs", len(values)*len(values))
}

func FuzzRankingTransitive(f *testing.F) {
	f.Add("-", "-1", "0")
	f.Add("1.10", "1.5", "1.6abc")
	f.Add("10.0.0.1", "10.0.0.1:80", "10.0.0.2")
	f.Add("2026-01-01T00:00:00Z", "2025-12-31T16:00:00-08:00", "2026")
	f.Add("Inf", "+Inf", "-Infinity")
	f.Fuzz(func(t *testing.T, a, b, c string) {
		if len(a)+len(b)+len(c) > 8192 {
			return
		}
		ab, bc, ac := CompareRank(a, b), CompareRank(b, c), CompareRank(a, c)
		if ab != -CompareRank(b, a) || ab == 0 && ac != bc || ab < 0 && bc < 0 && ac >= 0 {
			t.Fatalf("inconsistent ranks for %q, %q, %q: ab=%d bc=%d ac=%d", a, b, c, ab, bc, ac)
		}
	})
}
