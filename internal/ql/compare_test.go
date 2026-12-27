package ql

import (
	"cmp"
	"maps"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Freeze the unguarded comparison from e650d69 as a differential test.
// Keep its natural-order implementation independent of the prefix shortcut.
func unguardedCompare(a, b string) int {
	if a == b {
		return 0
	}
	if a == "" || b == "" {
		return cmp.Compare(a, b)
	}
	if aa, err := strconv.ParseInt(a, 10, 64); err == nil {
		if bb, err := strconv.ParseInt(b, 10, 64); err == nil {
			return cmp.Compare(aa, bb)
		}
	}
	if x, err := strconv.ParseUint(a, 10, 64); err == nil {
		if y, err := strconv.ParseUint(b, 10, 64); err == nil {
			return cmp.Compare(x, y)
		}
	}
	if x, ok := Number(a); ok {
		if y, ok := Number(b); ok {
			return cmp.Compare(x, y)
		}
	}
	if len(a) > 10 && a[4] == '-' && len(b) > 10 && b[4] == '-' {
		if x, err := time.Parse(time.RFC3339Nano, a); err == nil {
			if y, err := time.Parse(time.RFC3339Nano, b); err == nil {
				return x.Compare(y)
			}
		}
	}
	if strings.ContainsAny(a, ".:") && strings.ContainsAny(b, ".:") {
		if x, err := netip.ParseAddr(a); err == nil {
			if y, err := netip.ParseAddr(b); err == nil {
				return x.Compare(y)
			}
		}
	}
	return unguardedNatural(a, b)
}

func unguardedNatural(a, b string) int {
	for len(a) > 0 && len(b) > 0 {
		if digit(a[0]) && digit(b[0]) {
			i, j := 0, 0
			for i < len(a) && digit(a[i]) {
				i++
			}
			for j < len(b) && digit(b[j]) {
				j++
			}
			x, y := strings.TrimLeft(a[:i], "0"), strings.TrimLeft(b[:j], "0")
			if len(x) != len(y) {
				return cmp.Compare(len(x), len(y))
			}
			if x != y {
				return strings.Compare(x, y)
			}
			a, b = a[i:], b[j:]
			continue
		}
		if a[0] != b[0] {
			return cmp.Compare(a[0], b[0])
		}
		a, b = a[1:], b[1:]
	}
	return cmp.Compare(len(a), len(b))
}

func comparisonExamples() []string {
	values := []string{
		"", " ", "\x00", "+", "-", ".", ".0", "-.9", "1.", "1.9", "+1.3e-2", "-1.3E+2", "0x01p+4", "-0X1.AFp-33", "0x0.5p9",
		"NaN", "nan", "NaN1", "-NaN", "+NaN", "Inf", "inf", "+Inf", "-Infinity", "+INFINITY", "1e999", "1e-9999",
		"0", "-0", "+0", "00", "01", "2", "10", "+123", "-123", "1_2_3", "1__0", "1_0.0_0", "1_0e+0_2", "0x1_2p+4", "0x1_2p+1_2",
		"  -00123  ", "\u200312.25\u00a0", " 1 ms ", "1us", "-1µs", "+1μs", "1d2h", " 2h30m ", "+2MiB4KiB", "1_000ms10_100us",
		"9007199254740991", "9007199254740992", "9007199254740993", "9223372036854775807", "9223372036854775808",
		"9223372036854775809", "18446744073709551614", "18446744073709551615", "18446744073709551616",
		"+9223372036854775807", "+9223372036854775808", "-9223372036854775808", "-9223372036854775809", "-9223372036854775810",
		"000000000000000000000009223372036854775808", "-000000000000000000000009223372036854775808", "+00000000000000000",
		"2026-01-02", "2026-01-10", "2026-02-30T00:00:00Z", "2026-01-01T00:00:00Z", "2026-01-01T00:00:00.000000001Z",
		"2026-01-01T00:00:00,1Z", "2026-01-01T01:00:00+01:00", "2026-01-01T2:00:00Z", "0000-01-01T00:00:00Z",
		"127.0.0.1", "10.10.8.1", "10.001.1.1", "0.0.0.0", "255.255.255.255", "192.168.0.1:80", "1.2.3",
		"::", "::1", "::ffff:192.0.2.1", "fe80::1%en0", "fe80::1%en1", "2001:0db8::1", "2001:db8::1", "FE80::2", "A::1",
		"abcde::1", "host-01", "host-1", "host-00010", "host10v2", "host01v10", "HOST2", "host0", "host000", "🪵02", "🪵10",
		"https://app.invalid/order/2?item=010", "https://app.invalid/order/10?item=02", "/v1/002/log", "/v1/2/log",
		"abc\x00bar", "abc\xff1", "\xff2", "100msx", "g", "issue:#2", "id/01", "ip.1.example.org",
	}
	for _, units := range []map[string]float64{durations, bytesUnits} {
		for _, unit := range slices.Sorted(maps.Keys(units)) {
			values = append(values, "0.5"+unit, "-12"+unit+"2.5"+unit)
		}
	}
	for _, n := range []int{14, 15, 16, 17, 30, 31, 32, 33, 64} {
		base := strings.Repeat("a", n)
		for _, tail := range []string{"1", "10", "01", "0001", "1a", "01b", "100a", "a2", "a20"} {
			values = append(values, base+tail)
		}
	}
	return values
}

func TestCompareDifferential(t *testing.T) {
	cases := comparisonExamples()
	for _, a := range cases {
		checkComparisonHelpers(t, a)
		for _, b := range cases {
			if got, want := Compare(a, b), unguardedCompare(a, b); got != want {
				t.Fatalf("Compare(%q,%q) = %d, want %d", a, b, got, want)
			}
		}
	}
	t.Logf("compared %d ordered pairs", len(cases)*len(cases))
}

func TestCompareExtrema(t *testing.T) {
	for _, tc := range compareFixtures() {
		t.Run(tc.name, func(t *testing.T) {
			lo, hi := tc.sample(0), tc.sample(0)
			for i := 1; i < 2048; i++ {
				s := tc.sample(i)
				for _, bound := range []string{lo, hi} {
					if got, want := Compare(s, bound), unguardedCompare(s, bound); got != want {
						t.Fatalf("Compare(%q,%q) = %d, want %d", s, bound, got, want)
					}
				}
				if Compare(s, lo) < 0 {
					lo = s
				}
				if Compare(s, hi) > 0 {
					hi = s
				}
			}
		})
	}
}

func TestCompareOrdinaryTextAllocations(t *testing.T) {
	for _, p := range [][2]string{
		{"https://example.invalid/path/10", "https://example.invalid/path/2"},
		{"prod-worker-03", "prod-worker-09"},
		{"050ab98f-1116-4bd0-9f0a-477fa6e09776", "00e54ea0-26f7-4d19-a0d6-cc2b8a4b609b"},
		{"18446744073709551615", "18446744073709551614"},
		{"-9223372036854775808", "+9223372036854775807"},
	} {
		if n := testing.AllocsPerRun(100, func() { _ = Compare(p[0], p[1]) }); n != 0 {
			t.Errorf("%v requires %g allocations", p, n)
		}
	}
}

func FuzzCompareOrder(f *testing.F) {
	cases := comparisonExamples()
	for i, s := range cases {
		f.Add(s, cases[(i+1)%len(cases)])
	}
	f.Fuzz(func(t *testing.T, a, b string) {
		if len(a) > 2048 || len(b) > 2048 {
			return
		}
		if got, want := Compare(a, b), unguardedCompare(a, b); got != want {
			t.Fatalf("Compare(%q,%q) = %d, want %d", a, b, got, want)
		}
		if got, want := natural(a, b), unguardedNatural(a, b); got != want {
			t.Fatalf("natural(%q,%q) = %d, want %d", a, b, got, want)
		}
		checkComparisonHelpers(t, a)
	})
}

// Mirror the previous aggregate dictionary eligibility test.
func unguardedClass(s string) OrderClass {
	if s == "" {
		return 0
	}
	if _, err := strconv.ParseInt(s, 10, 64); err == nil {
		return signedOrder
	}
	if _, err := strconv.ParseUint(s, 10, 64); err == nil {
		return unsignedOrder
	}
	if _, ok := Number(s); ok {
		return numberOrder
	}
	if len(s) > 10 && s[4] == '-' {
		if _, err := time.Parse(time.RFC3339Nano, s); err == nil {
			return timeOrder
		}
	}
	if strings.ContainsAny(s, ".:") {
		if _, err := netip.ParseAddr(s); err == nil {
			return addressOrder
		}
	}
	return naturalOrder
}

func checkComparisonHelpers(t *testing.T, s string) {
	got, ok := comparisonNumber(s)
	want, valid := Number(s)
	if ok != valid || ok && got != want {
		t.Fatalf("number %q got (%g,%v) want (%g,%v)", s, got, ok, want, valid)
	}
	if got, want := ClassifyOrder(s), unguardedClass(s); got != want {
		t.Fatalf("class of %q got %d want %d", s, got, want)
	}
}
