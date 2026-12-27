package ql

import (
	"cmp"
	"math"
	"net/netip"
	"strconv"
	"strings"
	"time"
)

// CompareRank orders aggregate samples. Sorts, bounded heaps and dictionary
// reductions need a single order even when a field mixes numbers and text.
// Choose a key for each operand independently. Switching between numeric
// and natural comparison based on the pair can create cycles.
func CompareRank(a, b string) int {
	if a == b || a == "" || b == "" {
		return cmp.Compare(a, b)
	}
	x, y := rankingKey(a), rankingKey(b)
	if c := cmp.Compare(x.value, y.value); c != 0 {
		return c
	}
	if c := cmp.Compare(x.offset, y.offset); c != 0 {
		return c
	}
	if c := cmp.Compare(x.decimal, y.decimal); c != 0 {
		return c
	}
	if c := cmp.Compare(x.kind, y.kind); c != 0 {
		return c
	}
	switch x.kind {
	case rankNumber:
		return 0
	case rankIPv6:
		return Compare(a, b)
	default:
		return naturalDigits(x.text, y.text, true)
	}
}

type rankKey struct {
	value   float64
	offset  int64
	decimal float64
	text    string
	kind    uint8
}

const (
	rankNumber uint8 = iota
	rankPrefix
	rankIPv6
	rankText
)

func rankingKey(s string) rankKey {
	if n, ok := decimalMagnitude(s); ok {
		return integerRank(n, s[0] == '-')
	}
	// A padded Inf and the long Infinity spelling are ordinary text.
	if strings.TrimSpace(s) == s {
		if n, ok := comparisonNumber(s); ok {
			// All positive infinities tie, including +Inf and inf. Give
			// them one natural position among signs and other text.
			if math.IsInf(n, 1) {
				return rankKey{value: n, kind: rankText, text: "Inf"}
			}
			if n > 0 && n != math.Trunc(n) {
				// Keep the full value, not a rounded fractional remainder.
				return rankKey{value: math.Trunc(n), decimal: n}
			}
			return rankKey{value: n}
		}
	}
	// Interleave dates and instants under their UTC year. Fixed precision
	// makes natural digit runs compare in chronological order, including
	// .09 vs .1, and keeps equivalent zones tied against every third key.
	if timeCandidate(s) {
		if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
			t = t.UTC()
			return rankKey{value: float64(t.Year()), kind: rankPrefix, text: t.Format("2006-01-02T15:04:05.000000000Z")}
		}
	}
	// Natural digit runs already give IPv4 octet order and position
	// host:port immediately after its host. IPv6 needs address comparison
	// for compressed and hex spellings. Keep it after IPv4, before Inf.
	if addressCandidate(s) && strings.Contains(s[:min(len(s), 5)], ":") {
		if addr, err := netip.ParseAddr(s); err == nil && addr.Is6() {
			return rankKey{value: math.Inf(1), kind: rankIPv6}
		}
	}
	if !digit(s[0]) {
		return rankKey{value: math.Inf(1), kind: rankText, text: s}
	}
	i := 1
	for i < len(s) && digit(s[i]) {
		i++
	}
	var k rankKey
	if n, ok := decimalMagnitude(s[:i]); ok {
		k = integerRank(n, false)
	} else {
		// Natural comparison still distinguishes overflowing digit runs.
		k.value, _ = strconv.ParseFloat(s[:i], 64)
	}
	k.kind, k.text = rankPrefix, s
	// Preserve natural order for all dotted text, including IP addresses
	// and versions. Digit runs 0..9 after the dot align with tenths, e.g.
	// 1.5 < 1.5abc < 1.6. Longer runs such as 1.10abc must follow 1.9abc,
	// even though the *number* 1.10 precedes 1.9.
	if i < len(s) && s[i] >= '.' {
		k.decimal = dottedRank(k.value, s[i:])
	}
	return k
}

func dottedRank(whole float64, suffix string) float64 {
	if suffix[0] == '.' && len(suffix) > 1 && digit(suffix[1]) {
		run := strings.TrimLeft(suffix[1:], "0")
		if len(run) == 0 || !digit(run[0]) {
			return whole
		}
		if len(run) == 1 || !digit(run[1]) {
			return whole + float64(run[0]-'0')/10
		}
	}
	// Larger components and suffixes after '.' (e.g. :80, abc)
	// follow every decimal in this integer interval.
	return math.Inf(1)
}

// Preserve integer precision when a mixed column also contains floats.
// An integer's exact distance from its rounded value is at most half an
// ulp. Unlike a pairwise int-to-float conversion this keeps ties transitive.
func integerRank(n uint64, negative bool) rankKey {
	f := float64(n)
	var offset int64
	if n > 1<<53 {
		if f == 1<<64 {
			offset = -int64(^n) - 1
		} else {
			offset = int64(n - uint64(f))
		}
	}
	if negative {
		f, offset = -f, -offset
	}
	return rankKey{value: f, offset: offset}
}
