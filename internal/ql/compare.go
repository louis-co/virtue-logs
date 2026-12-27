package ql

import (
	"math"
	"net/netip"
	"strings"
	"time"
)

// decimalMagnitude recognizes plain base-10 integer spellings without
// constructing strconv errors (and copies of the input) for ordinary text.
func decimalMagnitude(s string) (uint64, bool) {
	if s[0] == '-' || s[0] == '+' {
		s = s[1:]
	}
	if len(s) == 0 {
		return 0, false
	}
	var n uint64
	for i := range len(s) {
		d := uint64(s[i] - '0')
		if d > 9 || n > math.MaxUint64/10 || n == math.MaxUint64/10 && d > math.MaxUint64%10 {
			return 0, false
		}
		n = n*10 + d
	}
	return n, true
}

func signedMagnitude(first byte, n uint64) (int64, bool) {
	if first == '-' {
		return -int64(n), n <= 1<<63
	}
	return int64(n), n <= math.MaxInt64
}

// comparisonNumber rules out impossible Number spellings before invoking
// general parsers that allocate an error and copy the input on failure.
func comparisonNumber(raw string) (float64, bool) {
	raw = strings.TrimSpace(raw)
	s := raw
	if s == "" {
		return 0, false
	}
	if s[0] == '-' || s[0] == '+' {
		s = s[1:]
	}
	if s == "" {
		return 0, false
	}
	if (s[0] == 'i' || s[0] == 'I') && (len(s) == 3 || len(s) == 8) {
		return Number(raw) // Inf or Infinity
	}
	if !digit(s[0]) && s[0] != '.' {
		return 0, false
	}
	dot := false
	for i := range len(s) {
		c := s[i]
		if digit(c) || c == '_' {
			continue
		}
		if c == '.' {
			if dot {
				return 0, false
			}
			dot = true
			continue
		}
		if c == 'e' || c == 'E' {
			tail := s[i+1:]
			if len(tail) > 0 && (tail[0] == '-' || tail[0] == '+') {
				tail = tail[1:]
			}
			for j := range len(tail) {
				if !digit(tail[j]) && tail[j] != '_' {
					return 0, false
				}
			}
			return Number(raw)
		}
		if (c == 'x' || c == 'X') && i == 1 && s[0] == '0' {
			return Number(raw)
		}
		// A composite spelling ends with a unit. Verify the first unit
		// against the same lookup tables as Number, then reuse the same
		// parser. Keep separator validation in Number.
		if digit(s[len(s)-1]) {
			return 0, false
		}
		j := i + 1
		for j < len(s) && !digit(s[j]) && s[j] != '.' {
			j++
		}
		unit := s[i:j]
		units := bytesUnits
		if _, ok := units[unit]; !ok {
			units = durations
			if _, ok := units[unit]; !ok {
				return 0, false
			}
		}
		if strings.IndexByte(raw, '_') >= 0 {
			return Number(raw)
		}
		return composite(raw, units)
	}
	return Number(raw)
}

func timeCandidate(s string) bool {
	return len(s) > 10 && s[4] == '-' && s[7] == '-' && s[10] == 'T' && digit(s[0])
}

// A valid netip address starts with a decimal IPv4 octet followed by '.',
// or at most four hexadecimal digits followed by ':' (including '::').
func addressCandidate(s string) bool {
	decimal := true
	for i := 0; i < len(s) && i <= 4; i++ {
		c := s[i]
		if digit(c) {
			continue
		}
		if c == ':' {
			return true
		}
		if c == '.' {
			return decimal && i > 0 && i <= 3
		}
		if c|0x20 < 'a' || c|0x20 > 'f' {
			return false
		}
		decimal = false
	}
	return false
}

// OrderClass groups non-empty values that use one ordering rule in Compare.
// The zero value denotes an empty field, which sorts before every class.
// Classes are opaque and cannot be used to rank values from different groups.
type OrderClass uint8

const (
	signedOrder OrderClass = iota + 1
	unsignedOrder
	numberOrder
	timeOrder
	addressOrder
	naturalOrder
)

// ClassifyOrder identifies the ordering rule without treating mixed inputs as
// interchangeable. In particular, a signed value and an out-of-range unsigned
// value can fall through to floating-point comparison.
func ClassifyOrder(s string) OrderClass {
	if s == "" {
		return 0
	}
	if n, ok := decimalMagnitude(s); ok {
		if _, ok := signedMagnitude(s[0], n); ok {
			return signedOrder
		}
		if digit(s[0]) {
			return unsignedOrder
		}
	}
	if _, ok := comparisonNumber(s); ok {
		return numberOrder
	}
	if timeCandidate(s) {
		if _, err := time.Parse(time.RFC3339Nano, s); err == nil {
			return timeOrder
		}
	}
	if addressCandidate(s) {
		if _, err := netip.ParseAddr(s); err == nil {
			return addressOrder
		}
	}
	return naturalOrder
}
