package ql

import (
	"cmp"
	"fmt"
	"math"
	"net/netip"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// Split respects string literals, subqueries and mixed inclusive/exclusive
// ranges. A space delimiter groups runs of top-level whitespace.
func Split(s string, delim byte) ([]string, error) {
	var out []string
	var nesting [8]byte
	stack := nesting[:0]
	var quote byte
	from := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if quote != 0 {
			if c == '\\' && quote != 96 {
				i++
				continue
			}
			if c == quote {
				quote = 0
			}
			continue
		}
		switch c {
		case '"', '\'', 96:
			quote = c
		case '(', '[', '{':
			if len(stack) >= 128 {
				return nil, fmt.Errorf("nesting too deep at byte %d", i)
			}
			stack = append(stack, c)
		case ')', ']', '}':
			if len(stack) == 0 || (c == '}') != (stack[len(stack)-1] == '{') {
				return nil, fmt.Errorf("unmatched %q at byte %d", c, i)
			}
			stack = stack[:len(stack)-1]
		default:
			if len(stack) == 0 && (c == delim || delim == ' ' && unicode.IsSpace(rune(c))) {
				item := strings.TrimSpace(s[from:i])
				if item != "" || delim != ' ' {
					out = append(out, item)
				}
				from = i + 1
			}
		}
	}
	if quote != 0 {
		return nil, fmt.Errorf("unterminated string")
	}
	if len(stack) != 0 {
		return nil, fmt.Errorf("unclosed %q", stack[len(stack)-1])
	}
	last := strings.TrimSpace(s[from:])
	if last != "" || delim != ' ' {
		out = append(out, last)
	}
	return out, nil
}

// Clean removes comments outside literals and one trailing CLI terminator.
func Clean(s string) string {
	// Keep common expressions as slices of the request's query text.
	// Only comments require rewriting and quote-aware scanning.
	if !strings.Contains(s, "#") {
		return strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(s), ";"))
	}
	var b strings.Builder
	var quote byte
	for i := 0; i < len(s); i++ {
		c := s[i]
		if quote != 0 {
			b.WriteByte(c)
			if c == '\\' && quote != 96 && i+1 < len(s) {
				i++
				b.WriteByte(s[i])
				continue
			}
			if c == quote {
				quote = 0
			}
			continue
		}
		switch c {
		case '"', '\'', 96:
			quote = c
		case '#':
			for i < len(s) && s[i] != '\n' {
				i++
			}
			b.WriteByte(' ')
			continue
		}
		b.WriteByte(c)
	}
	return strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(b.String()), ";"))
}

func Unquote(s string) (string, error) {
	s = strings.TrimSpace(s)
	if len(s) == 0 || s[0] != '"' && s[0] != '\'' && s[0] != 96 {
		return s, nil
	}
	if s[0] != '\'' {
		return strconv.Unquote(s)
	}
	if len(s) < 2 || s[len(s)-1] != '\'' {
		return "", fmt.Errorf("unterminated single-quoted string")
	}
	var out strings.Builder
	for rest := s[1 : len(s)-1]; rest != ""; {
		r, multi, tail, err := strconv.UnquoteChar(rest, '\'')
		if err != nil {
			return "", err
		}
		if multi {
			out.WriteRune(r)
		} else {
			out.WriteByte(byte(r))
		}
		rest = tail
	}
	return out.String(), nil
}

var durations = map[string]float64{
	"ns": 1, "us": 1e3, "µs": 1e3, "μs": 1e3, "ms": 1e6, "s": 1e9, "m": 60e9, "h": 3600e9, "d": 86400e9, "w": 604800e9, "y": 31536000e9,
}
var bytesUnits = map[string]float64{
	"B": 1, "K": 1e3, "KB": 1e3, "M": 1e6, "MB": 1e6, "G": 1e9, "GB": 1e9, "T": 1e12, "TB": 1e12,
	"Ki": 1 << 10, "KiB": 1 << 10, "Mi": 1 << 20, "MiB": 1 << 20, "Gi": 1 << 30, "GiB": 1 << 30, "Ti": 1 << 40, "TiB": 1 << 40,
}

func composite(s string, units map[string]float64) (float64, bool) {
	var total float64
	sign := 1.
	if len(s) > 0 && (s[0] == '-' || s[0] == '+') {
		if s[0] == '-' {
			sign = -1
		}
		s = s[1:]
	}
	if s == "" {
		return 0, false
	}
	for s != "" {
		i := 0
		for i < len(s) && ((s[i] >= '0' && s[i] <= '9') || s[i] == '.') {
			i++
		}
		if i == 0 || i == len(s) {
			return 0, false
		}
		f, err := strconv.ParseFloat(s[:i], 64)
		if err != nil {
			return 0, false
		}
		j := i
		for j < len(s) && (s[j] < '0' || s[j] > '9') && s[j] != '.' {
			j++
		}
		scale, ok := units[s[i:j]]
		if !ok {
			return 0, false
		}
		total += f * scale
		s = s[j:]
	}
	return sign * total, true
}

func Duration(s string) (time.Duration, error) {
	s = strings.ReplaceAll(strings.TrimSpace(s), "_", "")
	if d, err := time.ParseDuration(s); err == nil {
		return d, nil
	}
	v, ok := composite(s, durations)
	if !ok || math.Abs(v) >= float64(math.MaxInt64) || math.IsNaN(v) {
		return 0, fmt.Errorf("invalid duration %q", s)
	}
	return time.Duration(v), nil
}

func Number(s string) (float64, bool) {
	// Plain unsigned decimal log values shorter than 16 digits always fit
	// exactly in a float64. Keep the general parser for every other form.
	if len(s) > 0 && len(s) <= 15 {
		var n uint64
		for i := range len(s) {
			d := s[i] - '0'
			if d > 9 {
				break
			}
			n = n*10 + uint64(d)
			if i+1 == len(s) {
				return float64(n), true
			}
		}
	}
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, false
	}
	if strings.Contains(s, "_") {
		for i := range len(s) {
			if s[i] == '_' && (i == 0 || i == len(s)-1 || !digit(s[i-1]) || !digit(s[i+1])) {
				return 0, false
			}
		}
		s = strings.ReplaceAll(s, "_", "")
	}
	// LogsQL accepts Inf and signed variants, but not strconv's longer
	// Infinity spelling. Overflow still fails through ParseFloat's error.
	if n, err := strconv.ParseFloat(s, 64); err == nil && !math.IsNaN(n) && (!math.IsInf(n, 0) || len(s) <= 4) {
		return n, true
	}
	if n, ok := composite(s, bytesUnits); ok {
		return n, true
	}
	return composite(s, durations)
}

func digit(c byte) bool { return c >= '0' && c <= '9' }

// Compare uses exact integers where possible. This keeps adjacent nanosecond
// timestamps and 64-bit identifiers distinguishable past float64 precision.
func Compare(a, b string) int {
	if a == b {
		return 0
	}
	if a == "" || b == "" {
		return cmp.Compare(a, b)
	}
	if x, ok := decimalMagnitude(a); ok {
		if y, ok := decimalMagnitude(b); ok {
			// Two unsigned spellings have the same order under either
			// integer parser. A sign requires both to fit in int64.
			if digit(a[0]) && digit(b[0]) {
				return cmp.Compare(x, y)
			}
			sx, xok := signedMagnitude(a[0], x)
			sy, yok := signedMagnitude(b[0], y)
			if xok && yok {
				return cmp.Compare(sx, sy)
			}
		}
	}
	if x, ok := comparisonNumber(a); ok {
		if y, ok := comparisonNumber(b); ok {
			return cmp.Compare(x, y)
		}
	}
	if timeCandidate(a) && timeCandidate(b) {
		if x, err := time.Parse(time.RFC3339Nano, a); err == nil {
			if y, err := time.Parse(time.RFC3339Nano, b); err == nil {
				return x.Compare(y)
			}
		}
	}
	if addressCandidate(a) && addressCandidate(b) {
		if x, err := netip.ParseAddr(a); err == nil {
			if y, err := netip.ParseAddr(b); err == nil {
				return x.Compare(y)
			}
		}
	}
	return natural(a, b)
}

func natural(a, b string) int {
	return naturalDigits(a, b, false)
}

func naturalDigits(a, b string, digitsFirst bool) int {
	// Matching prefixes can be skipped only at a digit-run boundary.
	// Dropping the leading digits of a run would change its magnitude.
	for len(a) >= 16 && len(b) >= 16 && !digit(a[15]) && a[:16] == b[:16] {
		a, b = a[16:], b[16:]
	}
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
			if digitsFirst && digit(a[0]) != digit(b[0]) {
				if digit(a[0]) {
					return -1
				}
				return 1
			}
			return cmp.Compare(a[0], b[0])
		}
		a, b = a[1:], b[1:]
	}
	return cmp.Compare(len(a), len(b))
}

// BucketRemainder returns (ns + offset) mod step in [0, step). Taking
// both remainders before adding can still overflow when step is large,
// so subtract the distance to the boundary when the sum crosses it.
func BucketRemainder(ns int64, step, offset time.Duration) int64 {
	if step <= 0 {
		return 0
	}
	s := int64(step)
	r := ns % s
	if r < 0 {
		r += s
	}
	if offset == 0 {
		return r
	}
	o := int64(offset) % s
	if o < 0 {
		o += s
	}
	if r >= s-o {
		return r - (s - o)
	}
	return r + o
}

// Bucket floors to the offset boundary, saturating at the earliest
// representable nanosecond if the whole bucket cannot fit.
func Bucket(ns int64, step, offset time.Duration) int64 {
	r := BucketRemainder(ns, step, offset)
	if ns < math.MinInt64+r {
		return math.MinInt64
	}
	return ns - r
}
