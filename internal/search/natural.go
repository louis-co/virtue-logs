package search

import (
	"cmp"
	"slices"
	"strings"

	"github.com/louis-co/open-vlogs/internal/ql"
)

// A sort without keys compares the whole projected row, including its
// column order. In the absence of a projection, event time leads.
func wholeRowKey(fields map[string]string, columns, unionColumns []string) string {
	if len(columns) == 0 {
		columns = columnOrder(unionColumns, fields)
		if i := slices.Index(columns, "_time"); i > 0 {
			copy(columns[1:i+1], columns[:i])
			columns[0] = "_time"
		}
	} else {
		// Projected fields can be followed by new columns produced by a
		// join or union. They break ties in the projected fields.
		var extras []string
		for k := range fields {
			if !slices.Contains(columns, k) {
				extras = append(extras, k)
			}
		}
		if len(extras) > 0 {
			slices.Sort(extras)
			columns = slices.Concat(columns, extras)
		}
	}
	var b strings.Builder
	for _, k := range columns {
		b.WriteString(k)
		b.WriteByte(0)
		b.WriteString(fields[k])
		b.WriteByte(0)
	}
	return b.String()
}

func compareSortField(a, b string) int {
	if a == b || a == "" || b == "" {
		return cmp.Compare(a, b)
	}
	// Plain numeric values sort by magnitude. Unit suffixes in a full
	// lexical sort are part of the original text.
	if decimalField(a) && decimalField(b) {
		if c := ql.Compare(a, b); c != 0 {
			return c
		}
	}
	return naturalOrder(a, b)
}

func decimalField(s string) bool {
	for i := 0; i < len(s); i++ {
		if !isDigit(s[i]) && s[i] != '.' && !(i == 0 && (s[i] == '-' || s[i] == '+')) {
			return false
		}
	}
	return true
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

// Compare digit runs by magnitude without converting to a machine
// integer, breaking equal-value ties by the number of leading zeros.
func naturalOrder(a, b string) int {
	for len(a) > 0 && len(b) > 0 {
		ad, bd := isDigit(a[0]), isDigit(b[0])
		if ad != bd {
			if ad {
				return -1
			}
			return 1
		}
		if !ad {
			if a[0] != b[0] {
				return cmp.Compare(a[0], b[0])
			}
			a, b = a[1:], b[1:]
			continue
		}
		i, j := 1, 1
		for i < len(a) && isDigit(a[i]) {
			i++
		}
		for j < len(b) && isDigit(b[j]) {
			j++
		}
		x, y := strings.TrimLeft(a[:i], "0"), strings.TrimLeft(b[:j], "0")
		if len(x) != len(y) {
			return cmp.Compare(len(x), len(y))
		}
		if x != y {
			return strings.Compare(x, y)
		}
		if i != j {
			return cmp.Compare(i, j)
		}
		a, b = a[i:], b[j:]
	}
	return cmp.Compare(len(a), len(b))
}
