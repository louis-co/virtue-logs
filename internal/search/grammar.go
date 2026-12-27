package search

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/louis-co/open-vlogs/internal/ql"
)

// Preserve the distinction between unknown dependencies (nil) and an
// exact predicate that requires no columns (an empty slice).
func intersectFilters(a, b ql.Filter) ql.Filter {
	f := ql.Filter{Match: func(r ql.Row) bool { return a.Match(r) && b.Match(r) }}
	if a.Possible != nil || b.Possible != nil {
		f.Possible = func(r ql.Row) bool { return a.MayMatch(r) && b.MayMatch(r) }
	}
	f.IntersectTime(a)
	f.IntersectTime(b)
	f.Hints = slices.Concat(a.Hints, b.Hints)
	if a.Fields != nil && b.Fields != nil {
		f.Fields = append(append([]string{}, a.Fields...), b.Fields...)
	}
	if a.ScanTests != nil && b.ScanTests != nil {
		f.ScanTests = append(append([]ql.ColumnTest{}, a.ScanTests...), b.ScanTests...)
	}
	return f
}

// Counts in the query language have three distinct lexical forms. Sort
// arguments and metadata caps take decimal integers. Standalone pages
// allow scaled values if integral. Sequence and frequency counts also
// accept fractional values, truncating after scaling.
type countMode uint8

const (
	decimalCount countMode = iota
	pageCount
	scaledCount
)

func parseCount(raw string, mode countMode) (int, error) {
	value, err := ql.Unquote(raw)
	if err != nil || value == "" || value[0] == '-' || value[0] == '+' {
		return 0, fmt.Errorf("invalid count %q", raw)
	}
	bad := func() (int, error) { return 0, fmt.Errorf("invalid count %q", raw) }
	if mode == decimalCount {
		if len(value) > 1 && value[0] == '0' {
			return bad()
		}
		for i, b := range []byte(value) {
			if b == '_' && i > 0 && i+1 < len(value) && value[i-1] != '_' {
				continue
			}
			if b < '0' || b > '9' {
				return bad()
			}
		}
		n, err := strconv.ParseUint(strings.ReplaceAll(value, "_", ""), 10, strconv.IntSize-1)
		if err != nil {
			return bad()
		}
		return int(n), nil
	}
	if n, err := strconv.ParseUint(value, 0, strconv.IntSize-1); err == nil {
		return int(n), nil
	}
	if mode == pageCount && strings.ContainsAny(value, "eE") {
		return bad()
	}
	n, ok := ql.Number(value)
	if !ok || math.IsNaN(n) || n < 0 || n >= float64(math.MaxInt) || mode == pageCount && math.Trunc(n) != n {
		return bad()
	}
	return int(n), nil
}

// A pipe keyword may touch its first parenthesis. Keep nested query
// expressions and quoted strings intact, even without separating spaces.
func pipeHead(s string) (string, string) {
	i := strings.IndexAny(s, " \t\r\n(")
	if i < 0 {
		return strings.ToLower(s), ""
	}
	return strings.ToLower(s[:i]), strings.TrimSpace(s[i:])
}

func pipeArgs(s string) ([]string, error) {
	words, err := ql.Split(s, ' ')
	if err != nil {
		return nil, err
	}
	var result []string
	for _, word := range words {
		start, depth := 0, 0
		var quote byte
		for i := 0; i < len(word); i++ {
			ch := word[i]
			if quote != 0 {
				if ch == '\\' && quote != 96 {
					i++
					continue
				}
				if ch == quote {
					quote = 0
				}
				continue
			}
			switch ch {
			case '"', '\'', 96:
				quote = ch
			case '(', '[', '{':
				if depth == 0 && ch == '(' && start < i {
					result = append(result, word[start:i])
					start = i
				}
				depth++
			case ')', ']', '}':
				depth--
				if depth == 0 && ch == ')' {
					result = append(result, word[start:i+1])
					start = i + 1
				}
			}
		}
		if start < len(word) {
			result = append(result, word[start:])
		}
	}
	return result, nil
}

func popAlias(args *[]string) (string, error) {
	words := *args
	if len(words) > 0 && strings.EqualFold(words[0], "as") {
		words = words[1:]
	}
	if len(words) == 0 {
		return "", errors.New("missing alias")
	}
	v, err := ql.Unquote(words[0])
	if err != nil || v == "" || strings.ContainsAny(words[0][:1], "({[") {
		return "", errors.New("invalid alias")
	}
	*args = words[1:]
	return v, nil
}

func leadingFilter(s string) (string, bool) {
	name, args := pipeHead(s)
	switch name {
	case "filter", "where":
		return args, true
	}
	if name == "" {
		return "", false
	}
	if s[0] == '"' || s[0] == '\'' || s[0] == 96 {
		// Look for the first colon outside the quoted field name.
		// A quoted message containing a colon is not a shorthand pipe.
		parts, err := ql.Split(s, ':')
		if err != nil || len(parts) < 2 {
			return "", false
		}
		if _, err := ql.Unquote(parts[0]); err != nil {
			return "", false
		}
		return s, true
	}
	if name == "*" || strings.ContainsAny(name, ":{=!~<>") || strings.HasPrefix(args, ":") {
		return s, true
	}
	return "", false
}

// Consecutive leading filters, including a field-qualified shorthand,
// form a single selector before metadata discovery, context and budgets.
func initialSelector(filter string, parts []string) (string, []string, error) {
	var b strings.Builder
	for len(parts) > 0 {
		more, ok := leadingFilter(parts[0])
		if !ok {
			break
		}
		if more == "" {
			return "", nil, errors.New("empty filter")
		}
		if b.Len() == 0 {
			b.WriteString("(" + filter + ")")
		}
		b.WriteString(" and (" + more + ")")
		parts = parts[1:]
	}
	if b.Len() > 0 {
		filter = b.String()
	}
	return filter, parts, nil
}
