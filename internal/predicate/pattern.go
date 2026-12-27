package predicate

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/louis-co/open-vlogs/internal/ql"
)

// Pattern placeholders describe text shapes, not parsed IP addresses or
// validated calendar dates. They mirror the patterns produced by collapse_nums.
const (
	numberPattern = `(?:[0-9]+|[a-fA-F0-9]{4}(?:[a-fA-F0-9]{2})*)`
	datePattern   = `(?:[0-9]+-[0-9]+-[0-9]+|[0-9]+/[0-9]+/[0-9]+)`
	timePattern   = `[0-9]+:[0-9]+:[0-9]+(?:[.,][0-9]+)?`
	wordPattern   = "(?:[\\p{L}\\p{Nd}_]+|\"(?:[^\"\\\\]|\\\\.)*\"|'(?:[^'\\\\]|\\\\.)*'|`[^`]*`)"
)

var placeholders = map[string]string{
	"<N>":        numberPattern,
	"<UUID>":     `[a-fA-F0-9]{8}(?:-[a-fA-F0-9]{4}){3}-[a-fA-F0-9]{12}`,
	"<IP4>":      `[0-9]+(?:\.[0-9]+){3}`,
	"<TIME>":     timePattern,
	"<DATE>":     datePattern,
	"<DATETIME>": datePattern + `[T ]` + timePattern + `(?:Z|[+-][0-9]+:[0-9]+)?`,
	"<W>":        wordPattern,
}

var placeholderName = regexp.MustCompile(`<[A-Z0-9]+>`)

func pattern(scope selector, name, s string) (ql.Filter, error) {
	if len(s) > maxRegexpBytes {
		return ql.Filter{}, fmt.Errorf("pattern exceeds %d bytes", maxRegexpBytes)
	}
	var b strings.Builder
	if name == "pattern_match_full" || name == "pattern_match_prefix" {
		b.WriteByte('^')
	} else if strings.HasPrefix(s, "<N>") {
		// A leading number starts at a token boundary or after a hex
		// prefix. Don't take the last four characters of an odd hex ID.
		b.WriteString(`(?:^|[^a-zA-Z0-9]|[xX])`)
	}
	for {
		loc := placeholderName.FindStringIndex(s)
		if loc == nil {
			break
		}
		b.WriteString(regexp.QuoteMeta(s[:loc[0]]))
		key := s[loc[0]:loc[1]]
		expr, ok := placeholders[key]
		if !ok {
			expr = regexp.QuoteMeta(key)
		}
		b.WriteString(expr)
		s = s[loc[1]:]
		if key == "<N>" {
			if s == "" && (name == "pattern_match" || name == "pattern_match_prefix") {
				b.WriteString(`(?:$|[^a-zA-Z0-9])`)
			} else if s != "" && s[0] != '_' {
				b.WriteString(`\b`)
			}
		}
		if b.Len() > maxRegexpBytes {
			return ql.Filter{}, fmt.Errorf("expanded pattern exceeds %d bytes", maxRegexpBytes)
		}
	}
	b.WriteString(regexp.QuoteMeta(s))
	if name == "pattern_match_full" || name == "pattern_match_suffix" {
		b.WriteByte('$')
	}
	return matchRegexp(scope, b.String())
}
