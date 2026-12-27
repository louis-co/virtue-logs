package aggregate

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"

	"github.com/louis-co/open-vlogs/internal/ql"
)

// cursor consumes just the stats-specific grammar. Filters inside if(...) are
// returned verbatim to the full LogsQL filter compiler.
type cursor string

func (c *cursor) take(keyword string) bool {
	s := string(*c)
	if len(s) < len(keyword) || !strings.EqualFold(s[:len(keyword)], keyword) {
		return false
	}
	tail := s[len(keyword):]
	if tail != "" && tail[0] != '(' && strings.TrimLeftFunc(tail, unicode.IsSpace) == tail {
		return false
	}
	*c = cursor(strings.TrimSpace(tail))
	return true
}

func (c *cursor) word() string {
	s := string(*c)
	i := strings.IndexFunc(s, func(r rune) bool { return unicode.IsSpace(r) || r == '(' })
	if i < 0 {
		i = len(s)
	}
	*c = cursor(strings.TrimSpace(s[i:]))
	return s[:i]
}

func (c *cursor) group() (string, error) {
	s := string(*c)
	if len(s) == 0 || s[0] != '(' {
		return "", fmt.Errorf("expected '('")
	}
	stack := [128]byte{}
	var quote byte
	depth := 0
	for i := 0; i < len(s); i++ {
		b := s[i]
		if quote != 0 {
			if b == '\\' && quote != 96 {
				i++
				continue
			}
			if b == quote {
				quote = 0
			}
			continue
		}
		switch b {
		case '\'', '"', 96:
			quote = b
		case '(', '[', '{':
			if depth == len(stack) {
				return "", fmt.Errorf("nesting too deep")
			}
			stack[depth] = b
			depth++
		case ')', ']', '}':
			depth--
			// Mixed []/() closings are valid range delimiters inside a filter.
			if (b == '}') != (stack[depth] == '{') || depth == 0 && b != ')' {
				return "", fmt.Errorf("unexpected %q", b)
			}
			if depth == 0 {
				*c = cursor(strings.TrimSpace(s[i+1:]))
				return strings.TrimSpace(s[1:i]), nil
			}
		}
	}
	return "", fmt.Errorf("unterminated argument list")
}

func (c *cursor) alias() (string, error) {
	c.take("as")
	v, err := identifier(string(*c))
	*c = ""
	return v, err
}

func (c *cursor) uint() (int, error) {
	part := c.word()
	// LogsQL accepts separators in limits such as count_uniq(ip) limit 1_000.
	if strings.HasPrefix(part, "_") || strings.HasSuffix(part, "_") || strings.Contains(part, "__") {
		return 0, fmt.Errorf("invalid digit separator in %q", part)
	}
	v, err := strconv.ParseUint(strings.ReplaceAll(part, "_", ""), 10, strconv.IntSize-1)
	if err != nil {
		return 0, fmt.Errorf("expected a non-negative integer, got %q", part)
	}
	return int(v), nil
}

func identifier(s string) (string, error) {
	return parseIdentifier(s, "_.-@$")
}

func parseIdentifier(s, punctuation string) (string, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", fmt.Errorf("missing name")
	}
	if s[0] == '\'' || s[0] == '"' || s[0] == 96 {
		v, err := ql.Unquote(s)
		if err != nil || v == "" {
			return "", fmt.Errorf("invalid quoted name %q", s)
		}
		return v, nil
	}
	for _, r := range s {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) && !strings.ContainsRune(punctuation, r) {
			return "", fmt.Errorf("invalid field or result name %q", s)
		}
	}
	return s, nil
}

func commaList(raw string) ([]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	parts, err := ql.Split(raw, ',')
	if err != nil {
		return nil, err
	}
	if parts[len(parts)-1] == "" {
		parts = parts[:len(parts)-1]
	}
	if len(parts) > maxExpressions {
		return nil, fmt.Errorf("too many arguments")
	}
	for _, part := range parts {
		if part == "" {
			return nil, fmt.Errorf("empty argument")
		}
	}
	return parts, nil
}

func number(v float64) string {
	if v == 0 {
		return "0"
	}
	return strconv.FormatFloat(v, 'f', -1, 64)
}
