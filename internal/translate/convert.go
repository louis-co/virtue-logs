// Package translate converts a deliberately limited set of SQL and LogQL
// searches into LogsQL text. It has no datasource, credentials or query runner.
package translate

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

type Result struct {
	Query    string   `json:"query"`
	Warnings []string `json:"warnings,omitempty"`
}

const (
	maxInput  = 32 << 10
	maxTokens = 2048
	maxDepth  = 32
)

// Convert returns no partial query for unsupported or ambiguous syntax.
func Convert(language, input string) (result Result, err error) {
	if len(input) > maxInput || !utf8.ValidString(input) {
		return Result{}, fmt.Errorf("expected valid UTF-8 input of at most %d bytes", maxInput)
	}
	p := &parser{language: strings.ToLower(strings.TrimSpace(language))}
	if p.language != "sql" && p.language != "logql" {
		return Result{}, fmt.Errorf("language must be logql or sql")
	}
	defer func() {
		if x := recover(); x != nil {
			if issue, ok := x.(syntaxError); ok {
				result = Result{}
				err = issue
				return
			}
			panic(x)
		}
	}()
	p.tokenize(input)
	if p.end() {
		p.fail("empty query")
	}
	var q string
	if p.language == "sql" {
		q = p.sql()
		p.take(";")
	} else {
		q = p.logql()
	}
	if !p.end() {
		p.fail("unexpected %q, this syntax is unsupported", p.peek().text)
	}
	if len(q) > 128<<10 || strings.Count(q, " | ") > 256 {
		p.fail("translated query is too large")
	}
	return Result{q, p.warnings}, nil
}

type syntaxError string

func (e syntaxError) Error() string { return string(e) }

type token struct {
	kind byte // i = identifier, q = quoted SQL identifier, s = string, n = number or quantity, p = punctuation
	text string
	pos  int
}

type parser struct {
	language   string
	table      string
	tokens     []token
	index      int
	warnings   []string
	aggregates map[string]string
	aliases    map[string]string
}

func (p *parser) warn(s string) {
	for _, msg := range p.warnings {
		if msg == s {
			return
		}
	}
	p.warnings = append(p.warnings, s)
}
func (p *parser) failAt(i int, format string, args ...any) {
	panic(syntaxError(fmt.Sprintf("%s at byte %d: %s", p.language, i+1, fmt.Sprintf(format, args...))))
}
func (p *parser) fail(format string, args ...any) { p.failAt(p.peek().pos, format, args...) }
func (p *parser) peek() token                     { return p.tokens[p.index] }
func (p *parser) end() bool                       { return p.peek().kind == 0 }
func (p *parser) next() token {
	if p.end() {
		p.fail("unexpected end of input")
	}
	t := p.peek()
	p.index++
	return t
}
func (p *parser) is(s string) bool {
	t := p.peek()
	return (t.kind == 'i' || t.kind == 'p') && strings.EqualFold(t.text, s)
}
func (p *parser) take(s string) bool {
	if !p.is(s) {
		return false
	}
	p.index++
	return true
}
func (p *parser) need(s string) {
	if !p.take(s) {
		p.fail("expected %q", s)
	}
}
func (p *parser) identifier() string {
	t := p.next()
	if (t.kind != 'i' && t.kind != 'q') || !validName.MatchString(t.text) || strings.Contains(t.text, "..") || strings.HasSuffix(t.text, ".") {
		p.failAt(t.pos, "expected a simple field name")
	}
	return t.text
}
func (p *parser) literal() string {
	t := p.next()
	if t.kind != 's' {
		p.failAt(t.pos, "expected a quoted string")
	}
	return t.text
}
func (p *parser) number() string {
	t := p.next()
	if t.kind != 'n' || !decimal.MatchString(t.text) {
		p.failAt(t.pos, "expected a decimal number")
	}
	if _, err := strconv.ParseFloat(t.text, 64); err != nil {
		p.failAt(t.pos, "number out of range")
	}
	return t.text
}
func (p *parser) integer(positive bool) string {
	t := p.next()
	n, err := strconv.ParseUint(t.text, 10, 32)
	if t.kind != 'n' || err != nil || n > 100000000 || (positive && n == 0) {
		p.failAt(t.pos, "expected an integer in the supported range")
	}
	return strconv.FormatUint(n, 10)
}
func (p *parser) exprRegex(s string) *regexp.Regexp {
	re, err := regexp.Compile(s)
	if err != nil {
		p.fail("invalid RE2 expression: %v", err)
	}
	return re
}

var (
	validName = regexp.MustCompile(`^[A-Za-z_@][A-Za-z0-9_@.]*$`)
	labelName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	decimal   = regexp.MustCompile(`^(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[Ee][-+]?[0-9]+)?$`)
	variable  = regexp.MustCompile(`\$(?:[a-zA-Z_]|\{[a-zA-Z_])`)
)

func quote(s string) string { return strconv.Quote(s) }
func field(s string) string {
	switch strings.ToLower(s) {
	case "and", "or", "not", "in", "if", "by", "as", "from", "limit", "offset", "asc", "desc", "sort", "fields", "with", "options", "prefix", "first", "last", "keep", "drop", "rename", "copy", "delete":
		return quote(s)
	}
	if strings.Contains(s, "@") {
		return quote(s)
	}
	return s
}
func fields(names []string) string {
	items := make([]string, len(names))
	for i, name := range names {
		items[i] = field(name)
	}
	return strings.Join(items, ", ")
}
func stats(groups []string, expr string) string {
	if len(groups) == 0 {
		return "stats " + expr
	}
	return "stats by (" + strings.Join(groups, ", ") + ") " + expr
}
func identByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_' || c == '@'
}
func digit(c byte) bool { return c >= '0' && c <= '9' }

func (p *parser) tokenize(s string) {
	var stack []byte
	for i := 0; i < len(s); {
		if len(p.tokens) >= maxTokens {
			p.failAt(i, "too many tokens")
		}
		c := s[i]
		if c == ' ' || c == '\n' || c == '\r' || c == '\t' {
			i++
			continue
		}
		start := i
		i++
		tk := token{kind: 'p', pos: start}
		switch {
		case c == '"' || c == '\'' || c == 96:
			tk.kind = 's'
			if p.language == "sql" && c != '\'' {
				tk.kind = 'q'
			}
			if p.language == "logql" && c == '\'' {
				p.failAt(start, "LogQL strings use double quotes or backticks")
			}
			for {
				if i >= len(s) {
					p.failAt(start, "unterminated literal")
				}
				if p.language == "logql" && c == '"' && s[i] == '\\' {
					i += 2
					continue
				}
				if s[i] == c {
					i++
					if p.language == "sql" && i < len(s) && s[i] == c {
						i++
						continue
					}
					break
				}
				i++
			}
			if p.language == "logql" && c == '"' {
				v, err := strconv.Unquote(s[start:i])
				if err != nil || !utf8.ValidString(v) {
					p.failAt(start, "invalid quoted string")
				}
				tk.text = v
			} else {
				tk.text = s[start+1 : i-1]
				if p.language == "sql" {
					tk.text = strings.ReplaceAll(tk.text, string(c)+string(c), string(c))
				}
			}
			if strings.ContainsRune(tk.text, 0) {
				p.failAt(start, "NUL is not supported")
			}
			if variable.MatchString(tk.text) {
				p.warn("Found a possible dashboard variable in a quoted string. Replace variables with concrete values before conversion.")
			}
			p.tokens = append(p.tokens, tk)
			continue
		case identByte(c):
			tk.kind = 'i'
			for i < len(s) && (identByte(s[i]) || digit(s[i]) || s[i] == '.') {
				i++
			}
		case digit(c) || c == '.' && i < len(s) && digit(s[i]):
			tk.kind = 'n'
			for i < len(s) {
				k := s[i]
				if identByte(k) || digit(k) || k == '.' {
					i++
					continue
				}
				if (k == '+' || k == '-') && (s[i-1] == 'e' || s[i-1] == 'E') {
					i++
					continue
				}
				break
			}
		case c == '(' || c == '{' || c == '[':
			if len(stack) >= maxDepth {
				p.failAt(start, "nesting exceeds %d levels", maxDepth)
			}
			stack = append(stack, c)
		case c == ')' || c == '}' || c == ']':
			if len(stack) == 0 || !(stack[len(stack)-1] == '(' && c == ')' || stack[len(stack)-1] == '{' && c == '}' || stack[len(stack)-1] == '[' && c == ']') {
				p.failAt(start, "unmatched %q", c)
			}
			stack = stack[:len(stack)-1]
		case strings.ContainsRune(",;=<>!~|+-*/%", rune(c)):
			if i < len(s) {
				switch s[start : i+1] {
				case "/*", "--", "*/":
					p.failAt(start, "comments are unsupported")
				case ">=", "<=", "!=", "<>", "=~", "!~", "~=", "==", "|=", "|~", "|>", "!>":
					i++
				}
			}
		default:
			p.failAt(start, "unsupported character %q", c)
		}
		tk.text = s[start:i]
		p.tokens = append(p.tokens, tk)
	}
	if len(stack) != 0 {
		p.failAt(len(s), "unclosed %q", stack[len(stack)-1])
	}
	p.tokens = append(p.tokens, token{pos: len(s)})
}
