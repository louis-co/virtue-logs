// Package predicate compiles LogsQL filters into immutable row predicates.
// The reader may use Hints and [Start, End) to prune its scan, but always
// applies Match. A false positive from the index must not reach a user.
package predicate

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

const (
	maxQueryBytes  = 1 << 20
	maxNesting     = 64
	maxTerms       = 8192
	maxListItems   = 100000
	maxRegexpBytes = 64 << 10
)

type parser struct {
	text              string
	pos, depth, terms int
	env               ql.Env
	budget            int64
	lookups           *lookupSet
}

type selector struct {
	name     string
	prefix   bool
	explicit bool
}

type literal struct {
	text   string
	quoted bool
}

// Compile parses a filter, including field scopes and subqueries. The caller
// owns the pipeline, policy and query recursion through Env.Query.
func Compile(text string, env ql.Env) (ql.Filter, error) {
	return compileFilter(text, env, nil)
}

func compileFilter(text string, env ql.Env, lookups *lookupSet) (ql.Filter, error) {
	if len(text) > maxQueryBytes {
		return ql.Filter{}, fmt.Errorf("filter exceeds %d bytes", maxQueryBytes)
	}
	if !utf8.ValidString(text) {
		return ql.Filter{}, fmt.Errorf("filter must be UTF-8")
	}
	if env.Context == nil {
		env.Context = context.Background()
	}
	if env.Now.IsZero() {
		env.Now = time.Now()
	}
	if env.MaxBytes <= 0 {
		env.MaxBytes = 64 << 20
	}
	p := &parser{text: ql.Clean(text), env: env, budget: env.MaxBytes, lookups: lookups}
	if err := env.Context.Err(); err != nil {
		return ql.Filter{}, err
	}
	if p.text == "" {
		return ql.Filter{}, fmt.Errorf("empty filter, use * to match every record")
	}
	f, err := p.or(selector{name: "_msg"})
	if err != nil {
		return ql.Filter{}, err
	}
	p.skip()
	if !p.done() {
		return ql.Filter{}, p.errorf("unexpected token")
	}
	if err := env.Context.Err(); err != nil {
		return ql.Filter{}, err
	}
	if env.Context.Done() != nil {
		match := f.Match
		f.Match = func(r ql.Row) bool { return env.Context.Err() == nil && match(r) }
	}
	return f, nil
}

func (p *parser) errorf(format string, args ...any) error {
	return fmt.Errorf("filter at byte %d: %w", p.pos, fmt.Errorf(format, args...))
}

func (p *parser) done() bool { return p.pos >= len(p.text) }
func (p *parser) ch() byte {
	if p.done() {
		return 0
	}
	return p.text[p.pos]
}
func (p *parser) eat(s string) bool {
	if !strings.HasPrefix(p.text[p.pos:], s) {
		return false
	}
	p.pos += len(s)
	return true
}

func (p *parser) space() int {
	if p.done() {
		return 0
	}
	r, n := utf8.DecodeRuneInString(p.text[p.pos:])
	if !unicode.IsSpace(r) {
		return 0
	}
	return n
}

func (p *parser) skip() bool {
	i := p.pos
	for n := p.space(); n > 0; n = p.space() {
		p.pos += n
	}
	return p.pos != i
}

func (p *parser) keyword(name string) bool {
	end := p.pos + len(name)
	if end > len(p.text) || !strings.EqualFold(p.text[p.pos:end], name) {
		return false
	}
	if end == len(p.text) {
		return true
	}
	r, _ := utf8.DecodeRuneInString(p.text[end:])
	return unicode.IsSpace(r) || strings.ContainsRune("(){}[]!~*=<>", r)
}

func (p *parser) or(scope selector) (ql.Filter, error) {
	var alternatives []ql.Filter
	for {
		f, err := p.and(scope)
		if err != nil {
			return ql.Filter{}, err
		}
		alternatives = append(alternatives, f)
		if !p.keyword("or") {
			break
		}
		p.pos += 2
		p.skip()
	}
	return combine(alternatives, true), nil
}

func (p *parser) and(scope selector) (ql.Filter, error) {
	var parts []ql.Filter
	for {
		f, err := p.unary(scope, true)
		if err != nil {
			return ql.Filter{}, err
		}
		parts = append(parts, f)
		space := p.skip()
		if p.done() || p.ch() == ')' || p.keyword("or") {
			break
		}
		if p.keyword("and") {
			p.pos += 3
			p.skip()
		} else if !space {
			return ql.Filter{}, p.errorf("expected whitespace or a logical operator")
		}
	}
	return combine(parts, false), nil
}

func combine(filters []ql.Filter, or bool) ql.Filter {
	if len(filters) == 1 {
		return filters[0]
	}
	fields := map[string]bool{}
	out := ql.Filter{}
	if !or {
		out.ScanTests = []ql.ColumnTest{}
	}
	for _, f := range filters {
		if f.ScanTests == nil {
			out.ScanTests = nil
		}
		if out.ScanTests != nil {
			out.ScanTests = append(out.ScanTests, f.ScanTests...)
		}
		if f.Fields == nil {
			fields = nil
		}
		if fields != nil {
			for _, k := range f.Fields {
				fields[k] = true
			}
		}
		if or {
			continue
		} // No single branch is necessary.
		out.Hints = append(out.Hints, f.Hints...)
		out.IntersectTime(f)
	}
	if fields != nil {
		out.Fields = slices.Sorted(maps.Keys(fields))
		if out.Fields == nil {
			out.Fields = []string{}
		}
	}
	if slices.ContainsFunc(filters, func(f ql.Filter) bool { return f.Possible != nil }) {
		out.Possible = func(r ql.Row) bool {
			for _, f := range filters {
				if f.MayMatch(r) == or {
					return or
				}
			}
			return !or
		}
	}
	out.Match = func(r ql.Row) bool {
		for _, f := range filters {
			if f.Match(r) == or {
				return or
			}
		}
		return !or
	}
	return out
}

func invert(f ql.Filter) ql.Filter {
	out := ql.Filter{Match: func(r ql.Row) bool { return !f.Match(r) }, Fields: f.Fields}
	if f.Possible != nil {
		// A necessary condition cannot be inverted into another one.
		out.Possible = func(ql.Row) bool { return true }
	}
	return out
}

func constant(match bool) ql.Filter {
	f := ql.Filter{Match: func(ql.Row) bool { return match }, Fields: []string{}}
	if match {
		f.ScanTests = []ql.ColumnTest{}
	}
	return f
}

func (s selector) test(match func(string) bool) ql.Filter {
	if !s.prefix {
		return ql.Filter{Match: func(r ql.Row) bool { return match(r.Fields[s.name]) }, Fields: []string{s.name},
			ScanTests: []ql.ColumnTest{{Field: s.name, Accept: match}}}
	}
	return ql.Filter{Match: func(r ql.Row) bool {
		for k, v := range r.Fields {
			if strings.HasPrefix(k, s.name) && match(v) {
				return true
			}
		}
		return false
	}}
}

func (s selector) literal(match func(string) bool, v string) ql.Filter {
	f := s.test(match)
	if !s.prefix && v != "" {
		f.ScanTests[0].Literal = v
	}
	return f
}
func (s selector) hinted(match func(string) bool, v string, word bool) ql.Filter {
	f := s.literal(match, v)
	// hinted is used only by literal equality and whole-word phrases. A
	// digit-free match neither crosses nor ends within a decimal run, and
	// all ASCII digits have the same word-boundary behavior.
	if !s.prefix {
		t := &f.ScanTests[0]
		t.DigitInvariant = !strings.ContainsAny(v, "0123456789")
		// A canonical decimal is one word. Whole-word and exact
		// matching both require the entire value on these columns.
		t.IntegerExact = v != ""
		t.StringExact = !word && v != ""
	}
	if s.prefix || v == "" || s.name == "_time" {
		return f
	}
	if !word || allWord(v) {
		f.Hints = []store.Hint{{Field: s.name, Value: v, Word: word}}
		return f
	}
	// A non-prefix phrase's outer word boundaries are checked by term.find.
	// Every whole word inside it is therefore a necessary condition. Limit
	// the number of probes for unusually long or punctuation-heavy input.
	if !utf8.ValidString(v) {
		return f
	}
	from := -1
	add := func(value string) {
		h := store.Hint{Field: s.name, Value: value, Word: true}
		if !slices.Contains(f.Hints, h) {
			f.Hints = append(f.Hints, h)
		}
	}
	for i, r := range v {
		if isWord(r) {
			if from < 0 {
				from = i
			}
		} else if from >= 0 {
			add(v[from:i])
			from = -1
			if len(f.Hints) >= 4 {
				return f
			}
		}
	}
	if from >= 0 {
		add(v[from:])
	}
	return f
}

func (p *parser) unary(scope selector, canSetField bool) (ql.Filter, error) {
	if p.depth >= maxNesting || p.terms >= maxTerms {
		return ql.Filter{}, p.errorf("filter too complex")
	}
	if err := p.env.Context.Err(); err != nil {
		return ql.Filter{}, err
	}
	p.depth++
	p.terms++
	defer func() { p.depth-- }()
	neg := false
	for {
		p.skip()
		if p.keyword("not") {
			p.pos += 3
		} else if !p.eat("!") && !p.eat("-") {
			break
		}
		neg = !neg
	}
	f, err := p.primary(scope, canSetField)
	if err != nil {
		return ql.Filter{}, err
	}
	if neg {
		f = invert(f)
	}
	return f, nil
}

func (p *parser) primary(scope selector, canSetField bool) (ql.Filter, error) {
	if p.done() {
		return ql.Filter{}, p.errorf("expected a filter")
	}
	if p.eat("(") {
		p.skip()
		f, err := p.or(scope)
		if err != nil {
			return ql.Filter{}, err
		}
		if !p.eat(")") {
			return ql.Filter{}, p.errorf("missing ')'")
		}
		return f, nil
	}
	if p.ch() == '{' {
		return p.stream()
	}
	if canSetField {
		field, ok, err := p.field()
		if err != nil {
			return ql.Filter{}, err
		}
		if ok {
			p.skip()
			if !field.prefix {
				switch field.name {
				case "_time":
					return p.timeFilter()
				case "_stream":
					return p.stream()
				case "_stream_id":
					return p.streamID(field)
				}
			}
			return p.unary(field, false)
		}
	}
	if p.eat("*") {
		if p.done() || p.space() > 0 || p.ch() == ')' {
			if !scope.explicit {
				return constant(true), nil
			}
			return scope.test(func(v string) bool { return v != "" }), nil
		}
		lit, err := p.value(true)
		if err != nil {
			return ql.Filter{}, err
		}
		if !p.eat("*") {
			return ql.Filter{}, p.errorf("a substring needs a trailing '*'")
		}
		return scope.literal(func(v string) bool { return strings.Contains(v, lit.text) }, lit.text), nil
	}
	op := p.comparison()
	p.skip()
	lit, err := p.value(true)
	if err != nil {
		return ql.Filter{}, err
	}
	if op == "" && !lit.quoted {
		before := p.pos
		p.skip()
		if p.ch() == '(' || p.ch() == '[' {
			name := strings.ToLower(lit.text)
			if p.pos == before || knownFunction(name) {
				return p.function(scope, name)
			}
		}
		p.pos = before
	}
	switch op {
	case "~":
		return matchRegexp(scope, lit.text)
	case ">", ">=", "<", "<=":
		return compareLiteral(scope, op, lit.text)
	case "=":
		return p.exact(scope, lit.text, p.eat("*")), nil
	}
	return phrase(scope, lit.text, p.eat("*"), false), nil
}

func (p *parser) comparison() string {
	for _, op := range []string{">=", "<=", ">", "<", "=", "~"} {
		if p.eat(op) {
			return op
		}
	}
	return ""
}

// field attempts a field:name prefix. Restore the cursor when the first
// token is a message search, including *substring* and quoted phrases.
func (p *parser) field() (selector, bool, error) {
	before := p.pos
	var name string
	if p.ch() != '*' {
		if strings.ContainsRune("=!~<>", rune(p.ch())) {
			return selector{}, false, nil
		}
		lit, err := p.value(false)
		if err != nil {
			return selector{}, false, err
		}
		name = lit.text
	}
	prefix := p.eat("*")
	p.skip()
	if !p.eat(":") {
		p.pos = before
		return selector{}, false, nil
	}
	if name == "" && !prefix {
		name = "_msg"
	}
	return selector{name: name, prefix: prefix, explicit: true}, true, nil
}

func (p *parser) value(colon bool) (literal, error) {
	start := p.pos
	switch quote := p.ch(); quote {
	case '"', '\'', 96:
		p.pos++
		for !p.done() {
			c := p.ch()
			p.pos++
			if c == '\\' && quote != 96 && !p.done() {
				p.pos++
				continue
			}
			if c == quote {
				text, err := ql.Unquote(p.text[start:p.pos])
				if err != nil {
					return literal{}, p.errorf("invalid quoted string")
				}
				return literal{text: text, quoted: true}, nil
			}
		}
		return literal{}, p.errorf("unterminated string")
	}
	for !p.done() {
		r, n := utf8.DecodeRuneInString(p.text[p.pos:])
		if unicode.IsSpace(r) || strings.ContainsRune("()[]{}|,;*~!=<>\"'", r) || r == 96 || r == ':' && !colon {
			break
		}
		p.pos += n
	}
	if start == p.pos {
		return literal{}, p.errorf("expected a value")
	}
	return literal{text: p.text[start:p.pos]}, nil
}

// group consumes an entire argument list without interpreting delimiters
// inside quoted strings. Mixed square and round ends are valid range syntax.
func (p *parser) group() (left byte, body string, right byte, err error) {
	left = p.ch()
	if left != '(' && left != '[' && left != '{' {
		return 0, "", 0, p.errorf("expected an opening delimiter")
	}
	from := p.pos + 1
	var quote byte
	var stack [maxNesting]byte
	depth := 0
	for !p.done() {
		c := p.ch()
		p.pos++
		if quote != 0 {
			if c == '\\' && quote != 96 && !p.done() {
				p.pos++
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
			if depth >= maxNesting {
				return 0, "", 0, p.errorf("nesting too deep")
			}
			stack[depth] = c
			depth++
		case ')', ']', '}':
			depth--
			if depth < 0 || (stack[depth] == '{') != (c == '}') {
				return 0, "", 0, p.errorf("mismatched delimiter")
			}
			if depth == 0 {
				return left, p.text[from : p.pos-1], c, nil
			}
		}
	}
	return 0, "", 0, p.errorf("missing closing delimiter")
}
