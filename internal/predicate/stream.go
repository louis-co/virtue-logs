package predicate

import (
	"encoding/hex"
	"fmt"
	"slices"
	"strings"

	"github.com/louis-co/open-vlogs/internal/ql"
)

func (p *parser) streamID(scope selector) (ql.Filter, error) {
	var ids []string
	if p.keyword("in") {
		p.pos += 2
		p.skip()
		if p.ch() != '(' {
			return ql.Filter{}, p.errorf("expected _stream_id:in(...)")
		}
		_, body, end, err := p.group()
		if err != nil || end != ')' {
			return ql.Filter{}, p.errorf("expected ')' after stream IDs")
		}
		values, err := p.arguments(strings.TrimSpace(body), true, true)
		if err != nil {
			return ql.Filter{}, err
		}
		if values.wildcard {
			return constant(true), nil
		}
		if values.deferred {
			return pendingMembership(scope), nil
		}
		ids = values.args
	} else {
		lit, err := p.value(true)
		if err != nil {
			return ql.Filter{}, err
		}
		ids = []string{lit.text}
	}
	// Normalization must not mutate a caller's saved lookup values.
	if p.lookups != nil {
		ids = slices.Clone(ids)
	}
	for i, id := range ids {
		if len(id) != 48 {
			return ql.Filter{}, p.errorf("stream IDs must contain 48 hex digits")
		}
		if _, err := hex.DecodeString(id); err != nil {
			return ql.Filter{}, p.errorf("invalid hex stream ID")
		}
		ids[i] = strings.ToLower(id)
	}
	if len(ids) == 1 {
		return exact(scope, ids[0], false), nil
	}
	return scope.test(inSet(ids)), nil
}

type labelMatch struct {
	literal  string // nonempty only for positive label equality
	key      string
	test     func(string) bool
	negative bool
	slot     uint8
}

func (p *parser) stream() (ql.Filter, error) {
	if p.ch() != '{' {
		return ql.Filter{}, p.errorf("expected a stream selector in braces")
	}
	_, body, _, err := p.group()
	if err != nil {
		return ql.Filter{}, err
	}
	a := parser{text: strings.TrimSpace(body), env: p.env, budget: p.budget}
	if a.done() {
		return constant(false), nil
	}
	var groups [][]labelMatch
	var group []labelMatch
	for !a.done() {
		p.terms++
		if p.terms > maxTerms {
			return ql.Filter{}, p.errorf("too many stream label conditions")
		}
		cond, err := a.label()
		if err != nil {
			return ql.Filter{}, p.errorf("invalid stream selector: %w", err)
		}
		group = append(group, cond)
		a.skip()
		if a.done() {
			break
		}
		if a.keyword("or") {
			groups = append(groups, group)
			group = nil
			a.pos += 2
			a.skip()
			if a.done() {
				return ql.Filter{}, p.errorf("missing stream label after or")
			}
		} else if a.eat(",") {
			a.skip()
		} else {
			return ql.Filter{}, p.errorf("expected ',' or 'or' between stream labels")
		}
	}
	p.budget = a.budget
	groups = append(groups, group)
	// An ordinary field may shadow a stream label. The row and column
	// predicates must both read only the authoritative _stream value.
	match := newStreamMatcher(groups, p.env.MaxBytes/maxTerms)
	filter := selector{name: "_stream"}.test(match.accept)
	// A physical block can substitute label vectors only when the encoder
	// has proved equivalence for every row. OR groups retain the parser.
	if len(groups) == 1 {
		for _, cond := range groups[0] {
			filter.ScanTests[0].Labels = append(filter.ScanTests[0].Labels, ql.ColumnTest{
				Field: cond.key, Literal: cond.literal, StringExact: cond.literal != "", Accept: func(s string) bool { return cond.test(s) != cond.negative },
			})
		}
	}
	return filter, nil
}

func (p *parser) label() (labelMatch, error) {
	key, err := p.value(true)
	if err != nil || key.text == "" {
		return labelMatch{}, fmt.Errorf("expected a label name")
	}
	p.skip()
	c := labelMatch{key: key.text}
	if p.keyword("in") || p.keyword("not_in") {
		if p.keyword("not_in") {
			p.pos += 4
			c.negative = true
		}
		p.pos += 2
		p.skip()
		if p.ch() != '(' {
			return c, fmt.Errorf("expected a list in parentheses")
		}
		_, body, end, err := p.group()
		if err != nil || end != ')' {
			return c, fmt.Errorf("unterminated label list")
		}
		list, err := p.arguments(strings.TrimSpace(body), true, false)
		if err != nil {
			return c, err
		}
		values := list.args
		if len(values) == 0 {
			values = []string{""}
		}
		c.test = inSet(values)
		if list.wildcard {
			c.test = func(string) bool { return true }
		}
		return c, nil
	}
	c.negative = p.eat("!")
	regex := p.eat("~")
	if !regex {
		if !p.eat("=") {
			return c, fmt.Errorf("expected a label operator")
		}
		if !c.negative {
			regex = p.eat("~")
		}
	} else if !c.negative {
		return c, fmt.Errorf("use =~ for a label regular expression")
	}
	p.skip()
	lit, err := p.value(true)
	if err != nil {
		return c, fmt.Errorf("expected a label value")
	}
	if regex {
		re, err := compileRegexp("^(?:" + lit.text + ")$")
		if err != nil {
			return c, err
		}
		c.test = re.MatchString
	} else {
		c.test = func(v string) bool { return v == lit.text }
		if !c.negative {
			c.literal = lit.text
		}
	}
	return c, nil
}
