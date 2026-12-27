package predicate

import (
	"fmt"
	"strings"

	"github.com/louis-co/open-vlogs/internal/ql"
)

func knownFunction(name string) bool {
	switch name {
	case "exact", "i", "re", "pattern_match", "pattern_match_full", "pattern_match_prefix", "pattern_match_suffix",
		"in", "contains_any", "contains_all", "seq", "json_array_contains_any", "equals_common_case", "contains_common_case",
		"eq_string", "contains_string", "eq_field", "le_field", "lt_field", "range", "string_range", "len_range",
		"ipv4_range", "ipv6_range", "value_type":
		return true
	}
	return false
}

func (p *parser) function(scope selector, name string) (ql.Filter, error) {
	if !knownFunction(name) {
		return ql.Filter{}, p.errorf("unknown filter %q", name)
	}
	left, body, right, err := p.group()
	if err != nil {
		return ql.Filter{}, err
	}
	if name != "range" && (left != '(' || right != ')') {
		return ql.Filter{}, p.errorf("%s requires parentheses", name)
	}
	body = strings.TrimSpace(body)
	if name == "exact" || name == "i" {
		a := parser{text: body}
		var text string
		if a.ch() != '*' {
			lit, err := a.value(true)
			if err != nil {
				return ql.Filter{}, p.errorf("expected a value in %s()", name)
			}
			text = lit.text
		}
		prefix := a.eat("*")
		if !a.done() {
			return ql.Filter{}, p.errorf("expected one phrase or prefix in %s()", name)
		}
		if name == "exact" {
			return p.exact(scope, text, prefix), nil
		}
		return phrase(scope, text, prefix, true), nil
	}
	list := name == "in" || name == "contains_any" || name == "contains_all"
	values, err := p.arguments(body, list, list)
	if err != nil {
		return ql.Filter{}, p.errorf("%s(): %w", name, err)
	}
	if values.wildcard {
		return constant(true), nil
	}
	if values.deferred {
		return pendingMembership(scope), nil
	}
	args := values.args
	switch name {
	case "in":
		return p.equality(scope, args, true), nil
	case "contains_any", "contains_all":
		return containsTerms(scope, args, name == "contains_all")
	case "seq":
		return sequence(scope, args), nil
	case "json_array_contains_any":
		return jsonArray(scope, args), nil
	case "equals_common_case", "contains_common_case":
		return commonCase(scope, args, name == "equals_common_case")
	case "eq_string", "contains_string":
		if len(args) < 2 {
			return ql.Filter{}, p.errorf("%s expects at least two arguments", name)
		}
		for _, opt := range args[1:] {
			if name == "eq_string" && args[0] == opt || name == "contains_string" && strings.Contains(args[0], opt) {
				return constant(true), nil
			}
		}
		return constant(false), nil
	case "range", "string_range", "len_range":
		if len(args) != 2 {
			return ql.Filter{}, p.errorf("%s requires two bounds", name)
		}
		return interval(scope, name, args[0], args[1], left == '[', right == ']')
	case "ipv4_range", "ipv6_range":
		return addressRange(scope, args, name == "ipv6_range")
	}
	if len(args) != 1 {
		return ql.Filter{}, p.errorf("%s requires one argument", name)
	}
	arg := args[0]
	switch name {
	case "re":
		return matchRegexp(scope, arg)
	case "pattern_match", "pattern_match_full", "pattern_match_prefix", "pattern_match_suffix":
		return pattern(scope, name, arg)
	case "value_type":
		return scope.test(func(v string) bool { return valueType(v) == arg }), nil
	case "eq_field", "le_field", "lt_field":
		return compareField(scope, name, arg), nil
	}
	return ql.Filter{}, p.errorf("unsupported filter %q", name)
}

func scalar(raw string) (string, error) {
	a := parser{text: strings.TrimSpace(raw)}
	lit, err := a.value(true)
	if err != nil || !a.done() {
		return "", fmt.Errorf("expected a literal, quote values containing syntax characters")
	}
	return lit.text, nil
}

type argumentList struct {
	args               []string
	wildcard, deferred bool
}

// During subscription setup a lookup has been checked for syntax and
// policy, but its values will only be known at delivery. Any candidate may
// qualify. Keep static conditions in the same expression available to prune.
func pendingMembership(scope selector) ql.Filter {
	f := scope.test(func(string) bool { return false })
	f.ScanTests = nil
	f.Possible = func(ql.Row) bool { return true }
	return f
}

// Parse list syntax and subqueries separately. A string "*" returned from
// a subquery is data, never a wildcard or a second query.
func (p *parser) arguments(body string, wildcard, subquery bool) (argumentList, error) {
	if body == "" {
		return argumentList{}, nil
	}
	if subquery {
		stages, err := ql.Split(body, '|')
		if err != nil {
			return argumentList{}, err
		}
		if len(stages) > 1 {
			args, err := p.subquery(body, stages[len(stages)-1])
			return argumentList{args: args, deferred: p.env.Elapsed != nil}, err
		}
	}
	a := parser{text: body}
	var args []string
	star := false
	for !a.done() {
		if len(args) >= maxListItems {
			return argumentList{}, fmt.Errorf("list exceeds %d values", maxListItems)
		}
		if wildcard && a.eat("*") {
			star = true
		} else {
			v, err := a.value(true)
			if err != nil {
				return argumentList{}, err
			}
			if err := p.account(v.text); err != nil {
				return argumentList{}, err
			}
			args = append(args, v.text)
		}
		a.skip()
		if a.done() {
			break
		}
		if !a.eat(",") {
			return argumentList{}, fmt.Errorf("expected ',' between arguments")
		}
		a.skip()
	}
	return argumentList{args: args, wildcard: star}, nil
}

func (p *parser) account(v string) error {
	p.budget -= int64(len(v)) + 64
	if p.budget < 0 {
		return fmt.Errorf("filter argument memory limit exceeded")
	}
	return p.env.Context.Err()
}

// Validate the last stage before asking the caller to run anything. The
// pipeline compiler owns the rest of the syntax and the inherited policy.
func outputColumn(stage string) (string, error) {
	bad := fmt.Errorf("subquery must end with fields or uniq selecting a single field")
	a := parser{text: stage}
	var uniq bool
	switch {
	case a.keyword("fields"):
		a.pos += 6
	case a.keyword("keep"):
		a.pos += 4
	case a.keyword("uniq"):
		a.pos += 4
		uniq = true
	default:
		return "", bad
	}
	a.skip()
	if uniq && a.keyword("by") {
		a.pos += 2
		a.skip()
	}
	var field string
	if a.ch() == '(' {
		_, body, end, err := a.group()
		if err != nil || end != ')' {
			return "", bad
		}
		field, err = scalar(body)
		if err != nil {
			return "", bad
		}
	} else {
		v, err := a.value(true)
		if err != nil {
			return "", bad
		}
		field = v.text
	}
	a.skip()
	if uniq && a.keyword("limit") {
		a.pos += 5
		a.skip()
		if _, err := a.value(true); err != nil {
			return "", bad
		}
		a.skip()
	}
	if !a.done() || field == "" || strings.Contains(field, "*") {
		return "", bad
	}
	return field, nil
}

func (p *parser) subquery(body, last string) ([]string, error) {
	field, err := outputColumn(last)
	if err != nil {
		return nil, err
	}
	if p.lookups != nil && p.lookups.replay {
		return p.restoreLookup(body)
	}
	if p.env.Query == nil {
		return nil, fmt.Errorf("subqueries unavailable in this context")
	}
	result, err := p.env.Query(body)
	if err != nil {
		return nil, fmt.Errorf("run subquery: %w", err)
	}
	if len(result.Columns) > 1 || len(result.Columns) == 1 && result.Columns[0] != field {
		return nil, fmt.Errorf("expected one column %q from subquery", field)
	}
	seen := map[string]bool{}
	var values []string
	for i, r := range result.Rows {
		if i%256 == 0 {
			if err := p.env.Context.Err(); err != nil {
				return nil, err
			}
		}
		v := r.Fields[field]
		if seen[v] {
			continue
		}
		if len(values) >= maxListItems {
			return nil, fmt.Errorf("subquery exceeds %d distinct values", maxListItems)
		}
		if err := p.account(v); err != nil {
			return nil, err
		}
		v = strings.Clone(v)
		seen[v] = true
		values = append(values, v)
	}
	if p.lookups != nil {
		p.lookups.items = append(p.lookups.items, Lookup{Query: body, Values: values})
	}
	return values, nil
}
