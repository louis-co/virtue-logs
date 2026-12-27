package translate

import (
	"regexp"
	"slices"
	"strings"
)

type pipeline struct {
	head   []string
	pipes  []string
	unwrap string
	parsed bool
}

func (q *pipeline) filter(expr string) {
	if len(q.pipes) == 0 {
		q.head = append(q.head, expr)
	} else {
		q.pipes = append(q.pipes, "filter "+expr)
	}
}
func (q *pipeline) render() string {
	s := strings.Join(q.head, " ")
	if len(q.pipes) > 0 {
		s += " | " + strings.Join(q.pipes, " | ")
	}
	return s
}
func (p *parser) logql() string {
	if p.is("{") {
		q := p.stream()
		if q.unwrap != "" {
			p.fail("unwrap needs a range aggregation")
		}
		return q.render()
	}
	q := p.metric()
	if p.is("*") || p.is("/") || p.is("+") || p.is("-") || p.is("%") {
		items := []string{"value"}
		for p.is("*") || p.is("/") || p.is("+") || p.is("-") || p.is("%") {
			op := p.next().text
			items = append(items, op, p.number())
		}
		q += " | math " + strings.Join(items, " ") + " as value"
	}
	if p.is(">") || p.is(">=") || p.is("<") || p.is("<=") || p.is("==") || p.is("!=") {
		op := p.next().text
		if op == "==" {
			op = "="
		}
		q += " | filter " + p.bound("value", op)
	}
	return q
}

func (p *parser) label() string {
	name := p.identifier()
	if !labelName.MatchString(name) {
		p.fail("expected a Loki label name")
	}
	if name == "__error__" || name == "__error_details__" {
		p.fail("Loki parser-error labels have no direct LogsQL equivalent")
	}
	switch name {
	case "_stream", "_stream_id", "_time", "_msg":
		p.fail("Loki label %q conflicts with a built-in LogsQL field", name)
	}
	return name
}

func (p *parser) selector() string {
	p.need("{")
	var parts []string
	restrictive := false
	for {
		label := p.label()
		op := p.next()
		if op.kind != 'p' {
			p.failAt(op.pos, "expected a stream matcher")
		}
		v := p.literal()
		var matchesEmpty bool
		switch op.text {
		case "=":
			matchesEmpty = v == ""
		case "!=":
			matchesEmpty = v != ""
		case "=~", "!~":
			re := p.exprRegex("^(?:" + v + ")$")
			matchesEmpty = re.MatchString("") != (op.text == "!~")
		default:
			p.failAt(op.pos, "expected =, !=, =~ or !~")
		}
		restrictive = restrictive || !matchesEmpty
		parts = append(parts, label+op.text+quote(v))
		if !p.take(",") {
			break
		}
	}
	p.need("}")
	if !restrictive {
		p.fail("a stream selector needs a matcher excluding the empty value")
	}
	p.warn("The selector matches stream labels. Check that these labels were configured as stream fields at ingestion.")
	return "{" + strings.Join(parts, ", ") + "}"
}

func (p *parser) stream() pipeline {
	q := pipeline{head: []string{p.selector()}}
	for !p.end() && !p.is(")") && !p.is("[") {
		if q.unwrap != "" {
			// The numeric validity filter already excludes failed conversions.
			// Other Loki error labels require information LogsQL doesn't retain.
			if !p.take("|") || !p.take("__error__") || !(p.take("=") || p.take("==")) || p.literal() != "" || !p.is("[") {
				p.fail("only an empty __error__ check is supported after unwrap")
			}
			p.warn("Mapped the post-unwrap error check to numeric validity. Errors from earlier parser stages are not tracked independently.")
			continue
		}
		if p.is("|=") || p.is("!=") || p.is("|~") || p.is("!~") || p.is("|>") || p.is("!>") {
			op := p.next().text
			var terms []string
			for {
				pattern := p.literal()
				switch op[1] {
				case '=':
					pattern = regexp.QuoteMeta(pattern)
				case '>':
					chunks := strings.Split(pattern, "<_>")
					for i, s := range chunks {
						chunks[i] = regexp.QuoteMeta(s)
					}
					pattern = "(?s)^" + strings.Join(chunks, ".*") + "$"
				case '~':
					pattern = "(?s)" + pattern
				}
				p.exprRegex(pattern)
				terms = append(terms, "_msg:~"+quote(pattern))
				if !p.take("or") {
					break
				}
			}
			expr := strings.Join(terms, " OR ")
			if len(terms) > 1 {
				expr = "(" + expr + ")"
			}
			if op[0] == '!' {
				expr = "NOT (" + expr + ")"
			}
			q.filter(expr)
			continue
		}
		p.need("|")
		// 'json' and 'logfmt' are legal label names in a comparison.
		if p.peek().kind == 'i' && isComparison(p.tokens[p.index+1].text) {
			q.filter(p.condition())
			continue
		}
		var step string
		switch {
		case p.is("json") || p.is("logfmt"):
			kind := strings.ToLower(p.next().text)
			step = p.unpack(kind)
			q.parsed = true
		case p.take("unpack"):
			step = `unpack_json | format if (_entry:*) "<_entry>" as _msg | delete _entry`
			q.parsed = true
		case p.take("regexp"):
			pattern := p.literal()
			re := p.exprRegex(pattern)
			if !slices.ContainsFunc(re.SubexpNames(), func(s string) bool { return s != "" }) {
				p.fail("regexp needs at least one named capture")
			}
			step = "extract_regexp " + quote(pattern)
			q.parsed = true
		case p.take("pattern"):
			pattern := p.literal()
			captures := capture.FindAllStringSubmatchIndex(pattern, -1)
			found, last := false, -1
			for _, m := range captures {
				if last == m[0] {
					p.fail("adjacent pattern captures require a delimiter")
				}
				if pattern[m[2]:m[3]] != "_" {
					found = true
				}
				last = m[1]
			}
			if !found || strings.Contains(capture.ReplaceAllString(pattern, ""), "<") {
				p.fail("unsupported pattern, use distinct named captures and <_>")
			}
			step = "extract " + quote(pattern)
			q.parsed = true
			p.warn("Verify pattern anchoring and quoted captures. LogsQL extract can start at a later literal.")
		case p.take("line_format"):
			step = "format " + quote(p.template()) + " as _msg"
		case p.take("label_format"):
			var stages []string
			for {
				name := field(p.label())
				p.need("=")
				if p.peek().kind == 's' {
					stages = append(stages, "format "+quote(p.template())+" as "+name)
				} else {
					stages = append(stages, "rename "+field(p.label())+" as "+name)
				}
				if !p.take(",") {
					break
				}
			}
			step = strings.Join(stages, " | ")
		case p.is("drop") || p.is("keep"):
			keep := p.take("keep")
			if !keep {
				p.need("drop")
			}
			var names []string
			for {
				label := p.label()
				if p.is("=") || p.is("!=") || p.is("=~") || p.is("!~") {
					if keep || len(names) > 0 {
						p.fail("conditional keep or mixed drop needs a manual projection")
					}
					p.index--
					test := p.comparison()
					step = "format if (" + test + `) "" as ` + field(label)
					p.warn("Conditional drop sets the field to an empty string.")
					break
				}
				names = append(names, label)
				if !p.take(",") {
					break
				}
			}
			if step == "" {
				if keep {
					step = "fields _time, _msg, _stream, " + fields(names)
				} else {
					step = "delete " + fields(names)
				}
			}
			p.warn("Label projection changes visible fields and retains the stored stream identity.")
		case p.take("unwrap"):
			name := p.label()
			if p.take("(") {
				unit := name
				name = p.label()
				p.need(")")
				switch unit {
				case "duration", "duration_seconds":
					q.pipes = append(q.pipes, "math "+field(name)+" / 1s as "+field(name))
				case "bytes":
					q.pipes = append(q.pipes, "math "+field(name)+" + 0 as "+field(name))
				default:
					p.fail("unsupported unwrap conversion %q", unit)
				}
			}
			q.unwrap = field(name)
			q.filter(q.unwrap + ":range[-Inf,Inf]")
			p.warn("Skipped missing and nonnumeric unwrap results. Verify units and parser errors before migrating an alert.")
			continue
		default:
			q.filter(p.condition())
			continue
		}
		q.pipes = append(q.pipes, step)
	}
	if q.parsed {
		p.warn("Parsers read _msg and can overwrite fields. JSON paths use dots and parser errors do not produce Loki __error__ labels.")
	}
	return q
}
func isComparison(s string) bool {
	switch s {
	case "=", "!=", "==", "=~", "~=", "!~", "<", ">", "<=", ">=":
		return true
	}
	return false
}

func (p *parser) unpack(kind string) string {
	pipe := "unpack_" + kind
	if p.peek().kind != 'i' {
		return pipe
	}
	var selected, moves []string
	for {
		dst := p.label()
		src := dst
		if p.take("=") {
			src = p.literal()
			if !validName.MatchString(src) || strings.Contains(src, "..") || strings.HasSuffix(src, ".") {
				p.fail("only simple dotted parser paths are supported")
			}
		}
		selected = append(selected, field(src))
		if src != dst {
			moves = append(moves, field(src)+" as "+field(dst))
		}
		if !p.take(",") {
			break
		}
	}
	pipe += " fields (" + strings.Join(selected, ", ") + ")"
	if len(moves) > 0 {
		pipe += " | rename " + strings.Join(moves, ", ")
	}
	return pipe
}

var (
	capture        = regexp.MustCompile(`<([a-zA-Z_][a-zA-Z_0-9]*)>`)
	simpleTemplate = regexp.MustCompile(`\{\{\s*(?:\.([A-Za-z_][A-Za-z_0-9]*)|(__line__))\s*\}\}`)
)

func (p *parser) template() string {
	s := p.literal()
	if strings.Contains(s, "<") {
		p.fail("format literals with '<' require manual escaping")
	}
	s = simpleTemplate.ReplaceAllStringFunc(s, func(expr string) string {
		m := simpleTemplate.FindStringSubmatch(expr)
		if m[2] != "" {
			return "<_msg>"
		}
		return "<" + m[1] + ">"
	})
	if strings.Contains(s, "{{") || strings.Contains(s, "}}") {
		p.fail("only {{.field}} and {{__line__}} templates are supported")
	}
	return s
}
