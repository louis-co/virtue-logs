package translate

import (
	"net/netip"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/ql"
)

func (p *parser) sourceName(s string) string {
	if p.language == "sql" {
		if dst, ok := p.aliases[s]; ok {
			return dst
		}
		switch strings.ToLower(s) {
		case "message":
			p.warn("Mapped SQL message to _msg. Use _msg explicitly if both fields exist.")
			return "_msg"
		case "timestamp", "@timestamp":
			p.warn("Mapped the SQL event timestamp to _time.")
			return "_time"
		}
	}
	return s
}

func (p *parser) condition() string {
	if p.language == "logql" {
		return p.labelCondition()
	}
	terms := []string{p.andCondition()}
	for p.take("or") {
		terms = append(terms, p.andCondition())
	}
	if len(terms) == 1 {
		return terms[0]
	}
	return "(" + strings.Join(terms, " OR ") + ")"
}

// Loki evaluates label predicates in input order, including implicit ANDs.
// Parenthesize each run when the operator changes to keep that ordering.
func (p *parser) labelCondition() string {
	var op string
	var terms []string
	switches := 0
	for {
		var term string
		if p.take("(") {
			term = p.labelCondition()
			p.need(")")
		} else {
			term = p.comparison()
		}
		terms = append(terms, term)
		next := " AND "
		switch {
		case p.take("or"):
			next = " OR "
		case p.take("and"), p.take(","), p.is("("):
		case p.peek().kind == 'i' && isComparison(p.tokens[p.index+1].text):
		default:
			if len(terms) == 1 {
				return terms[0]
			}
			return "(" + strings.Join(terms, op) + ")"
		}
		if op != "" && op != next {
			switches++
			if switches > maxDepth {
				p.fail("too many changes of logical operator")
			}
			terms = []string{"(" + strings.Join(terms, op) + ")"}
		}
		op = next
	}
}

func (p *parser) andCondition() string {
	var terms []string
	for {
		negate := p.take("not")
		var term string
		if p.take("(") {
			term = p.condition()
			p.need(")")
		} else {
			term = p.comparison()
		}
		if negate {
			p.warn("NOT uses two-valued logic. Missing fields can differ from SQL NULLs.")
			term = "NOT (" + term + ")"
		}
		terms = append(terms, term)
		if !p.take("and") {
			break
		}
	}
	return strings.Join(terms, " AND ")
}
func (p *parser) conditionField() string {
	if p.aggregates != nil && p.peek().kind == 'i' && p.tokens[p.index+1].text == "(" {
		key := p.sqlAggregate()
		if name, ok := p.aggregates[key]; ok {
			return name
		}
		p.fail("aggregate must also be selected")
	}
	name := p.sourceName(p.identifier())
	if len(p.aggregates) > 0 && p.aliases[name] == "" {
		p.fail("field %q is not grouped or aggregated", name)
	}
	if name == "__error__" || name == "__error_details__" {
		p.fail("Loki parser-error labels have no direct LogsQL equivalent")
	}
	return name
}

func (p *parser) timeOperator() bool {
	if p.is("not") {
		return strings.EqualFold(p.tokens[p.index+1].text, "between")
	}
	switch strings.ToLower(p.peek().text) {
	case "between", "=", "==", "!=", "<>", "<", ">", "<=", ">=":
		return true
	}
	return false
}

func (p *parser) comparison() string {
	name := p.conditionField()
	switch name {
	case "_stream", "_stream_id":
		p.fail("use a stream selector to restrict stored streams")
	case "_time":
		if p.language != "sql" || !p.timeOperator() {
			p.fail("use a timestamp comparison or BETWEEN for the event time")
		}
	}
	f := field(name)
	if p.language == "sql" {
		if p.take("is") {
			not := p.take("not")
			p.need("null")
			p.warn("LogsQL treats missing and empty values alike for this NULL test.")
			if not {
				return f + ":*"
			}
			return f + `:""`
		}
		not := p.take("not")
		switch {
		case p.take("in"):
			p.need("(")
			var values []string
			if p.is("select") {
				sub, cols := p.sqlSelect(false)
				if len(cols) != 1 || cols[0] == "*" {
					p.fail("IN subqueries must select exactly one column")
				}
				values = append(values, sub)
			} else {
				for {
					v, _ := p.value()
					values = append(values, quote(v))
					if !p.take(",") {
						break
					}
				}
			}
			p.need(")")
			return p.exclude(f, f+":in("+strings.Join(values, ", ")+")", not)
		case p.take("between"):
			lo := p.bound(name, ">=")
			p.need("and")
			hi := p.bound(name, "<=")
			return p.exclude(f, "("+lo+" AND "+hi+")", not)
		case p.is("like") || p.is("ilike"):
			insensitive := p.take("ilike")
			if !insensitive {
				p.need("like")
			}
			pattern := p.literal()
			var b strings.Builder
			if insensitive {
				b.WriteString("(?is)^")
			} else {
				b.WriteString("(?s)^")
			}
			escape := false
			for _, r := range pattern {
				if escape {
					b.WriteString(regexp.QuoteMeta(string(r)))
					escape = false
					continue
				}
				switch r {
				case '%':
					b.WriteString(".*")
				case '_':
					b.WriteByte('.')
				case '\\':
					escape = true
				default:
					b.WriteString(regexp.QuoteMeta(string(r)))
				}
			}
			if escape {
				p.fail("trailing LIKE escape")
			}
			b.WriteByte('$')
			p.exprRegex(b.String())
			match := f + ":~" + quote(b.String())
			if not {
				return p.exclude(f, match, true)
			}
			return "(" + f + ":* AND " + match + ")"
		case p.take("regexp") || p.take("rlike"):
			v := p.literal()
			p.exprRegex(v)
			return p.exclude(f, f+":~"+quote(v), not)
		case not:
			p.fail("expected IN, BETWEEN, LIKE or REGEXP after NOT")
		}
	}
	op := p.next()
	if op.kind != 'p' {
		p.failAt(op.pos, "expected a comparison operator")
	}
	switch op.text {
	case "=", "==", "!=", "<>", "<", "<=", ">", ">=":
		if p.language == "logql" && p.take("ip") {
			if op.text != "=" && op.text != "!=" && op.text != "==" {
				p.fail("ip() requires equality or inequality")
			}
			return p.ip(f, op.text == "!=")
		}
		return p.bound(name, op.text)
	case "=~", "~=", "!~", "~":
		v := p.literal()
		if p.language == "logql" {
			v = "^(?:" + v + ")$"
		}
		p.exprRegex(v)
		return p.exclude(f, f+":~"+quote(v), op.text == "!~")
	default:
		p.failAt(op.pos, "unsupported comparison")
	}
	return ""
}

func (p *parser) exclude(f, expr string, negative bool) string {
	if !negative {
		return expr
	}
	// Every row has an event time. The special _time filter takes a range,
	// and cannot use the nonempty field test accepted for ordinary fields.
	if p.language == "sql" && f != "_time" {
		p.warn("Negative comparisons exclude missing and empty fields to approximate SQL NULL handling.")
		return "(" + f + ":* AND NOT (" + expr + "))"
	}
	return "NOT (" + expr + ")"
}

func (p *parser) value() (string, bool) {
	if p.peek().kind == 's' {
		return p.literal(), true
	}
	if p.language == "sql" && p.peek().kind == 'q' {
		p.warn("Treated double-quoted values as strings. Use single quotes to remove SQL dialect ambiguity.")
		return p.next().text, true
	}
	if p.is("true") || p.is("false") {
		return strings.ToLower(p.next().text), true
	}
	sign := ""
	if p.take("-") {
		sign = "-"
	}
	if p.peek().kind == 'n' {
		if p.language == "logql" {
			t := p.next()
			if _, ok := ql.Number(t.text); !ok {
				p.failAt(t.pos, "invalid numeric quantity")
			}
			return sign + t.text, false
		}
		return sign + p.number(), false
	}
	p.fail("expected a number or quoted literal, column comparisons and SQL expressions are unsupported here")
	return "", false
}
func (p *parser) bound(name, op string) string {
	f := field(name)
	if name == "_time" && p.language == "sql" {
		return p.timeComparison(op)
	}
	v, isString := p.value()
	switch op {
	case "=", "==", "!=", "<>":
		if !isString {
			p.warn("Exact equality compares stored text. Numerically equivalent spellings or units may differ.")
		}
		if v == "" && p.language == "sql" {
			p.warn("Empty strings can match missing log fields.")
		}
		return p.exclude(f, f+":="+quote(v), op == "!=" || op == "<>")
	}
	if isString {
		if p.language == "logql" {
			p.fail("ordered label comparisons need a numeric quantity")
		}
		p.warn("An ordered string comparison can use numeric ordering when the text is numeric.")
		v = quote(v)
	}
	return f + ":" + op + v
}

func (p *parser) ip(f string, negative bool) string {
	p.need("(")
	raw := p.literal()
	p.need(")")
	family := "ipv4_range"
	var values []string
	if prefix, err := netip.ParsePrefix(raw); err == nil {
		if prefix.Addr().Is6() {
			family = "ipv6_range"
		}
		values = []string{quote(prefix.String())}
	} else {
		parts := strings.Split(raw, "-")
		if len(parts) > 2 {
			p.fail("invalid IP range")
		}
		var prev netip.Addr
		for _, s := range parts {
			addr, err := netip.ParseAddr(s)
			if err != nil || addr.Zone() != "" || prev.IsValid() && (prev.BitLen() != addr.BitLen() || prev.Compare(addr) > 0) {
				p.fail("invalid IP address or range")
			}
			prev = addr
			if addr.Is6() {
				family = "ipv6_range"
			}
			values = append(values, quote(addr.String()))
		}
	}
	return p.exclude(f, f+":"+family+"("+strings.Join(values, ", ")+")", negative)
}

var sqlUnits = map[string]string{
	"nanosecond": "ns", "microsecond": "us", "millisecond": "ms", "second": "s",
	"minute": "m", "hour": "h", "day": "d", "week": "w",
}

func (p *parser) interval(s string) string {
	parts := strings.Fields(s)
	if len(parts) == 2 {
		unit, ok := sqlUnits[strings.TrimSuffix(strings.ToLower(parts[1]), "s")]
		if !ok || !decimal.MatchString(parts[0]) {
			p.fail("unsupported interval %q", s)
		}
		s = parts[0] + unit
	}
	if !durationToken.MatchString(s) {
		p.fail("expected a fixed duration such as 5m")
	}
	d, err := ql.Duration(s)
	if err != nil || d <= 0 {
		p.fail("duration must be positive and finite")
	}
	return s
}

var durationToken = regexp.MustCompile(`^(?:[0-9]+(?:\.[0-9]+)?(?:ns|us|ms|s|m|h|d|w|y))+$`)

func (p *parser) sqlInterval() string {
	p.take("interval")
	if p.peek().kind == 's' {
		v := p.literal()
		if decimal.MatchString(v) && p.peek().kind == 'i' {
			v += " " + p.identifier()
		}
		return p.interval(v)
	}
	if p.peek().kind != 'n' {
		p.fail("expected an interval")
	}
	v := p.next().text
	if decimal.MatchString(v) {
		v += " " + p.identifier()
	}
	return p.interval(v)
}
func (p *parser) timeComparison(op string) string {
	var value string
	if p.is("now") || p.is("current_timestamp") {
		if p.take("now") {
			p.need("(")
			p.need(")")
		} else {
			p.next()
			if p.take("(") {
				p.need(")")
			}
		}
		value = "now"
		if p.take("-") {
			value += "-" + p.sqlInterval()
		}
	} else {
		p.take("timestamp")
		raw := p.literal()
		ts, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			for _, layout := range []string{"2006-01-02 15:04:05", "2006-01-02T15:04:05", "2006-01-02"} {
				ts, err = time.Parse(layout, raw)
				if err == nil {
					p.warn("Interpreted timestamps without an explicit offset as UTC.")
					break
				}
			}
		}
		if err != nil || !time.Unix(0, ts.UnixNano()).Equal(ts) {
			p.fail("expected a timestamp with a supported date and timezone")
		}
		value = ts.UTC().Format("2006-01-02T15:04:05.000000000Z")
	}
	switch op {
	case "=", "==":
		return "_time:" + value
	case "!=", "<>":
		return "NOT (_time:" + value + ")"
	default:
		return "_time:" + op + value
	}
}

func (p *parser) probability() string {
	s := p.number()
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || v < 0 || v > 1 {
		p.fail("quantile must be between 0 and 1")
	}
	// LogsQL requires a leading digit and does not accept an exponent here.
	return strconv.FormatFloat(v, 'f', -1, 64)
}
