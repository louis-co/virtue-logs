package transform

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"net/netip"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

type calculation struct {
	dest string
	expr *expression
}

type expression struct {
	op    string
	text  string
	value float64
	args  []*expression
	depth int
}

var precedence = map[string]int{
	"default": 1, "or": 2, "xor": 3, "&": 4,
	"+": 5, "-": 5, "*": 6, "/": 6, "%": 6, "^": 7,
}

var arity = map[string][2]int{
	"abs": {1, 1}, "ceil": {1, 1}, "exp": {1, 1}, "floor": {1, 1}, "ln": {1, 1},
	"max": {2, maxFields}, "min": {2, maxFields}, "now": {0, 0}, "rand": {0, 0}, "round": {1, 2},
}

func calculate(p *parser) ql.Stage {
	p.tokens = nil
	parts, err := ql.Split(p.raw, ',')
	if err != nil {
		p.fail(err)
		return ql.Stage{}
	}
	if len(parts) > maxFields {
		p.fail(errors.New("too many calculations"))
		return ql.Stage{}
	}
	var program []calculation
	tokens := 0
	for _, part := range parts {
		r := mathReader{rest: part}
		r.advance()
		expr := r.parse(1, 0)
		if r.err != nil {
			p.fail(r.err)
			return ql.Stage{}
		}
		tokens += r.tokens
		if tokens > maxTokens {
			p.fail(errors.New("math expression too large"))
			return ql.Stage{}
		}
		var name string
		if r.token == "" {
			var b strings.Builder
			expr.writeName(&b, 0)
			name = b.String()
		} else {
			alias := strings.TrimSpace(r.token + r.rest)
			p.tokens, err = tokenize(alias)
			if err != nil {
				p.fail(err)
				return ql.Stage{}
			}
			p.accept("as")
			if len(p.tokens) > 0 && strings.ContainsAny(p.tokens[0][:1], "=<>!") {
				p.fail(errors.New("invalid result name"))
			}
			name = p.field()
			p.finish()
			if p.err != nil {
				return ql.Stage{}
			}
		}
		if len(name) > 4096 {
			p.fail(errors.New("math result name too long"))
			return ql.Stage{}
		}
		p.output(name)
		if p.env.NeedsDeliveryClock != nil && expr.usesClock() {
			*p.env.NeedsDeliveryClock = true
		}
		program = append(program, calculation{name, expr})
	}
	now := float64(p.env.Now.UnixNano())
	stage := p.each(func(f fields, _ int) error {
		current := now
		if p.env.Elapsed != nil {
			current = float64(p.env.Now.Add(*p.env.Elapsed).UnixNano())
		}
		for _, stmt := range program {
			if err := p.env.Context.Err(); err != nil {
				return err
			}
			v := stmt.expr.eval(f, current, nil)
			f[stmt.dest] = strconv.FormatFloat(v, 'f', -1, 64)
			if len(f) > maxFields {
				return errBudget
			}
		}
		return nil
	})
	for _, x := range program {
		stage.Metrics = append(stage.Metrics, x.dest)
	}
	if len(program) == 1 && p.env.Elapsed == nil && program[0].dest != "_time" {
		stage.TimeMath = p.timeGroupMath(program[0])
	}
	// The ordinary stage validates a complete source batch plus the
	// destination. A sealed block has at most 8 MiB of row data, a packed
	// batch at most 6 MiB. Even with 4096 rows each adding a 4096-byte
	// field name and a 327-byte fixed-point float, both limits still hold.
	// For a smaller budget, use Apply and measure the actual rows.
	if len(program) == 1 && p.env.MaxBytes >= 32<<20 && p.env.Elapsed == nil &&
		program[0].dest != "_time" && program[0].expr.timeOnly() {
		expr := program[0].expr
		eval := func(ns int64) float64 { return expr.eval(nil, now, &ns) }
		if bound := compileTimeArithmetic(expr, []string{"_time"}); bound != nil {
			eval = func(ns int64) float64 { return bound(ns, 0) }
		}
		stage.TimeValue = func(b *store.ColumnBlock) func(int64) float64 {
			if b.CanonicalTimeRows(maxFields - 1) {
				return eval
			}
			return nil
		}
	}
	return stage
}

func (e *expression) usesClock() bool {
	if e.op == "now" {
		return true
	}
	for _, arg := range e.args {
		if arg.usesClock() {
			return true
		}
	}
	return false
}

// Constants may accompany _time. Exclude random, wall-clock and all
// other field references, including in conditional or default branches.
func (e *expression) timeOnly() bool {
	switch e.op {
	case "column":
		return e.text == "_time"
	case "rand", "now":
		return false
	}
	for _, arg := range e.args {
		if !arg.timeOnly() {
			return false
		}
	}
	return true
}

type mathReader struct {
	token, rest string
	tokens      int
	err         error
}

func (r *mathReader) advance() {
	r.token = ""
	if r.err != nil {
		return
	}
	s := strings.TrimSpace(r.rest)
	r.rest = ""
	if s == "" {
		return
	}
	r.tokens++
	if r.tokens > maxTokens {
		r.err = errors.New("too many math tokens")
		return
	}
	const punctuation = "+-*/%^&(),=<>!"
	n := 1
	if s[0] == '"' || s[0] == '\'' || s[0] == 96 {
		_, rest, ok := quotedPrefix(s)
		if !ok {
			r.err = errors.New("invalid quoted operand")
			return
		}
		n = len(s) - len(rest)
	} else if strings.IndexByte(punctuation, s[0]) < 0 {
		n = strings.IndexAny(s, punctuation+" \t\n\r\"'\x60")
		if n < 0 {
			n = len(s)
		}
	}
	r.token, r.rest = s[:n], s[n:]
}

func (r *mathReader) makeExpr(op string, args ...*expression) *expression {
	e := &expression{op: op, args: args, depth: 1}
	for _, arg := range args {
		e.depth = max(e.depth, arg.depth+1)
	}
	if e.depth > 128 {
		r.err = errors.New("math expression too deep")
	}
	return e
}

// Precedence climbing with a strictly higher right-hand priority makes all
// binary operators left-associative, including exponentiation in LogsQL.
func (r *mathReader) parse(minPriority, depth int) *expression {
	if depth > 128 {
		r.err = errors.New("math expression too deep")
		return &expression{}
	}
	left := r.operand(depth)
	for r.err == nil {
		op := strings.ToLower(r.token)
		priority := precedence[op]
		if priority < minPriority {
			break
		}
		r.advance()
		right := r.parse(priority+1, depth+1)
		left = r.makeExpr(op, left, right)
	}
	return left
}

func (r *mathReader) operand(depth int) *expression {
	token := r.token
	r.advance()
	switch token {
	case "", ")", ",", "*", "/", "%", "^", "&", "=", "!", "<", ">":
		r.err = fmt.Errorf("expected math operand, got %q", token)
		return &expression{}
	case "(":
		e := r.parse(1, depth+1)
		if r.err == nil && r.token != ")" {
			r.err = errors.New("missing ')' in math expression")
		}
		r.advance()
		return e
	case "-", "+":
		e := r.parse(8, depth+1)
		if token == "-" {
			return r.makeExpr("negate", e)
		}
		return e
	}
	op := strings.ToLower(token)
	if limits, ok := arity[op]; ok {
		if r.token != "(" {
			r.err = fmt.Errorf("expected '(' after %s", op)
			return &expression{}
		}
		r.advance()
		var args []*expression
		if r.token != ")" {
			for {
				args = append(args, r.parse(1, depth+1))
				if r.err != nil || r.token != "," {
					break
				}
				r.advance()
			}
		}
		if r.err == nil {
			if r.token != ")" {
				r.err = fmt.Errorf("expected ')' after %s arguments", op)
			} else if len(args) < limits[0] || len(args) > limits[1] {
				r.err = fmt.Errorf("invalid argument count for %s: %d", op, len(args))
			}
		}
		r.advance()
		return r.makeExpr(op, args...)
	}
	name, err := ql.Unquote(token)
	if err != nil {
		r.err = err
		return &expression{}
	}
	if len(name) > 4096 {
		r.err = errors.New("math operand too long")
		return &expression{}
	}
	if name == "" {
		name = "_msg"
	}
	if name[0] >= '0' && name[0] <= '9' || name[0] == '-' || name[0] == '+' || strings.EqualFold(name, "inf") || strings.EqualFold(name, "nan") {
		n := numeric(name)
		if math.IsNaN(n) && !strings.EqualFold(name, "nan") {
			r.err = fmt.Errorf("invalid numeric literal %q", name)
		}
		if name != token {
			token = strconv.Quote(name)
		}
		return &expression{op: "number", value: n, text: token, depth: 1}
	}
	return &expression{op: "column", text: name, depth: 1}
}

func numeric(s string) float64 {
	if len(s) > 4096 {
		return math.NaN()
	}
	// RFC3339 values cannot also be decimal or composite quantities.
	// Avoid constructing several strconv errors per timestamp operand.
	if len(s) >= 10 && s[4] == '-' {
		if ts, err := time.Parse(time.RFC3339Nano, s); err == nil {
			return float64(ts.UnixNano())
		}
	}
	// Match decimal operands by adding the scaled fractional digits to the
	// integral part in a single rounding step. Rounding once matters for
	// later subtraction or round(value, nearest) at a halfway point.
	if strings.Contains(s, ".") && len(s) <= 39 {
		digits := s
		sign := 1.0
		if s[0] == '-' || s[0] == '+' {
			if s[0] == '-' {
				sign = -1
			}
			digits = s[1:]
		}
		whole, frac, _ := strings.Cut(digits, ".")
		if len(frac) > 0 && len(frac) <= 18 {
			i, err1 := strconv.ParseUint(whole, 10, 64)
			d, err2 := strconv.ParseUint(frac, 10, 64)
			if err1 == nil && err2 == nil {
				return sign * math.FMA(float64(d), math.Pow10(-len(frac)), float64(i))
			}
		}
	}
	if n, ok := ql.Number(s); ok {
		return n
	}
	if len(s) > 2 && s[0] == '0' && strings.IndexByte("xXoObB", s[1]) >= 0 {
		if n, err := strconv.ParseUint(s, 0, 64); err == nil {
			return float64(n)
		}
	}
	if strings.Contains(s, ".") {
		if ip, err := netip.ParseAddr(s); err == nil && ip.Is4() {
			a := ip.As4()
			return float64(binary.BigEndian.Uint32(a[:]))
		}
	}
	return math.NaN()
}

func (e *expression) writeName(b *strings.Builder, minPriority int) {
	switch e.op {
	case "number":
		b.WriteString(e.text)
	case "column":
		_, reserved := arity[strings.ToLower(e.text)]
		if reserved || strings.IndexFunc(e.text, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_' }) >= 0 {
			b.WriteString(strconv.Quote(e.text))
		} else {
			b.WriteString(e.text)
		}
	case "negate":
		b.WriteByte('-')
		e.args[0].writeName(b, 8)
	default:
		if priority, ok := precedence[e.op]; ok {
			if priority < minPriority {
				b.WriteByte('(')
			}
			e.args[0].writeName(b, priority)
			b.WriteByte(' ')
			b.WriteString(e.op)
			b.WriteByte(' ')
			e.args[1].writeName(b, priority+1)
			if priority < minPriority {
				b.WriteByte(')')
			}
			return
		}
		b.WriteString(e.op)
		b.WriteByte('(')
		for i, arg := range e.args {
			if i != 0 {
				b.WriteString(", ")
			}
			arg.writeName(b, 0)
		}
		b.WriteByte(')')
	}
}

func (e *expression) eval(f fields, now float64, timestamp *int64) float64 {
	switch e.op {
	case "number":
		return e.value
	case "column":
		if timestamp != nil {
			// timeOnly established that every column in this expression
			// is _time. Match the float64 conversion in numeric exactly.
			return float64(*timestamp)
		}
		return numeric(f[e.text])
	case "now":
		return now
	case "rand":
		return rand.Float64()
	}
	a := e.args[0].eval(f, now, timestamp)
	switch e.op {
	case "negate":
		return -a
	case "abs":
		return math.Abs(a)
	case "ceil":
		return math.Ceil(a)
	case "floor":
		return math.Floor(a)
	case "exp":
		return math.Exp(a)
	case "ln":
		return math.Log(a)
	case "min", "max":
		for _, arg := range e.args[1:] {
			b := arg.eval(f, now, timestamp)
			if math.IsNaN(a) || e.op == "min" && b < a || e.op == "max" && b > a {
				a = b
			}
		}
		return a
	case "round":
		if len(e.args) == 1 {
			return math.Round(a)
		}
		return roundNearest(a, e.args[1].eval(f, now, timestamp))
	case "default":
		if math.IsNaN(a) {
			return e.args[1].eval(f, now, timestamp)
		}
		return a
	}
	b := e.args[1].eval(f, now, timestamp)
	switch e.op {
	case "+":
		return a + b
	case "-":
		return a - b
	case "*":
		return a * b
	case "/":
		return a / b
	case "%":
		return math.Mod(a, b)
	case "^":
		return math.Pow(a, b)
	case "&", "or", "xor":
		if math.IsNaN(a) || math.IsNaN(b) {
			return math.NaN()
		}
		x, y := uint64(max(a, 0)), uint64(max(b, 0))
		if e.op == "&" {
			return float64(x & y)
		}
		if e.op == "or" {
			return float64(x | y)
		}
		return float64(x ^ y)
	}
	return math.NaN()
}

// Round to a multiple by removing the remainder after shifting half a step.
// Normalize tiny floating-point residue to the precision of that step.
func roundNearest(value, step float64) float64 {
	step = math.Abs(step)
	if step == 0 || math.IsNaN(step) || math.IsInf(step, 0) || math.IsInf(value, 0) {
		return math.NaN()
	}
	x := math.Abs(value) + step/2
	v := x - math.Mod(x, step)
	if v == 0 {
		return 0
	}
	if step != math.Trunc(step) {
		_, fraction, _ := strings.Cut(strconv.FormatFloat(step, 'f', -1, 64), ".")
		scale := math.Pow10(len(fraction))
		if scaled := v * scale; !math.IsInf(scaled, 0) && scaled < 1<<53 {
			v = math.Round(scaled) / scale
		}
	}
	return math.Copysign(v, value)
}
