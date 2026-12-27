package transform

import (
	"math"
	"slices"
	"strconv"

	"github.com/louis-co/open-vlogs/internal/ql"
)

type timeArithmetic func(int64, int64) float64

// Bind timestamp subtraction, unary operations and arithmetic with a constant
// right operand. Keep the same float64 conversion and operator order as eval,
// including division instead of multiplication by a rounded reciprocal.
// More complex expressions retain the general time evaluator.
func compileTimeArithmetic(e *expression, names []string) timeArithmetic {
	if e.op == "column" {
		switch slices.Index(names, e.text) {
		case 0:
			return func(a, b int64) float64 { return float64(a) }
		case 1:
			return func(a, b int64) float64 { return float64(b) }
		}
		return nil
	}
	if len(e.args) == 0 || len(e.args) > 2 {
		return nil
	}
	left := compileTimeArithmetic(e.args[0], names)
	if left == nil {
		return nil
	}
	if len(e.args) == 1 {
		switch e.op {
		case "floor":
			return func(a, b int64) float64 { return math.Floor(left(a, b)) }
		case "ceil":
			return func(a, b int64) float64 { return math.Ceil(left(a, b)) }
		case "round":
			return func(a, b int64) float64 { return math.Round(left(a, b)) }
		case "negate":
			return func(a, b int64) float64 { return -left(a, b) }
		}
		return nil
	}
	if e.args[1].op != "number" {
		// Convert each timestamp independently before subtraction. Computing
		// the integer duration first would change rounding beyond 2^53.
		if e.op == "-" {
			if right := compileTimeArithmetic(e.args[1], names); right != nil {
				return func(a, b int64) float64 { return left(a, b) - right(a, b) }
			}
		}
		return nil
	}
	k := e.args[1].value
	switch e.op {
	case "+":
		return func(a, b int64) float64 { return left(a, b) + k }
	case "-":
		return func(a, b int64) float64 { return left(a, b) - k }
	case "*":
		return func(a, b int64) float64 { return left(a, b) * k }
	case "/":
		return func(a, b int64) float64 { return left(a, b) / k }
	case "%":
		if k == 0 || math.Trunc(k) != k || math.Abs(k) > 1<<53 {
			return nil
		}
		divisor := int64(k)
		return func(a, b int64) float64 {
			value := left(a, b)
			if math.Abs(value) <= 1<<53 && math.Trunc(value) == value {
				// The integer remainder and both operands are exactly
				// representable. Mod retains the sign of a zero dividend
				// or an exact negative multiple.
				return math.Copysign(float64(int64(value)%divisor), value)
			}
			return math.Mod(value, k)
		}
	}
	return nil
}

// Bind only calculations whose operands are timestamp metrics or constants.
// The planner proves dest is new and the next projection only removes fields.
// Reproduce the per-row and whole-batch budgets before any ranking occurs.
func (p *parser) timeGroupMath(c calculation) func([]string) func([]ql.TimeGroup) error {
	return func(names []string) func([]ql.TimeGroup) error {
		eval := compileTimeArithmetic(c.expr, names)
		if eval == nil {
			return nil
		}
		fieldCost := ql.FieldCost(c.dest)
		return func(groups []ql.TimeGroup) error {
			remaining := p.env.MaxBytes
			for i := range groups {
				if err := p.env.Context.Err(); err != nil {
					return err
				}
				g := &groups[i]
				v := eval(g.Times[0], g.Times[1])
				g.Value = strconv.FormatFloat(v, 'f', -1, 64)
				size := g.Size + fieldCost + len(g.Value)
				remaining -= int64(size)
				if size > maxExpansion || remaining < 0 {
					return errBudget
				}
			}
			return nil
		}
	}
}
