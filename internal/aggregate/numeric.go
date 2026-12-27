package aggregate

import (
	"cmp"
	"math"
	"slices"
	"strings"

	"github.com/louis-co/open-vlogs/internal/ql"
)

// The text parser used for whole-column totals and histogram accepts Inf
// (including a sign and case variants) only as a complete, unpadded token.
func textNumber(s string) (float64, bool) {
	n, ok := ql.Number(s)
	return n, ok && (!math.IsInf(n, 0) || len(s) <= 4 && strings.TrimSpace(s) == s)
}

// Text stddev and row-at-a-time totals use fixed-point decimal samples.
// A computed float, in contrast, has already passed through math.
func decimalSample(s string) (float64, bool) {
	if !decimalSyntax(s) {
		return 0, false
	}
	return ql.Number(s)
}

func decimalSyntax(s string) bool {
	s, _ = strings.CutPrefix(s, "-")
	if len(s) == 0 || len(s) > 1 && s[0] == '0' && s[1] != '.' {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if c >= '0' && c <= '9' || c == '_' || c == '.' && i != 0 && i+1 != len(s) {
			continue
		}
		return false
	}
	return true
}

type numericSum struct {
	n                        uint64
	sum                      float64
	name, first              string
	byName                   map[string]int
	position                 uint32
	varied, computed, prefix bool
}

// Named sums and rates read the same source columns, in order of first
// use unless a projection established their order earlier.
func (r *run) orderSumInputs(input []string) {
	r.sourceOrder = make(map[string]uint32, len(input))
	for i, name := range input {
		if _, ok := r.sourceOrder[name]; !ok {
			r.sourceOrder[name] = uint32(i)
		}
	}
}

// Math outputs are appended in pipeline order. When the caller only
// supplies type information, keep the selector order among those outputs.
func (r *run) sumPosition(m *metric, index int, name string) uint32 {
	if r.env.FloatColumns[name] {
		if i := slices.Index(r.env.Columns, name); i >= 0 {
			return uint32(i)
		}
	} else if pos, ok := r.sourceOrder[name]; ok && !m.fields[index].prefix && m.kind != "avg" {
		return pos
	}
	return uint32(index)
}

// Prefixes expand to independent column totals. Keep the name owned and
// charge the retained backing array, including capacity between expansions.
func (a *accumulator) sumPart(r *run, m *metric, index int, name string) (*numericSum, error) {
	if r.name != "stats" || len(m.fields) == 1 && !m.fields[0].prefix {
		return &a.numericSum, nil
	}
	if a.parts == nil {
		if err := r.reserve(64 * int64(len(m.fields))); err != nil {
			return nil, err
		}
		a.parts = make([]numericSum, len(m.fields))
		for i, f := range m.fields {
			a.parts[i] = numericSum{name: f.name, position: r.sumPosition(m, i, f.name), computed: r.env.FloatColumns[f.name]}
		}
	}
	if !m.fields[index].prefix {
		return &a.parts[index], nil
	}
	if part, ok := a.parts[index].byName[name]; ok {
		return &a.parts[part], nil
	}
	if err := r.reserve(80 + int64(len(name))); err != nil {
		return nil, err
	}
	if a.parts[index].byName == nil {
		a.parts[index].byName = make(map[string]int)
	}
	name = strings.Clone(name)
	a.parts[index].byName[name] = len(a.parts)
	if len(a.parts) == cap(a.parts) {
		if err := r.reserve(64 * int64(cap(a.parts))); err != nil {
			return nil, err
		}
		parts := make([]numericSum, len(a.parts), 2*cap(a.parts))
		copy(parts, a.parts)
		a.parts = parts
	}
	a.parts = append(a.parts, numericSum{name: name, position: r.sumPosition(m, index, name), computed: r.env.FloatColumns[name], prefix: true})
	return &a.parts[len(a.parts)-1], nil
}

func (a *accumulator) addNumber(r *run, m *metric, index int, name, s string) error {
	computed := r.env.FloatColumns[name]
	var v float64
	var ok bool
	switch {
	case r.name != "stats" || !computed && (m.kind == "stddev" || r.perRow()):
		v, ok = decimalSample(s)
	case computed && s == "NaN":
		// Whole float columns count NaN as zero for sum and avg. If a later
		// group switches this stream to rows, those observations must disappear.
		if m.kind != "stddev" && !r.perRow() && !r.excluded {
			return r.deferSample(a, m, index, name, s, 0)
		}
		return nil
	default:
		v, ok = textNumber(s)
		if ok && !computed && !decimalSyntax(s) {
			return r.deferSample(a, m, index, name, s, v)
		}
	}
	if !ok || r.excluded {
		return nil
	}
	if m.kind == "stddev" {
		// Welford's recurrence avoids subtracting nearly equal moments.
		a.n++
		delta := v - a.mean
		a.mean += delta / float64(a.n)
		a.m2 += delta * (v - a.mean)
		return nil
	}
	dst, err := a.sumPart(r, m, index, name)
	if err != nil {
		return err
	}
	if dst.prefix && !dst.computed && !dst.varied {
		if dst.n == 0 {
			if err := r.reserve(int64(len(s))); err != nil {
				return err
			}
			dst.first = strings.Clone(s)
		} else if s != dst.first {
			dst.varied = true
		}
	}
	dst.n++
	dst.sum += v
	if dst != &a.numericSum && len(r.keys) > 0 {
		// We may not discover that a stream has multiple groups until
		// a later batch. Accumulate the row alternative from the start.
		if len(r.rowTerms) == cap(r.rowTerms) {
			n := max(4, cap(r.rowTerms)*2)
			if err := r.reserve(40 * int64(n-cap(r.rowTerms))); err != nil {
				return err
			}
			terms := make([]reductionTerm, len(r.rowTerms), n)
			copy(terms, r.rowTerms)
			r.rowTerms = terms
		}
		r.rowTerms = append(r.rowTerms, reductionTerm{dst.name, dst.position, v, computed})
	}
	return nil
}

// Whole columns enter Welford's recurrence in selector order. Interleaving
// fields can change the last digit of the result.
func (a *accumulator) addDeviationColumns(r *run, m *metric, rows []ql.Row) error {
	for i, f := range m.fields {
		for j, row := range rows {
			if j%128 == 0 && r.env.Context.Err() != nil {
				return r.env.Context.Err()
			}
			if err := a.addNumber(r, m, i, f.name, row.Fields[f.name]); err != nil {
				return err
			}
		}
	}
	return nil
}

type reductionTerm struct {
	name     string
	index    uint32
	value    float64
	computed bool
}

// The grouped reducer visits each row's source fields before appended math
// fields. A NaN only resets at the next contributing cell, which may belong
// to the next row. Prefix matches must not depend on Go map iteration order.
func (a *accumulator) addRowTerms(kind string, terms []reductionTerm) {
	slices.SortFunc(terms, func(x, y reductionTerm) int {
		if x.computed != y.computed {
			if x.computed {
				return 1
			}
			return -1
		}
		if x.index != y.index {
			return cmp.Compare(x.index, y.index)
		}
		return cmp.Compare(x.name, y.name)
	})
	for _, term := range terms {
		if kind != "avg" && math.IsNaN(a.sum) {
			a.sum = 0
		}
		a.sum += term.value
		a.n++
	}
}

// Named inputs share source order. Wildcards enumerate constant columns
// before varying columns, then by name. Math appends its output columns.
func (a *accumulator) total(kind string) (float64, uint64) {
	if a.parts == nil {
		return a.sum, a.n
	}
	slices.SortFunc(a.parts, func(x, y numericSum) int {
		if x.computed != y.computed {
			if x.computed {
				return 1
			}
			return -1
		}
		if x.position != y.position {
			return cmp.Compare(x.position, y.position)
		}
		if x.varied != y.varied {
			if x.varied {
				return 1
			}
			return -1
		}
		return cmp.Compare(x.name, y.name)
	})
	var sum float64
	var n uint64
	for _, p := range a.parts {
		if p.n == 0 {
			continue
		}
		if kind != "avg" && math.IsNaN(sum) {
			sum = 0
		}
		sum += p.sum
		n += p.n
	}
	return sum, n
}
