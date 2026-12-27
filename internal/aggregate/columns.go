package aggregate

import (
	"errors"

	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

// Direct reductions avoid a map per source row. The ordinary aggregator still
// owns group identity, memory accounting, result formatting and finalization.
// It handles windows, ordered collections and expressions with dependencies
// spanning multiple fields.
func (r *run) acceptsColumns() bool {
	if r.name != "stats" {
		return false
	}
	direct := r.directColumns()
	r.numericRows = !direct && r.prepareNumericRows()
	return direct || r.numericRows
}

func (r *run) directColumns() bool {
	if len(r.keys) > 1 {
		return false
	}
	if len(r.keys) == 1 {
		k := r.keys[0]
		if k.name == "_time" || k.width != 0 || k.mask != 0 || k.calendar != "" {
			return false
		}
	}
	for _, m := range r.metrics {
		if m.columnSet != nil || m.filter != nil && !m.columnCondition() {
			return false
		}
		switch m.kind {
		case "rate":
			continue
		case "count", "count_empty":
			if len(m.fields) != 1 || m.fields[0].prefix && m.fields[0].name != "" {
				return false
			}
		case "min", "max", "sum", "rate_sum", "sum_len", "avg", "stddev", "count_uniq", "count_uniq_hash":
			if len(m.fields) != 1 || m.fields[0].prefix {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func (r *run) byValue(value string) (*group, error) {
	if g := r.byKey[value]; g != nil {
		return g, nil
	}
	// acceptsColumns restricts this path to a single unbucketed key.
	return r.groupWith([]string{value}, 0, int64(len(value)))
}

// A dictionary code maps directly to a retained group. Keep counts and
// encounter order only once per code instead of a group pointer per row.
// Non-dictionary inputs (including unsorted live WAL batches) retain the
// general lookup, and can still be grouped by any supported text value.
type columnGroups struct {
	single *group
	rows   []*group
	codes  []byte
	byCode [256]*group
	weight [256]uint32
	order  [256]byte
	seen   int
}

func (c *columnGroups) record(code byte) {
	if c.weight[code] == 0 {
		c.order[c.seen] = code
		c.seen++
	}
	c.weight[code]++
}

func (r *run) columnGroups(b *store.ColumnBlock, s store.Selection, c *columnGroups) error {
	var err error
	if len(r.keys) == 0 {
		c.single, err = r.groupFor(ql.Row{})
		return err
	}
	v, err := b.Column(r.keys[0].name)
	if err != nil {
		return err
	}
	if x, constant := v.Constant(); constant {
		c.single, err = r.byValue(x)
		return err
	}
	if c.codes = v.Codes(); c.codes != nil {
		if order, freq := v.CodeCounts(s); order != nil {
			c.seen = copy(c.order[:], order)
			for _, code := range order {
				c.weight[code] = uint32(freq[code])
			}
		} else if lo, hi, contiguous := s.Range(); contiguous {
			for _, code := range c.codes[lo:hi] {
				c.record(code)
			}
		} else {
			for j := range s.Len() {
				c.record(c.codes[s.At(j)])
			}
		}
		for _, code := range c.order[:c.seen] {
			c.byCode[code], err = r.byValue(v.Dictionary()[code])
			if err != nil {
				return err
			}
		}
		return nil
	}
	c.rows = make([]*group, s.Len())
	for j := range c.rows {
		if j%256 == 0 && r.env.Context.Err() != nil {
			return r.env.Context.Err()
		}
		c.rows[j], err = r.byValue(v.At(s.At(j)))
		if err != nil {
			return err
		}
	}
	return nil
}

func (c *columnGroups) group(j, row int) *group {
	if c.single != nil {
		return c.single
	}
	if c.codes != nil {
		return c.byCode[c.codes[row]]
	}
	return c.rows[j]
}

func (c *columnGroups) countAll(slot, n int) {
	if c.single != nil {
		c.single.states[slot].n += uint64(n)
		return
	}
	if c.codes != nil {
		for _, code := range c.order[:c.seen] {
			c.byCode[code].states[slot].n += uint64(c.weight[code])
		}
		return
	}
	for _, g := range c.rows {
		g.states[slot].n++
	}
}

// All incoming samples are nonnegative 16-bit integers. If the current sum
// and every possible intermediate integer are exactly representable, we
// can accumulate this block in integer registers without changing rounding.
// Otherwise use observe's original left-to-right floating-point additions.
func exactIntegerBlock(sum float64, n int) bool {
	limit := float64(1<<53) - float64(n)*65535
	return sum >= -limit && sum <= limit && sum == float64(int64(sum))
}

func (c *columnGroups) sumCodes(slot int, codes []byte, numbers []uint16) bool {
	for _, code := range c.order[:c.seen] {
		if !exactIntegerBlock(c.byCode[code].states[slot].sum, len(numbers)) {
			return false
		}
	}
	var subtotals [256]uint64
	for j, code := range codes {
		subtotals[code] += uint64(numbers[j])
	}
	for _, code := range c.order[:c.seen] {
		c.byCode[code].states[slot].sum += float64(subtotals[code])
	}
	return true
}

// The dense representation has no invalid cells, so the same group
// weights serve count(), rate(), and the denominator of avg().
func (c *columnGroups) addSmall(slot int, s store.Selection, values []uint16) {
	c.countAll(slot, s.Len())
	if lo, hi, contiguous := s.Range(); contiguous {
		numbers := values[lo:hi]
		if c.single != nil {
			a := &c.single.states[slot]
			if exactIntegerBlock(a.sum, len(numbers)) {
				var subtotal uint64
				for _, n := range numbers {
					subtotal += uint64(n)
				}
				a.sum += float64(subtotal)
				return
			}
			for _, n := range numbers {
				a.sum += float64(n)
			}
			return
		}
		if c.codes != nil {
			if c.sumCodes(slot, c.codes[lo:hi], numbers) {
				return
			}
			var acc [256]*accumulator
			for _, code := range c.order[:c.seen] {
				acc[code] = &c.byCode[code].states[slot]
			}
			for j, code := range c.codes[lo:hi] {
				acc[code].sum += float64(numbers[j])
			}
			return
		}
	}
	for j := range s.Len() {
		row := s.At(j)
		c.group(j, row).states[slot].sum += float64(values[row])
	}
}

// Parse dictionary text once per distinct spelling. Missing and invalid
// values contribute neither a sample nor a denominator.
func (c *columnGroups) addDictionary(slot int, s store.Selection, v store.Vector) bool {
	var numbers [256]float64
	var valid [256]bool
	small := true
	for code, text := range v.Dictionary() {
		n, ok := textNumber(text)
		numbers[code], valid[code] = n, ok
		if ok && !decimalSyntax(text) {
			return false
		}
		if ok && (n < -65535 || n > 65535 || n != float64(int64(n))) {
			small = false
		}
	}
	if small && c.addWeighted(slot, s, v, &numbers, &valid) {
		return true
	}
	codes := v.Codes()
	for j := range s.Len() {
		row := s.At(j)
		code := codes[row]
		if valid[code] {
			a := &c.group(j, row).states[slot]
			a.sum += numbers[code]
			a.n++
		}
	}
	return true
}

// Called after acceptsColumns has validated all input field selectors.
func (r *run) scalarCount() bool {
	return len(r.keys) == 0 && len(r.metrics) == 1 && r.metrics[0].filter == nil && r.metrics[0].countsRows()
}

func (r *run) consumeCount(n int) error {
	if r.done {
		return errors.New("stats already finished")
	}
	if err := r.env.Context.Err(); err != nil || n == 0 {
		return err
	}
	g, err := r.groupFor(ql.Row{})
	if err == nil && r.metrics[0].kind != "count_empty" {
		g.states[0].n += uint64(n)
	}
	return err
}

func (r *run) consumeColumns(b *store.ColumnBlock, s store.Selection) error {
	if r.scalarCount() {
		return r.consumeCount(s.Len())
	}
	if r.done {
		return errors.New("stats already finished")
	}
	if err := r.env.Context.Err(); err != nil {
		return err
	}
	if s.Len() == 0 {
		return nil
	}
	if r.numericRows {
		rows, err := b.Rows(s, r.numericNeeds, false)
		if err != nil {
			return err
		}
		if _, err = r.apply(rows); err != nil {
			return err
		}
	} else if err := r.reduceColumns(b, s); err != nil {
		return err
	}
	if len(r.streams) > 0 {
		return r.CheckSourceColumns(b, s)
	}
	return nil
}

func (m *metric) countsRows() bool {
	return m.kind == "rate" || (m.kind == "count" || m.kind == "count_empty") && m.fields[0].prefix
}

func (r *run) reduceColumns(b *store.ColumnBlock, s store.Selection) error {
	r.sourceBatch++
	var groups columnGroups
	if err := r.columnGroups(b, s, &groups); err != nil {
		return err
	}
	var streams store.Vector
	if r.needsStreams() {
		var err error
		streams, err = r.columnStreams(b, s, &groups)
		if err != nil {
			return err
		}
	}
	for j := range r.metrics {
		if err := r.env.Context.Err(); err != nil {
			return err
		}
		m := &r.metrics[j]
		if m.filter != nil {
			if err := groups.countConditional(r, j, b, s); err != nil {
				return err
			}
			continue
		}
		if m.countsRows() {
			if m.kind != "count_empty" {
				groups.countAll(j, s.Len())
			}
			continue
		}
		if (m.kind == "min" || m.kind == "max") && m.fields[0].name == "_time" {
			if err := groups.reduceTimeExtrema(r, j, b, s); err != nil {
				return err
			}
			continue
		}
		v, err := b.Column(m.fields[0].name)
		if err != nil {
			return err
		}
		switch m.kind {
		case "count_uniq", "count_uniq_hash":
			if err := groups.reduceDistinct(r, j, s, v); err != nil {
				return err
			}
			continue
		case "min", "max":
			// Computed extrema need each row's stream, even for a constant
			// vector. Use the stream-aware loop below for those columns.
			if r.env.FloatColumns[m.fields[0].name] {
				break
			}
			if err := groups.reduceExtrema(r, j, s, v); err != nil {
				return err
			}
			continue
		case "count", "count_empty":
			filled := m.kind == "count"
			if x, constant := v.Constant(); constant {
				if (x != "") == filled {
					groups.countAll(j, s.Len())
				}
				continue
			}
			if v.Unsigned16() != nil {
				if filled {
					groups.countAll(j, s.Len())
				}
				continue
			}
			for i := range s.Len() {
				row := s.At(i)
				if (v.At(row) != "") == filled {
					groups.group(i, row).states[j].n++
				}
			}
			continue
		case "sum", "avg", "rate_sum":
			if values := v.Unsigned16(); values != nil {
				groups.addSmall(j, s, values)
				continue
			}
			if v.Codes() != nil && groups.addDictionary(j, s, v) {
				continue
			}
		}
		for i := range s.Len() {
			row := s.At(i)
			if m.sumsNumbers() || m.kind == "min" || m.kind == "max" {
				r.stream = r.streams[streams.At(row)]
			}
			if err := groups.group(i, row).states[j].observe(r, m, 0, m.fields[0].name, v.At(row)); err != nil {
				return err
			}
		}
	}
	return nil
}
