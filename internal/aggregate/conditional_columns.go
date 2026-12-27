package aggregate

import "github.com/louis-co/open-vlogs/internal/store"

// The scanner applies the source time range, never a metric's own bounds.
// A non-nil ScanTests without bounds is an exact conjunction on the input.
// Keep all other predicates (including switch defaults) on the row path.
func (m *metric) columnCondition() bool {
	f := m.filter
	return (m.kind == "count" || m.kind == "count_empty" || m.kind == "rate") &&
		f.ScanTests != nil && !f.HasStart && !f.HasEnd && f.Start == 0 && f.End == 0
}

// The unfiltered selection defines every group, even one with no hits.
// Match consumes its selection, so overlapping metrics must each start
// with an independent copy of the same selected rows.
func (c *columnGroups) countConditional(r *run, slot int, b *store.ColumnBlock, s store.Selection) error {
	m := &r.metrics[slot]
	ctx := r.env.Context
	hits, err := b.Match(s.Clone(), m.filter.ScanTests)
	if err != nil || hits.Len() == 0 {
		return err
	}
	if !m.countsRows() {
		v, err := b.Column(m.fields[0].name)
		if err != nil {
			return err
		}
		filled := m.kind == "count"
		hits, err = v.Match(ctx, hits, func(value string) bool { return (value != "") == filled })
		if err != nil || hits.Len() == 0 {
			return err
		}
	} else if m.kind == "count_empty" {
		// The wildcard matches every row, so count_empty(*) stays zero.
		return nil
	}
	if c.single != nil || hits.Len() == s.Len() {
		c.countAll(slot, hits.Len())
		return ctx.Err()
	}
	lo, _, contiguous := s.Range()
	if c.codes != nil || contiguous {
		// Codes are indexed by physical row. A dense input's group
		// pointers start at lo, even for a partial time range.
		for j := range hits.Len() {
			if j%256 == 0 && ctx.Err() != nil {
				return ctx.Err()
			}
			row := hits.At(j)
			c.group(row-lo, row).states[slot].n++
		}
		return ctx.Err()
	}
	// Plain columns over a sparse input use source-selection ordinals.
	// Both selections are increasing and hits is a subset of s.
	j := 0
	for i, g := range c.rows {
		if i%256 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		if s.At(i) == hits.At(j) {
			g.states[slot].n++
			j++
			if j == hits.Len() {
				break
			}
		}
	}
	return ctx.Err()
}
