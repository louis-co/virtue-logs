package store

import (
	"cmp"
	"slices"
)

// rowOrder is a compact, pointer-free reference. The source can be a
// conventional map batch (including WAL recovery and maintenance) or the
// immutable packed representation. Sort only the references, once per seal.
type rowOrder struct {
	Time   int64
	source uint32
	index  uint32
}

func orderRows(batches []batch) []rowOrder {
	n := 0
	for i := range batches {
		n += batches[i].count()
	}
	rows := make([]rowOrder, 0, n)
	// Senders often deliver whole, ordered runs in a different order
	// from their timestamps. Try permuting just the batch numbers.
	if n >= 256 && len(batches) > 1 && len(batches) <= 256 && n >= 8*len(batches) {
		var sources [256]uint8
		if order := disjointSources(batches, sources[:0]); len(order) > 0 {
			for _, s := range order {
				rows = appendSource(rows, batches, int(s))
			}
			// The hints can be unset. Verify the actual order, including
			// stable source order for equal timestamps, before accepting it.
			if slices.IsSortedFunc(rows, func(a, b rowOrder) int {
				if a.Time != b.Time {
					return cmp.Compare(a.Time, b.Time)
				}
				return cmp.Compare(a.source, b.source)
			}) {
				return rows
			}
			rows = rows[:0]
		}
	}
	for s := range batches {
		rows = appendSource(rows, batches, s)
	}
	return orderByTime(rows)
}

func disjointSources(batches []batch, order []uint8) []uint8 {
	ordered := true
	for s := 1; s < len(batches); s++ {
		if batches[s].first < batches[s-1].first {
			ordered = false
			break
		}
	}
	if ordered {
		return nil
	}
	for s := range batches {
		if batches[s].count() > 0 {
			order = append(order, uint8(s))
		}
	}
	slices.SortFunc(order, func(a, b uint8) int { return cmp.Compare(batches[a].first, batches[b].first) })
	for i := 1; i < len(order); i++ {
		if batches[order[i-1]].last >= batches[order[i]].first {
			return nil
		}
	}
	return order
}

func appendSource(rows []rowOrder, batches []batch, s int) []rowOrder {
	b := &batches[s]
	if p := b.packed; p != nil {
		for i, r := range p.Rows {
			rows = append(rows, rowOrder{r.Time, uint32(s), uint32(i)})
		}
	} else {
		for i, r := range b.rows {
			rows = append(rows, rowOrder{r.Time, uint32(s), uint32(i)})
		}
	}
	return rows
}

// Chronological input is already in the right order. For large disordered
// batches use stable byte-wise radix passes on relative timestamps. Buckets
// preserve the original order for ties, including across source batches.
// Subtracting the minimum in unsigned arithmetic covers the full int64 range.
func orderByTime(rows []rowOrder) []rowOrder {
	if len(rows) < 2 {
		return rows
	}
	first, last := rows[0].Time, rows[0].Time
	ordered := true
	prev := first
	for _, r := range rows[1:] {
		if r.Time < prev {
			ordered = false
		}
		first = min(first, r.Time)
		last = max(last, r.Time)
		prev = r.Time
	}
	if ordered {
		return rows
	}
	if len(rows) < 256 {
		slices.SortStableFunc(rows, func(a, b rowOrder) int { return cmp.Compare(a.Time, b.Time) })
		return rows
	}
	diff := uint64(last) - uint64(first)
	tmp := make([]rowOrder, len(rows))
	for shift := uint(0); diff != 0; shift, diff = shift+8, diff>>8 {
		var next [256]int
		for _, r := range rows {
			next[byte((uint64(r.Time)-uint64(first))>>shift)]++
		}
		if next[0] == len(rows) {
			continue
		}
		sum := 0
		for i, n := range next {
			next[i] = sum
			sum += n
		}
		for _, r := range rows {
			k := byte((uint64(r.Time) - uint64(first)) >> shift)
			tmp[next[k]] = r
			next[k]++
		}
		rows, tmp = tmp, rows
	}
	return rows
}

func (r rowOrder) width(batches []batch) (size, fields int) {
	b := &batches[r.source]
	if p := b.packed; p != nil {
		row := p.Rows[r.index]
		count := row.End
		if r.index != 0 {
			count -= p.Rows[r.index-1].End
		}
		return int(row.Size), int(count) + 2
	}
	row := b.rows[r.index]
	return row.Size(), len(row.Fields)
}
