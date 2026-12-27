package aggregate

import (
	"errors"
	"math"
	"strings"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

// acceptsColumns has already established an unmodified grouping key and
// an ordinary stats reduction. Only an exact timestamp extremum can produce
// a typed result that round-trips through the row engine's RFC3339 text.
func (r *run) supportsTimeGroups() bool {
	if len(r.keys) != 1 || len(r.metrics) == 0 || len(r.metrics) > 2 {
		return false
	}
	for _, m := range r.metrics {
		if (m.kind != "min" && m.kind != "max") || m.filter != nil || len(m.fields) != 1 || m.fields[0].name != "_time" || m.fields[0].prefix || m.name == "_time" {
			return false
		}
	}
	return true
}

func (r *run) consumeTimeGroups(b *store.ColumnBlock, s store.Selection) error {
	if b.CanonicalTimeRows(math.MaxInt) {
		return r.consumeColumns(b, s)
	}
	// A raw pending batch can carry a missing or noncanonical _time.
	// Preserve the exact field text and ordinary comparison in that case.
	needs := []string{r.keys[0].name, "_time"}
	for s.Len() > 0 {
		if err := r.env.Context.Err(); err != nil {
			return err
		}
		n := min(512, s.Len())
		rows, err := b.Rows(s.Slice(0, n), needs, false)
		if err != nil {
			return err
		}
		if _, err = r.apply(rows); err != nil {
			return err
		}
		s = s.Slice(n, s.Len())
	}
	return nil
}

// The scan owns each key. Retain one private string and two timestamps,
// without allocating general accumulators or an output map for every key.
type groupedTimes struct {
	*run
	index    map[string]int
	rows     []ql.TimeGroup
	ordinary bool
}

func (g *groupedTimes) consumeBlock(b *store.ColumnBlock, s store.Selection) error {
	if g.done {
		return errors.New("stats already finished")
	}
	if err := g.env.Context.Err(); err != nil || s.Len() == 0 {
		return err
	}
	// The fixed scratch array covers an immutable storage block. Oversized
	// pending batches and raw maps keep the general reducer and validation.
	const maxRows = 4096
	if g.ordinary || s.Len() > maxRows || !b.CanonicalTimeRows(math.MaxInt) {
		if !g.ordinary {
			if err := g.promote(); err != nil {
				return err
			}
		}
		return g.run.consumeTimeGroups(b, s)
	}
	dim, err := b.Column(g.keys[0].name)
	if err != nil {
		return err
	}
	label, constant := dim.Constant()
	if g.index == nil {
		// Limit speculative capacity to one small batch, its dictionary
		// cardinality (when known), and the maximum affordable group count.
		hint := int(min(int64(s.Len()), 1024, g.env.MaxBytes/g.groupCost(1)))
		if constant {
			hint = min(hint, 1)
		} else if dim.Codes() != nil {
			hint = min(hint, len(dim.Dictionary()))
		}
		g.index = make(map[string]int, hint)
		g.rows = make([]ql.TimeGroup, 0, hint)
	}
	// One sorted group needs only its endpoints. Prove even the largest
	// possible intermediate timestamps fit before skipping any values.
	if constant && b.Ordered() && g.env.MaxBytes-g.used >= g.groupCost(1)+int64(2*len(label)+32*len(g.metrics)) {
		return g.accumulate(b, s, dim, []int{0})
	}
	var ids [maxRows]int
	return g.accumulate(b, s, dim, ids[:s.Len()])
}

// Match columnGroups' order of charges: all new groups first, then
// each metric over the selection in order. A later shorter RFC3339
// winner cannot retroactively make an earlier over-budget one fit.
func (g *groupedTimes) accumulate(b *store.ColumnBlock, s store.Selection, dim store.Vector, ids []int) error {
	before := len(g.rows)
	codes := dim.Codes()
	var byCode [256]int
	for i := range ids {
		if i&255 == 0 && g.env.Context.Err() != nil {
			return g.env.Context.Err()
		}
		pos := s.At(i)
		if codes != nil && byCode[codes[pos]] != 0 {
			ids[i] = byCode[codes[pos]] - 1
			continue
		}
		key := dim.At(pos)
		id, ok := g.index[key]
		if !ok {
			if err := g.reserveGroup(int64(len(key)), len(key), 1); err != nil {
				return err
			}
			key = strings.Clone(key)
			id = len(g.rows)
			g.index[key] = id
			g.rows = append(g.rows, ql.TimeGroup{Label: key})
		}
		ids[i] = id
		if codes != nil {
			byCode[codes[pos]] = id + 1
		}
	}
	times, err := b.Times()
	if err != nil {
		return err
	}
	for j, m := range g.metrics {
		isMin := m.kind == "min"
		start := 0
		if !isMin {
			start = s.Len() - len(ids)
		}
		// New IDs are assigned consecutively at first appearance. This
		// avoids a sentinel timestamp, so every int64 remains valid.
		next := before
		for i, id := range ids {
			if i&255 == 0 && g.env.Context.Err() != nil {
				return g.env.Context.Err()
			}
			row := &g.rows[id]
			ns := times[s.At(start+i)]
			oldLength := 0
			if id < next {
				prev := row.Times[j]
				if isMin && ns >= prev || !isMin && ns <= prev {
					continue
				}
				oldLength = logdata.FormatTimeLen(prev)
			} else {
				next++
			}
			delta := logdata.FormatTimeLen(ns) - oldLength
			if err := g.reserve(int64(delta)); err != nil {
				return err
			}
			row.Size += delta
			row.Times[j] = ns
		}
	}
	return nil
}

// Switch in place before consuming a block requiring row semantics.
// Group keys and timestamp cells have already been charged in full.
func (g *groupedTimes) promote() error {
	for i := range g.rows {
		if err := g.env.Context.Err(); err != nil {
			return err
		}
		row := &g.rows[i]
		target := &group{labels: []string{row.Label}, states: make([]accumulator, len(g.metrics))}
		for j := range g.metrics {
			target.states[j] = accumulator{have: true, timeSet: true, timeNS: row.Times[j]}
		}
		g.byKey[row.Label] = target
		g.groups = append(g.groups, target)
	}
	g.ordinary = true
	g.rows = nil
	g.index = nil
	return nil
}

func (g *groupedTimes) finishTimes() ([]ql.TimeGroup, bool, error) {
	if g.done {
		return nil, false, errors.New("stats already finished")
	}
	if err := g.env.Context.Err(); err != nil {
		return nil, false, err
	}
	if g.ordinary {
		return nil, false, nil
	}
	g.done = true
	g.index = nil
	fixed := (ql.Row{}).Size()
	for _, m := range g.metrics {
		fixed += ql.FieldCost(m.name)
	}
	keyCost := ql.FieldCost(g.keys[0].name)
	rows := g.rows
	g.rows = nil
	for i := range rows {
		if err := g.env.Context.Err(); err != nil {
			return nil, false, err
		}
		row := &rows[i]
		row.Size += fixed
		if row.Label != "" {
			row.Size += keyCost + len(row.Label)
		}
		if err := g.reserve(int64(row.Size)); err != nil {
			return nil, false, err
		}
	}
	return rows, true, nil
}
