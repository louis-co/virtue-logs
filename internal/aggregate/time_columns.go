package aggregate

import (
	"errors"
	"math"
	"sort"
	"strconv"

	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

// BindTimeColumns connects two adjacent stages only for the column runner.
// Apply, Finish, projections and distributed count eligibility stay intact.
func BindTimeColumns(first *ql.Stage, next ql.Stage) {
	r, ok := next.Counts.(*run)
	if !ok || first.TimeValue == nil || len(first.Metrics) != 1 {
		return
	}
	t, ok := r.timeCounts(first.Metrics[0])
	if !ok {
		return
	}
	value, apply := first.TimeValue, first.Apply
	first.ConsumeColumns = func(b *store.ColumnBlock, s store.Selection) error {
		if eval := value(b); eval != nil {
			return t.consume(b, s, eval)
		}
		// Raw pending maps and very wide blocks need the actual fields.
		// The exact predicate has already been applied by the column scan.
		rows, err := b.Rows(s, nil, false)
		if err != nil {
			return err
		}
		rows, err = apply(rows)
		if err != nil {
			return err
		}
		_, err = r.apply(rows)
		return err
	}
}

type timeColumns struct {
	r         *run
	key       int
	dimension string
}

// A time key and optionally one plain label can be reduced in selection
// order. Count expressions with conditions or named inputs need row values.
func (r *run) timeCounts(name string) (timeColumns, bool) {
	var empty timeColumns
	if r.name != "stats" || len(r.keys) == 0 || len(r.keys) > 2 {
		return empty, false
	}
	t := timeColumns{r: r, key: -1}
	for i, k := range r.keys {
		if k.name == "_time" {
			if name != "_time" {
				return empty, false
			}
		} else if k.width != 0 || k.mask != 0 || k.calendar != "" {
			return empty, false
		}
		if k.name == name {
			t.key = i
		} else {
			t.dimension = k.name
		}
	}
	if t.key < 0 {
		return empty, false
	}
	for i := range r.metrics {
		m := &r.metrics[i]
		if m.filter != nil {
			return empty, false
		}
		switch m.kind {
		case "rate":
		case "count", "count_empty":
			if len(m.fields) != 1 || !m.fields[0].prefix || m.fields[0].name != "" {
				return empty, false
			}
		default:
			return empty, false
		}
	}
	return t, true
}

func (t timeColumns) direct(b *store.ColumnBlock, s store.Selection) error {
	return t.consume(b, s, nil)
}

// Cache the most recent group for each dictionary code within this block.
// The code space is bounded, and groupWith owns and charges every retained
// string. Plain vectors share slot zero and compare their label explicitly.
func (t timeColumns) consume(b *store.ColumnBlock, s store.Selection, eval func(int64) float64) error {
	r := t.r
	if r.done {
		return errors.New("stats already finished")
	}
	if err := r.env.Context.Err(); err != nil || s.Len() == 0 {
		return err
	}
	if eval == nil && len(r.keys) == 1 && b.Ordered() {
		k := r.keys[0]
		// Fixed-width bucketing is monotone over the entire signed
		// timestamp range. Keep calendar arithmetic on the row path.
		if k.step > 0 && k.calendar == "" {
			return t.orderedCounts(b, s, k)
		}
	}
	times, err := b.Times()
	if err != nil {
		return err
	}
	hasLabel := len(r.keys) == 2
	var dim store.Vector
	if hasLabel {
		dim, err = b.Column(t.dimension)
		if err != nil {
			return err
		}
	}
	codes := dim.Codes()
	var recent [256]struct {
		id uint64
		g  *group
	}
	for j := range s.Len() {
		if j%128 == 0 && r.env.Context.Err() != nil {
			return r.env.Context.Err()
		}
		i := s.At(j)
		var id uint64
		if eval == nil {
			id = uint64(r.keys[t.key].bucketTime(times[i]))
		} else {
			// Keep signed zero distinct. NaNs with different payloads still
			// converge through groupWith's ordinary text identity.
			id = math.Float64bits(eval(times[i]))
		}
		var code byte
		var label string
		if codes != nil {
			code = codes[i]
		} else if hasLabel {
			label = dim.At(i)
		}
		entry := &recent[code]
		g := entry.g
		if g == nil || entry.id != id || (codes == nil && hasLabel && g.labels[1-t.key] != label) {
			if codes != nil {
				label = dim.Dictionary()[code]
			}
			var labels [2]string
			var ns int64
			if eval == nil {
				ns = int64(id)
				labels[t.key] = isoTime(ns)
			} else {
				labels[t.key] = strconv.FormatFloat(math.Float64frombits(id), 'f', -1, 64)
			}
			labels[1-t.key] = label
			g, err = r.groupWith(labels[:len(r.keys)], ns, int64(len(labels[0])+len(labels[1])))
			if err != nil {
				return err
			}
			entry.id, entry.g = id, g
		}
		for slot := range r.metrics {
			if r.metrics[slot].kind != "count_empty" {
				g.states[slot].n++
			}
		}
	}
	return nil
}

// A whole block can frequently be charged to one bucket from its checked
// time bounds. Even a sparse predicate selection is then worth exactly
// s.Len() matches. If a boundary crosses this block, search within the
// selected positions, whose timestamps are still in ascending order.
func (t timeColumns) orderedCounts(b *store.ColumnBlock, s store.Selection, k groupKey) error {
	add := func(ns int64, n int) error {
		label := isoTime(ns)
		g, err := t.r.groupWith([]string{label}, ns, int64(len(label)))
		if err != nil {
			return err
		}
		for i, m := range t.r.metrics {
			if m.kind != "count_empty" {
				g.states[i].n += uint64(n)
			}
		}
		return nil
	}
	lo, hi := b.Bounds()
	if id := k.bucketTime(lo); id == k.bucketTime(hi) {
		return add(id, s.Len())
	}
	times, err := b.Times()
	if err != nil {
		return err
	}
	for i := 0; i < s.Len(); {
		if err := t.r.env.Context.Err(); err != nil {
			return err
		}
		id := k.bucketTime(times[s.At(i)])
		// Probe exponentially before binary search. This keeps narrow
		// buckets linear when almost every timestamp is distinct.
		j, step := i+1, 1
		for j < s.Len() && k.bucketTime(times[s.At(j)]) == id {
			j += step
			step *= 2
		}
		j = min(j, s.Len())
		if step > 2 {
			base := i + step/2 + 1
			j = base + sort.Search(j-base, func(p int) bool { return k.bucketTime(times[s.At(base+p)]) != id })
		}
		if err := add(id, j-i); err != nil {
			return err
		}
		i = j
	}
	return nil
}
