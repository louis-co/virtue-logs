package aggregate

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/louis-co/open-vlogs/internal/ql"
)

type run struct {
	*plan
	byKey        map[string]*group
	tuples       ql.TupleIndex[*group]
	groups       []*group
	used         int64
	done         bool
	streams      map[string]*reductionStream
	streamOrder  []*reductionStream
	sourceBatch  uint64
	stream       *reductionStream
	excluded     bool
	sourceOrder  map[string]uint32
	rowTerms     []reductionTerm
	numericRows  bool
	numericNeeds []string
}

type group struct {
	labels []string
	time   int64
	states []accumulator
	rows   []ql.Row
}

// Account for retained data and the maps/slices used to represent it. Memory
// pressure is a query error, never a reason to silently omit a series.
func (r *run) reserve(bytes int64) error {
	err := r.env.Memory.Adjust(&r.used, r.env.MaxBytes, bytes)
	if err == ql.ErrMemory {
		return r.memoryError()
	}
	return err
}

func (r *run) memoryError() error {
	return fmt.Errorf("%s exceeds memory budget (%d bytes): %w", r.name, r.env.MaxBytes, ql.ErrMemory)
}

func (r *run) apply(rows []ql.Row) ([]ql.Row, error) {
	return nil, r.ApplySource(rows, nil)
}

func (r *run) ApplySource(rows []ql.Row, streamAt func(int) string) error {
	r.sourceBatch++
	if r.done {
		return fmt.Errorf("%s already finished", r.name)
	}
	if err := r.env.Context.Err(); err != nil {
		return err
	}
	track := r.needsStreams()
	batch := rows
	for i, row := range rows {
		if i%128 == 0 {
			if err := r.env.Context.Err(); err != nil {
				return err
			}
		}
		g, err := r.groupFor(row)
		if err != nil {
			return err
		}
		if r.name == "stats" {
			if track {
				id := row.Fields["_stream"]
				if streamAt != nil {
					id = streamAt(i)
				}
				if err := r.selectStream(id, g, 1); err != nil {
					return err
				}
			}
			if err := r.consume(g, row, batch); err != nil {
				return err
			}
			batch = nil // Whole-column metrics run once on the first row.
		} else {
			// Windows retain rows until we know their order, even if the
			// scanner happened to return sorted batches.
			if err := r.reserve(int64(row.Size() + 128 + len(row.Fields)*48 + len(r.metrics)*64)); err != nil {
				return err
			}
			// Extracted names as well as values may alias the input message.
			fields := make(map[string]string, len(row.Fields))
			for k, v := range row.Fields {
				fields[strings.Clone(k)] = strings.Clone(v)
			}
			row.Fields = fields
			g.rows = append(g.rows, row)
		}
	}
	return nil
}

func (r *run) consume(g *group, row ql.Row, batch []ql.Row) error {
	for j := range r.metrics {
		m := &r.metrics[j]
		if m.columnStddev {
			if batch != nil {
				if err := g.states[j].addDeviationColumns(r, m, batch); err != nil {
					return err
				}
			}
			continue
		}
		excluded := m.filter != nil && !m.filter.Match(row)
		if excluded && (!m.sumsNumbers() || r.perRow()) {
			continue
		}
		a := &g.states[j]
		if r.name == "stats" && len(r.keys) > 0 && m.sumsNumbers() && (len(m.fields) > 1 || m.fields[0].prefix) {
			var err error
			a, err = r.streamTotal(a, m)
			if err != nil {
				return err
			}
		}
		// Even an excluded spelling can establish that a text column varies.
		// It must never enter the numerator or denominator.
		r.excluded = excluded
		err := a.add(r, m, row)
		r.excluded = false
		if err != nil {
			return err
		}
		if len(r.rowTerms) > 0 {
			a.addRowTerms(m.kind, r.rowTerms)
			r.rowTerms = r.rowTerms[:0]
		}
	}
	return nil
}

func (r *run) groupFor(row ql.Row) (*group, error) {
	if len(r.keys) == 0 && len(r.groups) == 1 {
		return r.groups[0], nil
	}
	var scratch [8]string
	labels := scratch[:0]
	var ns int64
	var size int64
	for _, k := range r.keys {
		var v string
		if k.name == "_time" {
			ns = k.bucketTime(row.Time)
			v = isoTime(ns)
		} else {
			v = k.value(row.Fields[k.name])
		}
		labels = append(labels, v)
		size += int64(len(v))
	}
	return r.groupWith(labels, ns, size)
}

func (r *run) groupCost(labels int) int64 {
	return 384 + int64(labels*64+len(r.metrics)*320)
}

func (r *run) reserveGroup(size int64, keyBytes, labels int) error {
	return r.reserve(r.groupCost(labels) + size + int64(keyBytes))
}

func (r *run) groupWith(labels []string, ns, size int64) (*group, error) {
	var key string
	var tuple ql.Tuple
	var keyBytes int64
	if len(labels) > 1 {
		tuple = ql.Tuple{Count: len(labels), Value: func(i int) string { return labels[i] }}
		keyBytes = tuple.Size()
		if entry := r.tuples.Lookup(tuple, keyBytes); entry != nil {
			return entry.Value, nil
		}
	} else {
		if len(labels) == 1 {
			key = labels[0]
		}
		if g := r.byKey[key]; g != nil {
			return g, nil
		}
		keyBytes = int64(len(key))
	}
	if keyBytes > r.env.MaxBytes-r.groupCost(len(labels))-size {
		return nil, r.memoryError()
	}
	if err := r.reserveGroup(size, int(keyBytes), len(labels)); err != nil {
		return nil, err
	}
	g := &group{time: ns, labels: slices.Clone(labels), states: make([]accumulator, len(r.metrics))}
	// A single distinct label can be a substring of a multi-megabyte
	// column. Keep the retained backing storage within the group charge.
	for i, label := range g.labels {
		g.labels[i] = strings.Clone(label)
	}
	if len(labels) > 1 {
		r.tuples.Insert(tuple, keyBytes).Value = g
	} else {
		if len(g.labels) == 1 {
			key = g.labels[0]
		}
		r.byKey[key] = g
	}
	r.groups = append(r.groups, g)
	return g, nil
}

func (r *run) finish() ([]ql.Row, error) {
	if r.done {
		return nil, fmt.Errorf("%s already finished", r.name)
	}
	r.done = true
	defer func() {
		r.streams, r.streamOrder, r.stream, r.rowTerms = nil, nil, nil, nil
		r.groups = nil
		r.byKey = nil
		r.tuples = ql.TupleIndex[*group]{}
	}()
	if err := r.env.Context.Err(); err != nil {
		return nil, err
	}
	if err := r.finishReductions(); err != nil {
		return nil, err
	}
	if r.name == "stats" && len(r.groups) == 0 && len(r.keys) == 0 {
		if _, err := r.groupFor(ql.Row{}); err != nil {
			return nil, err
		}
	}
	for _, m := range r.metrics {
		if m.kind == "values" && m.columnSet != nil {
			slices.Sort(m.columns)
		}
	}
	out := make([]ql.Row, 0, len(r.groups))
	for _, g := range r.groups {
		if err := r.env.Context.Err(); err != nil {
			return nil, err
		}
		if r.name != "stats" {
			var err error
			out, err = r.window(out, g)
			if err != nil {
				return nil, err
			}
			continue
		}
		row := ql.Row{Time: g.time, Fields: make(map[string]string, len(r.keys)+len(r.metrics))}
		for i, k := range r.keys {
			if v := g.labels[i]; v != "" {
				row.Fields[k.name] = v
			}
		}
		for i, m := range r.metrics {
			v, err := g.states[i].value(r, &m)
			if err != nil {
				return nil, err
			}
			if v != "" {
				row.Fields[m.name] = v
			}
		}
		if err := r.reserve(int64(row.Size())); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, nil
}

func (r *run) window(out []ql.Row, g *group) ([]ql.Row, error) {
	rows := g.rows
	slices.SortStableFunc(rows, func(a, b ql.Row) int { return cmp.Compare(a.Time, b.Time) })
	total := r.name == "total_stats"
	if total {
		for _, row := range rows {
			if err := r.env.Context.Err(); err != nil {
				return nil, err
			}
			if err := r.consume(g, row, nil); err != nil {
				return nil, err
			}
		}
	}
	for i, row := range rows {
		if err := r.env.Context.Err(); err != nil {
			return nil, err
		}
		end := len(rows) - 1
		if !total {
			end = i
			if err := r.consume(g, row, nil); err != nil {
				return nil, err
			}
		}
		// All expressions see the original inputs, even when a result
		// shadows a source column or is referenced by an offset selector.
		row.Fields = maps.Clone(row.Fields)
		if row.Fields == nil {
			row.Fields = make(map[string]string)
		}
		for j, m := range r.metrics {
			var v string
			switch m.kind {
			case "first", "last":
				idx := m.offset
				if m.kind == "last" {
					idx = end - m.offset
				}
				if idx >= 0 && idx <= end {
					v = rows[idx].Fields[m.fields[0].name]
				}
			default:
				var err error
				v, err = g.states[j].value(r, &m)
				if err != nil {
					return nil, err
				}
			}
			if v == "" {
				delete(row.Fields, m.name)
				continue
			}
			if err := r.reserve(int64(len(v) + len(m.name))); err != nil {
				return nil, err
			}
			row.Fields[m.name] = v
		}
		out = append(out, row)
	}
	return out, nil
}
