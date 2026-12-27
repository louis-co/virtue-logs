package aggregate

import (
	"errors"
	"math"

	"github.com/louis-co/open-vlogs/internal/ql"
)

// Eligibility lives with the parsed expressions. Aliases, switch/if clauses,
// field lists and prefix selectors use the same evaluator as a local query.
func (p *plan) additive() bool {
	if p.name != "stats" || len(p.keys) > ql.MaxCountFields || len(p.metrics) == 0 || len(p.metrics) > ql.MaxCountFields {
		return false
	}
	for _, m := range p.metrics {
		switch m.kind {
		case "count", "count_empty", "sum_len", "rate":
		default:
			return false
		}
	}
	return true
}

func (r *run) MergeCounts(input []ql.CountGroup) error {
	if r.done {
		return errors.New("stats already finished")
	}
	for _, part := range input {
		if err := r.env.Context.Err(); err != nil {
			return err
		}
		if len(part.Labels) != len(r.keys) || len(part.Values) != len(r.metrics) {
			return errors.New("wrong number of partial labels or values")
		}
		var ns, size int64
		for i, label := range part.Labels {
			if r.keys[i].name == "_time" {
				ns = part.Time
				if label != isoTime(ns) {
					return errors.New("invalid partial time label")
				}
			}
			size += int64(len(label))
		}
		if ns != part.Time {
			return errors.New("unexpected partial timestamp")
		}
		// Re-bucketing the text of a numeric range or calendar interval can
		// change its meaning. The labels here are already group identities.
		g, err := r.groupWith(part.Labels, ns, size)
		if err != nil {
			return err
		}
		for i, n := range part.Values {
			if n > math.MaxUint64-g.states[i].n {
				return errors.New("counter overflow")
			}
			g.states[i].n += n
		}
	}
	return nil
}

func (r *run) DrainCounts(force bool, emit func([]ql.CountGroup) error) error {
	if r.done {
		return errors.New("stats already finished")
	}
	if !force && r.used < ql.CountFlushBytes {
		return nil
	}
	// A worker with no matches sends no groups. Only the root's Finish
	// synthesizes the empty, ungrouped row, exactly once.
	for len(r.groups) > 0 {
		if err := r.env.Context.Err(); err != nil {
			return err
		}
		n := min(len(r.groups), 512)
		batch := make([]ql.CountGroup, n)
		for i, g := range r.groups[:n] {
			counts := make([]uint64, len(g.states))
			for j := range counts {
				counts[j] = g.states[j].n
			}
			batch[i] = ql.CountGroup{Time: g.time, Labels: g.labels, Values: counts}
		}
		if err := emit(batch); err != nil {
			return err
		}
		r.groups = r.groups[n:]
	}
	r.byKey = make(map[string]*group)
	r.tuples = ql.TupleIndex[*group]{}
	r.groups, r.done = nil, force
	return r.reserve(-r.used)
}
