package search

import (
	"errors"
	"math"

	"github.com/louis-co/open-vlogs/internal/ql"
)

// Send only nonempty cells. The root alone ranks the series, combines
// excess groups and fills empty buckets over the requested HTTP interval.
func (h *histogram) DrainCounts(force bool, emit func([]ql.CountGroup) error) error {
	if !force && h.used < ql.CountFlushBytes {
		return nil
	}
	batch := make([]ql.CountGroup, 0, 512)
	for _, s := range h.series {
		labels := make([]string, len(h.fields))
		for i, k := range h.fields {
			labels[i] = s.Fields[k]
		}
		for ts, n := range s.counts {
			batch = append(batch, ql.CountGroup{Time: ts, Labels: labels, Values: []uint64{uint64(n)}})
			if len(batch) == cap(batch) {
				if err := emit(batch); err != nil {
					return err
				}
				batch = make([]ql.CountGroup, 0, 512)
			}
		}
	}
	if len(batch) > 0 {
		if err := emit(batch); err != nil {
			return err
		}
	}
	h.series = map[string]*hitSeries{}
	h.tuples = ql.TupleIndex[*hitSeries]{}
	return h.memory.Adjust(&h.used, h.maxBytes, -h.used)
}

func (h *histogram) MergeCounts(groups []ql.CountGroup) error {
	f := make(map[string]string, len(h.fields))
	for _, g := range groups {
		if len(g.Labels) != len(h.fields) || len(g.Values) != 1 || g.Values[0] == 0 {
			return errors.New("invalid partial histogram")
		}
		for i, k := range h.fields {
			f[k] = g.Labels[i]
		}
		s := h.group("", f)
		if g.Values[0] > uint64(math.MaxInt64-s.Total) {
			return errors.New("histogram counter overflow")
		}
		if err := h.add(s, g.Time, int64(g.Values[0])); err != nil {
			return err
		}
	}
	return nil
}
