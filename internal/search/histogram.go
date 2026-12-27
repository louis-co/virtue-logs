package search

import (
	"math"
	"sort"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

type histogram struct {
	memory                      *ql.Reservation
	fields                      []string
	step, offset                time.Duration
	series                      map[string]*hitSeries
	tuples                      ql.TupleIndex[*hitSeries]
	first, last, used, maxBytes int64
}

// On a miss, borrow the input only until add reserves the first bucket.
// Column reductions supply the scalar key directly.
func (h *histogram) group(key string, values map[string]string) *hitSeries {
	if len(h.fields) > 1 {
		tuple := ql.FieldTuple(values, h.fields)
		if entry := h.tuples.Lookup(tuple, tuple.Size()); entry != nil {
			return entry.Value
		}
		return &hitSeries{Fields: values}
	}
	if len(h.fields) == 1 && values != nil {
		key = values[h.fields[0]]
	}
	if s := h.series[key]; s != nil {
		return s
	}
	return &hitSeries{key: key}
}

func (h *histogram) add(s *hitSeries, ts, n int64) error {
	h.first = min(h.first, ts)
	h.last = max(h.last, ts)
	if s.counts[ts] == 0 {
		cost := int64(48)
		var tuple ql.Tuple
		size := int64(len(s.key))
		if s.counts == nil {
			if len(h.fields) > 1 {
				tuple = ql.FieldTuple(s.Fields, h.fields)
				size = tuple.Size()
			}
			cost += 384 + int64(len(h.fields))*48
			if size > (h.maxBytes-cost)/2 {
				return ErrMemory
			}
			cost += size * 2
		}
		if err := h.memory.Adjust(&h.used, h.maxBytes, cost); err != nil {
			return err
		}
		if s.counts == nil {
			m := make(map[string]string, len(h.fields))
			if len(h.fields) > 1 {
				entry := h.tuples.Insert(tuple, size)
				entry.Value, s.key = s, entry.Key
				for _, f := range h.fields {
					m[f] = strings.Clone(s.Fields[f])
				}
			} else if len(h.fields) == 1 {
				s.key = strings.Clone(s.key)
				m[h.fields[0]] = s.key
			}
			s.Fields = m
			s.counts = map[int64]int64{}
			h.series[s.key] = s
		}
	}
	s.counts[ts] += n
	s.Total += n
	return nil
}

func (h *histogram) rows(rows []ql.Row) error {
	for _, r := range rows {
		if r.Fields["_time"] == "" {
			continue
		}
		ts := ql.Bucket(r.Time, h.step, h.offset)
		g := h.group("", r.Fields)
		if err := h.add(g, ts, 1); err != nil {
			return err
		}
	}
	return nil
}

// A constant or dictionary column can update one bucket per distinct
// label instead of probing a map twice per event. Whole-block weights
// retain encounter order. Partial ranges must count only selected rows.
func (h *histogram) bucket(v store.Vector, s store.Selection, ts int64) error {
	if value, ok := v.Constant(); ok {
		return h.add(h.group(value, nil), ts, int64(s.Len()))
	}
	if order, freq := v.CodeCounts(s); order != nil {
		for _, code := range order {
			if err := h.add(h.group(v.Dictionary()[code], nil), ts, int64(freq[code])); err != nil {
				return err
			}
		}
		return nil
	}
	var counts [256]uint16
	if !v.CountCodes(s, &counts) {
		codes := v.Codes()
		if lo, hi, contiguous := s.Range(); contiguous {
			for _, code := range codes[lo:hi] {
				counts[code]++
			}
		} else {
			for i := range s.Len() {
				counts[codes[s.At(i)]]++
			}
		}
	}
	for i, k := range v.Dictionary() {
		if counts[i] > 0 {
			if err := h.add(h.group(k, nil), ts, int64(counts[i])); err != nil {
				return err
			}
		}
	}
	return nil
}

// Split a sorted selection at actual bucket boundaries. Measure the
// unsigned distance from the first event in each run to avoid overflowing
// either end of the signed timestamp range, including a clipped first bin.
func (h *histogram) orderedBuckets(v store.Vector, times []int64, s store.Selection) error {
	for start := 0; start < s.Len(); {
		first := times[s.At(start)]
		span := uint64(h.step) - uint64(ql.BucketRemainder(first, h.step, h.offset))
		end := start + 1
		end += sort.Search(s.Len()-end, func(i int) bool {
			return uint64(times[s.At(end+i)])-uint64(first) >= span
		})
		if err := h.bucket(v, s.Slice(start, end), ql.Bucket(first, h.step, h.offset)); err != nil {
			return err
		}
		start = end
	}
	return nil
}

func (h *histogram) columns(b *store.ColumnBlock, s store.Selection) error {
	var v store.Vector
	var err error
	if len(h.fields) > 0 {
		v, err = b.Column(h.fields[0])
		if err != nil {
			return err
		}
	}
	lo, hi := b.Bounds()
	ts := ql.Bucket(lo, h.step, h.offset)
	sameTime := ts == ql.Bucket(hi, h.step, h.offset)
	_, constant := v.Constant()
	canCount := constant || v.Codes() != nil
	if sameTime && canCount {
		return h.bucket(v, s, ts)
	}
	var times []int64
	if !sameTime {
		times, err = b.Times()
		if err != nil {
			return err
		}
		// Fine-grained charts and unsorted pending writes are better
		// served by walking the rows once.
		if canCount && b.Ordered() && h.step > 0 && (uint64(hi)-uint64(lo))/uint64(h.step) < uint64(s.Len()/32) {
			return h.orderedBuckets(v, times, s)
		}
	}
	var memo [256]*hitSeries
	for j := range s.Len() {
		i := s.At(j)
		if !sameTime {
			ts = ql.Bucket(times[i], h.step, h.offset)
		}
		var g *hitSeries
		if codes := v.Codes(); codes != nil {
			code := codes[i]
			g = memo[code]
			if g == nil {
				g = h.group(v.Dictionary()[code], nil)
				memo[code] = g
			}
		} else {
			g = h.group(v.At(i), nil)
		}
		if err := h.add(g, ts, 1); err != nil {
			return err
		}
	}
	return nil
}

func (p *Plan) collectHits(fields []string, step, offset time.Duration) (map[string]*hitSeries, int64, int64, error) {
	h := &histogram{fields: fields, step: step, offset: offset, series: map[string]*hitSeries{}, first: math.MaxInt64, last: math.MinInt64, maxBytes: p.env.MaxBytes, memory: p.env.Memory}
	var err error
	if ok, e := p.distributedHits(h); ok {
		err = e
	} else if db := p.columnSource(); db != nil && len(fields) <= 1 && len(p.stages) == 0 {
		err = p.visitColumns(db, 0, h.columns)
	} else {
		err = p.Run(h.rows)
	}
	return h.series, h.first, h.last, err
}
