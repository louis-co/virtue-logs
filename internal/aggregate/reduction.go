package aggregate

import (
	"strings"

	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

// A storage block may contain several streams and a stream may span many
// calls to Apply or ConsumeColumns. A second group in the same stream switches
// that stream to row semantics, including the previously seen first group.
type reductionStream struct {
	first        *group
	sourceBatch  uint64
	rows         uint64
	varying      bool
	pending      map[reductionKey]*reductionSample
	pendingBytes int64
	totals       map[*accumulator]*streamTotal
}

type reductionKey struct {
	metric *metric
	name   string
}

// Only samples whose interpretation is still undecided are kept here.
// Ordinary decimal values go directly to their accumulator. In particular,
// dictionary and integer fast paths never see an unconfirmed infinity.
type reductionSample struct {
	dst              *accumulator
	index            int
	first            string
	different        bool
	hasNaN, hasValue bool // computed extrema, per stream and column
	seen, n          uint64
	sum              float64
}

func (m *metric) sumsNumbers() bool {
	return m.kind == "sum" || m.kind == "rate_sum" || m.kind == "avg"
}

func (r *run) needsStreams() bool {
	if r.name != "stats" {
		return false
	}
	for i := range r.metrics {
		m := &r.metrics[i]
		if m.sumsNumbers() || len(r.env.FloatColumns) > 0 && (m.kind == "min" || m.kind == "max") {
			return true
		}
	}
	return false
}

func (r *run) perRow() bool {
	return r.name != "stats" || r.stream != nil && r.stream.varying
}

func (r *run) selectStream(id string, g *group, n int) error {
	s := r.streams[id]
	if s == nil {
		if err := r.reserve(152 + int64(len(id))); err != nil {
			return err
		}
		if r.streams == nil {
			r.streams = make(map[string]*reductionStream)
		}
		s = &reductionStream{first: g}
		r.streams[strings.Clone(id)] = s
		r.streamOrder = append(r.streamOrder, s)
	}
	r.stream = s
	s.sourceBatch = r.sourceBatch
	s.rows += uint64(n)
	if !s.varying && s.first != g {
		if err := r.markVarying(s); err != nil {
			return err
		}
	}
	return nil
}

func (r *run) markVarying(s *reductionStream) error {
	r.stream = s
	s.varying = true
	// For a row-wise group, a previously deferred computed NaN participates
	// in the extremum even when this stream also contains a finite value.
	for key, p := range s.pending {
		if p.hasNaN {
			if err := p.dst.compareExtremum(r, key.metric, "NaN"); err != nil {
				return err
			}
		}
	}
	s.pending = nil
	if err := r.reserve(-s.pendingBytes); err != nil {
		return err
	}
	s.pendingBytes = 0
	return nil
}

// The same group can contain both whole-column and row-at-a-time streams.
// Keep their multi-field alternatives separate until group membership is
// final. In particular, a row reset must not erase another stream's NaN.
type streamTotal struct {
	accumulator
	kind string
}

func (r *run) streamTotal(dst *accumulator, m *metric) (*accumulator, error) {
	s := r.stream
	if t := s.totals[dst]; t != nil {
		return &t.accumulator, nil
	}
	if err := r.reserve(416); err != nil {
		return nil, err
	}
	if s.totals == nil {
		s.totals = make(map[*accumulator]*streamTotal)
	}
	t := &streamTotal{kind: m.kind}
	s.totals[dst] = t
	return &t.accumulator, nil
}

func (r *run) pendingSample(a *accumulator, m *metric, index int, name, text string) (*reductionSample, error) {
	s := r.stream
	key := reductionKey{m, name}
	p := s.pending[key]
	if p == nil {
		size := 192 + int64(len(name)+len(text))
		if err := r.reserve(size); err != nil {
			return nil, err
		}
		s.pendingBytes += size
		if s.pending == nil {
			s.pending = make(map[reductionKey]*reductionSample)
		}
		key.name = strings.Clone(name)
		p = &reductionSample{dst: a, index: index, first: strings.Clone(text)}
		s.pending[key] = p
	}
	return p, nil
}

func (r *run) deferSample(a *accumulator, m *metric, index int, name, text string, v float64) error {
	p, err := r.pendingSample(a, m, index, name, text)
	if err != nil {
		return err
	}
	p.seen++
	p.different = p.different || text != p.first
	if !r.excluded {
		p.n++
		p.sum += v
	}
	return nil
}

func (r *run) finishReductions() error {
	for _, s := range r.streamOrder {
		if err := r.env.Context.Err(); err != nil {
			return err
		}
		for key, p := range s.pending {
			if err := r.env.Context.Err(); err != nil {
				return err
			}
			if p.hasNaN && !p.hasValue {
				if err := p.dst.compareExtremum(r, key.metric, "NaN"); err != nil {
					return err
				}
			}
			if p.n == 0 {
				continue
			}
			// Constant text columns accept only decimals. A different spelling,
			// including an invalid or missing cell, proves that the column varies.
			if !r.env.FloatColumns[key.name] && !p.different && p.seen == s.rows {
				continue
			}
			dst, err := p.dst.sumPart(r, key.metric, p.index, key.name)
			if err != nil {
				return err
			}
			dst.n += p.n
			dst.sum += p.sum
			dst.varied = true
		}
		for dst, t := range s.totals {
			if err := r.env.Context.Err(); err != nil {
				return err
			}
			sum, n := t.sum, t.n
			if !s.varying {
				sum, n = t.total(t.kind)
			}
			dst.sum += sum
			dst.n += n
		}
	}
	return nil
}

// Record group membership even for integer blocks. They can settle the
// interpretation of text from an earlier or later block in the same stream.
func (r *run) columnStreams(b *store.ColumnBlock, s store.Selection, c *columnGroups) (store.Vector, error) {
	streams, err := b.Column("_stream")
	if err != nil {
		return streams, err
	}
	if id, ok := streams.Constant(); ok && c.single != nil {
		return streams, r.selectStream(id, c.single, s.Len())
	}
	for i := range s.Len() {
		if i%256 == 0 && r.env.Context.Err() != nil {
			return streams, r.env.Context.Err()
		}
		row := s.At(i)
		if err := r.selectStream(streams.At(row), c.group(i, row), 1); err != nil {
			return streams, err
		}
	}
	return streams, nil
}

// Numeric selectors spanning several fields or a condition still need
// source-column evidence after selection. Materialize the same projected
// rows as Apply, retaining the block only for this call. Keep specialized
// count and time reducers on their existing eligibility paths.
func (r *run) prepareNumericRows() bool {
	if !r.needsStreams() || len(r.keys) == 1 && r.keys[0].name == "_time" {
		return false
	}
	needs := []string{"_stream"}
	all := false
	for _, k := range r.keys {
		needs = append(needs, k.name)
	}
	for i := range r.metrics {
		m := &r.metrics[i]
		switch m.kind {
		case "sum", "avg", "rate_sum", "stddev", "min", "max", "median", "quantile":
		default:
			return false
		}
		for _, f := range m.fields {
			all = all || f.prefix
			needs = append(needs, f.name)
		}
		if m.filter != nil {
			all = all || m.filter.Fields == nil
			needs = append(needs, m.filter.Fields...)
		}
	}
	if !all {
		r.numericNeeds = needs
	}
	return true
}

// Compare only with streams represented in this very batch. A different
// grouping key selects row semantics without ever interning that group.
// Do this even after a spelling has varied: a later key can still invalidate
// the entire deferred column.
func (r *run) checkVariation(id string, get func(string) (string, error), timestamp func() (int64, error)) error {
	s := r.streams[id]
	if s == nil || s.sourceBatch != r.sourceBatch || s.varying {
		return nil
	}
	for i, k := range r.keys {
		if k.name == "_time" {
			ns, err := timestamp()
			if err != nil {
				return err
			}
			if k.bucketTime(ns) != s.first.time {
				return r.markVarying(s)
			}
			continue
		}
		x, err := get(k.name)
		if err != nil {
			return err
		}
		if k.value(x) != s.first.labels[i] {
			return r.markVarying(s)
		}
	}
	for key, p := range s.pending {
		if p.different || p.seen != s.rows || r.env.FloatColumns[key.name] {
			continue
		}
		x, err := get(key.name)
		if err != nil {
			return err
		}
		if x != p.first {
			p.different = true
		}
	}
	return nil
}

func (r *run) CheckSourceRows(rows []ql.Row, streamIDs []string) error {
	for i, row := range rows {
		if i%256 == 0 && r.env.Context.Err() != nil {
			return r.env.Context.Err()
		}
		id := row.Fields["_stream"]
		if streamIDs != nil {
			id = streamIDs[i]
		}
		if err := r.checkVariation(id, func(k string) (string, error) {
			return row.Fields[k], nil
		}, func() (int64, error) { return row.Time, nil }); err != nil {
			return err
		}
	}
	return nil
}

func (r *run) CheckSourceColumns(b *store.ColumnBlock, s store.Selection) error {
	all, err := b.SelectTime(r.env.Start, r.env.End)
	if err != nil || all.Len() == s.Len() || s.Len() == 0 {
		return err
	}
	streams, err := b.Column("_stream")
	if err != nil {
		return err
	}
	matched := 0
	for i := range all.Len() {
		if i%256 == 0 && r.env.Context.Err() != nil {
			return r.env.Context.Err()
		}
		row := all.At(i)
		if matched < s.Len() && s.At(matched) == row {
			matched++
			continue
		}
		if err := r.checkVariation(streams.At(row), func(k string) (string, error) {
			v, err := b.Column(k)
			if err != nil {
				return "", err
			}
			return v.At(row), nil
		}, func() (int64, error) {
			times, err := b.Times()
			if err != nil {
				return 0, err
			}
			return times[row], nil
		}); err != nil {
			return err
		}
	}
	return nil
}
