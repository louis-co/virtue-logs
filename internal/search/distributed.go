package search

import (
	"context"
	"errors"
	"math"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/louis-co/open-vlogs/internal/aggregate"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/predicate"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

// CountRequest is the entire optional storage-side instruction. The scan
// separately pins tenant, columns, hints, half-open bounds and partial mode.
// Stats is empty for /hits. Never send an entire public query or a policy.
type CountRequest struct {
	Selector, Stats               string
	Extra, ExtraStream, HitFields []string
	Now                           int64
	Zone                          int
	Step, Offset                  time.Duration
	Labels, Values                int
}

// A source can negotiate reduction separately with each child. The raw
// callback applies the frontend's original filter and stage to older peers.
// Found counts only events arriving as partial states.
type countSource interface {
	ScanCounts(context.Context, logdata.Tenant, store.ScanOptions, CountRequest, func([]ql.Row) error, func([]ql.CountGroup) error) (found int64, err error)
}

func (q CountRequest) valid() bool {
	if q.Labels < 0 || q.Labels > ql.MaxCountFields || q.Values < 1 || q.Values > ql.MaxCountFields ||
		q.Step < 0 || q.Zone < -86400 || q.Zone > 86400 || q.Selector == "" ||
		len(q.Extra)+len(q.ExtraStream) > 64 || !utf8.ValidString(q.Selector) || !utf8.ValidString(q.Stats) {
		return false
	}
	if q.Stats == "" {
		if q.Step <= 0 || q.Values != 1 || len(q.HitFields) != q.Labels {
			return false
		}
		// Duplicate labels could expand a single large field many times.
		for i, k := range q.HitFields {
			if k == "" || slices.Contains(q.HitFields[:i], k) {
				return false
			}
		}
	} else if len(q.HitFields) != 0 {
		return false
	}
	n := len(q.Selector) + len(q.Stats)
	for _, list := range [][]string{q.HitFields, q.Extra, q.ExtraStream} {
		for _, s := range list {
			if !utf8.ValidString(s) {
				return false
			}
			n += len(s)
		}
	}
	return n <= 64<<10
}

func (p *Plan) countRequest() (countSource, CountRequest) {
	src, ok := p.source.(countSource)
	// The count protocol carries one clock. When an extra filter needs a
	// distinct wall clock, select raw rows and evaluate it on this node.
	if !ok || p.extraUsesWall || p.selector == "" || p.depth != 0 || *p.subqueries != 0 || p.Scan.Details || p.offset != 0 ||
		p.Request.liveClock != nil || p.Request.rangeOnly || p.Request.globalFilter != "" ||
		len(p.Request.Hidden)+len(p.Request.Policy) > 0 {
		return nil, CountRequest{}
	}
	// Relative predicates use the original evaluation clock and zone,
	// independently of storage clocks or the aligned HTTP bounds.
	_, zone := p.env.Now.Zone()
	return src, CountRequest{Selector: p.selector, Extra: p.Request.Extra, ExtraStream: p.Request.ExtraStream,
		Now: p.env.Now.UnixNano(), Zone: zone}
}

func (p *Plan) runDistributed(emit func([]ql.Row) error) (bool, error) {
	if p.countPipe == "" || len(p.stages) == 0 || p.stages[0].Counts == nil {
		return false, nil
	}
	src, q := p.countRequest()
	if src == nil {
		return false, nil
	}
	first := p.stages[0]
	q.Stats, q.Step, q.Offset = p.countPipe, p.env.Step, p.env.Offset
	q.Labels, q.Values = len(first.Groups), len(first.Metrics)
	if !q.valid() {
		return false, nil
	}
	for _, stage := range p.stages[1:] {
		switch stage.Name {
		case "query_stats", "blocks_count", "block_stats", "stream_context", "join", "union", "generate_sequence":
			return false, nil
		}
	}
	found, err := src.ScanCounts(p.env.Context, p.Request.Tenant, p.Scan, q, func(rows []ql.Row) error {
		return p.accept(rows, emit)
	}, first.Counts.MergeCounts)
	if err != nil {
		return true, err
	}
	p.Found += found
	return true, p.finish(emit)
}

func (p *Plan) distributedHits(h *histogram) (bool, error) {
	if len(p.stages) != 0 {
		return false, nil
	}
	src, q := p.countRequest()
	if src == nil {
		return false, nil
	}
	q.Step, q.Offset, q.HitFields = h.step, h.offset, h.fields
	q.Labels, q.Values = len(h.fields), 1
	if !q.valid() {
		return false, nil
	}
	found, err := src.ScanCounts(p.env.Context, p.Request.Tenant, p.Scan, q, func(rows []ql.Row) error {
		return p.accept(rows, h.rows)
	}, h.MergeCounts)
	p.Found += found
	return true, err
}

// PrepareCounts compiles only a predicate and a single explicitly additive
// reduction. A peer that cannot construct exactly this plan simply runs the
// original scan. In particular, a storage instruction cannot start an inner
// query. No output has been committed until this function succeeds.
func PrepareCounts(ctx context.Context, src Source, t logdata.Tenant, scan store.ScanOptions, q CountRequest) (func(func([]ql.CountGroup) error) (int64, error), bool) {
	if !q.valid() || scan.Details {
		return nil, false
	}
	now := time.Unix(0, q.Now).In(time.FixedZone("", q.Zone))
	// Intermediate maps are drained at 1 MiB between bounded batches.
	// Keep a hard stage limit too, independent of the public query budget.
	env := ql.Env{Context: ctx, Now: now, Tenant: t, Start: scan.Start, End: scan.End, Step: q.Step, Offset: q.Offset, MaxBytes: 64 << 20}
	env.Compile = func(s string) (ql.Filter, error) { return predicate.Compile(s, env) }
	pred, err := env.Compile(q.Selector)
	if err != nil {
		return nil, false
	}
	p := &Plan{source: src, Request: Request{Tenant: t, Now: now}, env: env, Scan: scan, predicate: pred}
	for i, list := range [][]string{q.Extra, q.ExtraStream} {
		for j, raw := range list {
			// Use the non-recursive constraint compiler. The clock on
			// this private plan is exactly the client filter clock.
			f, err := p.constraint(raw, i == 1, true, j)
			if err != nil {
				return nil, false
			}
			p.filters = append(p.filters, f)
		}
	}
	var reducer ql.CountReducer
	var columns func(*store.ColumnBlock, store.Selection) error
	var sink func([]ql.Row) error
	if q.Stats != "" {
		s, err := aggregate.Compile(q.Stats, env)
		if err != nil || s.Counts == nil || len(s.Groups) != q.Labels || len(s.Metrics) != q.Values {
			return nil, false
		}
		reducer, columns = s.Counts, s.ConsumeColumns
		p.add(s)
		sink = func([]ql.Row) error { return errors.New("unexpected rows in reduction") }
	} else {
		h := &histogram{fields: q.HitFields, step: q.Step, offset: q.Offset, series: map[string]*hitSeries{}, first: math.MaxInt64, last: math.MinInt64, maxBytes: env.MaxBytes}
		reducer, sink = h, h.rows
		if len(h.fields) <= 1 {
			columns = h.columns
		}
	}
	return func(emit func([]ql.CountGroup) error) (int64, error) {
		drain := func() error { return reducer.DrainCounts(false, emit) }
		raw := func(rows []ql.Row) error {
			// Bound the worst case of one distinct key per event even
			// when an older peer returns a full 8 MiB batch.
			for len(rows) > 0 {
				n, size := 0, 0
				for n < min(256, len(rows)) && size < ql.CountFlushBytes {
					size += rows[n].Size()
					n++
				}
				if err := p.accept(rows[:n], sink); err != nil {
					return err
				}
				if err := drain(); err != nil {
					return err
				}
				rows = rows[n:]
			}
			return nil
		}
		var err error
		if child, ok := src.(countSource); ok {
			var found int64
			found, err = child.ScanCounts(ctx, t, scan, q, raw, func(batch []ql.CountGroup) error {
				if err := reducer.MergeCounts(batch); err != nil {
					return err
				}
				return drain()
			})
			p.Found += found
		} else if db := p.columnSource(); db != nil && columns != nil {
			err = p.visitColumns(db, 0, func(b *store.ColumnBlock, s store.Selection) error {
				for start := 0; start < s.Len(); start += 256 {
					if err := columns(b, s.Slice(start, min(start+256, s.Len()))); err != nil {
						return err
					}
					if err := drain(); err != nil {
						return err
					}
				}
				return nil
			})
		} else {
			err = src.Scan(ctx, t, scan, raw)
		}
		if err == nil {
			err = reducer.DrainCounts(true, emit)
		}
		return p.Found, err
	}, true
}
