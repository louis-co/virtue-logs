package search

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"math"
	"net/url"
	"slices"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

type liveSource interface {
	Subscribe(context.Context, logdata.Tenant) (store.Subscription, error)
}

type tailOptions struct {
	start          int64
	delay, refresh time.Duration
}

func parseTailOptions(v url.Values, at time.Time) (tailOptions, error) {
	history, delay, refresh := 5*time.Second, 5*time.Second, time.Second
	for key, target := range map[string]*time.Duration{"start_offset": &history, "offset": &delay, "refresh_interval": &refresh} {
		if raw := v.Get(key); raw != "" {
			d, err := durationParam(raw)
			if err != nil || d < 0 {
				return tailOptions{}, errors.New("invalid tail duration")
			}
			*target = d
		}
	}
	if refresh < 10*time.Millisecond {
		return tailOptions{}, errors.New("refresh_interval must be at least 10ms")
	}
	// The initial window ends at the delayed delivery boundary. The same
	// snapshot must also retain younger events until they become eligible,
	// even with start_offset=0. Later commits come from Updates exactly once.
	now := at.UnixNano()
	if invalidTimeShift(now, int64(delay)) || invalidTimeShift(now-int64(delay), int64(history)) {
		return tailOptions{}, errors.New("tail window starts outside the supported timestamp range")
	}
	start := now - int64(delay) - int64(history)
	return tailOptions{start: start, delay: delay, refresh: refresh}, nil
}

// A tail has a single owner. Queue raw rows until their source timestamps
// reach the delivery boundary. A pipe which rewrites _time must not bring
// data forward, and policies and now() must use the actual delivery clock.
type tailBuffer struct {
	plan   *Plan
	queued []ql.Row
	used   int64
}

const tailOverlap = 5 * time.Second

func (b *tailBuffer) add(rows []ql.Row) error {
	p := b.plan
	for i, r := range rows {
		if i%512 == 0 {
			if err := p.env.Context.Err(); err != nil {
				return err
			}
		}
		shifted, ok := p.shiftedTime(r.Time)
		if !ok || p.Request.Start != 0 && shifted < p.Request.Start || p.Request.End != 0 && shifted >= p.Request.End {
			continue
		}
		if !p.mayTail(r) {
			continue
		}
		if err := p.reserve(&b.used, estimate(r)); err != nil {
			return err
		}
		// Subscription updates are shared across readers. Snapshot fields
		// may also retain larger storage buffers.
		r.Fields = maps.Clone(r.Fields)
		detachValues(r)
		b.queued = append(b.queued, r)
	}
	return nil
}

// Never let a user predicate inspect a row before its access checks.
// Static restrictions can prune candidates before the memory reservation.
func (p *Plan) mayTail(r ql.Row) bool {
	rollingPolicy := false
	for _, f := range p.policies {
		if !f.MayMatch(r) {
			return false
		}
		rollingPolicy = rollingPolicy || f.Possible != nil
	}
	if rollingPolicy {
		return true
	}
	if p.offset != 0 || len(p.Request.Hidden) != 0 {
		r.Fields = maps.Clone(r.Fields)
		p.redact(r.Fields)
	}
	for _, f := range p.filters {
		if !f.MayMatch(r) {
			return false
		}
	}
	return p.shift(&r) && p.predicate.MayMatch(r)
}

// The released server rechecks the preceding five seconds on each tick.
// Reconsider only unmatched rows in that overlap. Equal timestamps are
// independent events, so no lossy timestamp or message deduplication is needed.
func (b *tailBuffer) deliver(now time.Time, delay time.Duration, firstStart int64, emit func([]ql.Row) error) error {
	p := b.plan
	*p.env.Elapsed = now.Sub(p.Request.Now)
	cutoff := now.Add(-delay).UnixNano()
	overlap := int64(math.MinInt64)
	if !invalidTimeShift(cutoff, int64(tailOverlap)) {
		overlap = cutoff - int64(tailOverlap)
	}
	var result []ql.Row
	var emitted int64
	collect := func(batch []ql.Row) error {
		if len(result)+len(batch) > 10000 {
			return errors.New("too many matching events between tail reads")
		}
		for _, row := range batch {
			if row.Fields["_time"] == "" {
				return errors.New("tail lost _time")
			}
			size := estimate(row)
			if err := p.reserve(&b.used, size); err != nil {
				return err
			}
			emitted += size
			detachValues(row)
			result = append(result, row)
		}
		return nil
	}
	// A subscription with side inputs must see changes to those inputs.
	// Compile once on the first eligible row of each tick, so an idle
	// subscription never scans storage. The history and overlap bounds
	// apply only to the outer events, not to the right side of a join.
	var tick *Plan
	if *p.subqueries == 0 {
		tick = p
	}
	keep := b.queued[:0]
	for i, r := range b.queued {
		if i%512 == 0 {
			if err := p.env.Context.Err(); err != nil {
				return err
			}
		}
		shifted, _ := p.shiftedTime(r.Time)
		if shifted > cutoff || shifted < firstStart {
			keep = append(keep, r)
			continue
		}
		if tick == nil {
			req := p.Request
			req.liveClock = nil
			req.Now = now
			req.filterTime = now.Add(-delay)
			req.memory = p.env.Memory.Child()
			defer req.memory.Release()
			var err error
			tick, err = Compile(p.env.Context, p.source, req)
			if err != nil {
				return err
			}
			defer func() {
				tick.Stats.Columns = nil
				p.Stats.Add(tick.Stats)
				p.Found += tick.Found
			}()
		}
		retry := p.needsDeliveryClock && shifted >= overlap
		size := estimate(r)
		candidate := r
		if retry {
			candidate.Fields = maps.Clone(r.Fields)
		}
		if err := p.reserve(&b.used, -size); err != nil {
			return err
		}
		n := len(result)
		if err := tick.accept([]ql.Row{candidate}, collect); err != nil {
			return err
		}
		if retry && n == len(result) {
			if err := p.reserve(&b.used, size); err != nil {
				return err
			}
			keep = append(keep, r)
		}
	}
	clear(b.queued[len(keep):])
	b.queued = keep
	if len(result) == 0 {
		return nil
	}
	slices.SortStableFunc(result, func(a, b ql.Row) int { return cmp.Compare(a.Time, b.Time) })
	if err := emit(result); err != nil {
		return err
	}
	return p.reserve(&b.used, -emitted)
}

func serveTail(ctx context.Context, w *reply, p *Plan, opts tailOptions) error {
	for _, s := range p.stages {
		if s.DropsTime || s.ChangesOrder || s.Finish != nil || s.Drain != nil || slices.Contains([]string{"head", "limit", "skip", "offset", "sample", "running_stats", "total_stats"}, s.Name) {
			return errors.New("tail only supports row-local pipes that retain _time")
		}
	}
	if logdata.Matches(p.Request.Hidden, "_time") {
		return errors.New("tail requires _time")
	}
	source, ok := p.source.(liveSource)
	if !ok {
		return errors.New("live tail is unavailable from this reader")
	}
	// Capture the next tick's overlap, even when start_offset is zero.
	start := opts.start
	end := p.Request.Now.Add(-opts.delay).UnixNano()
	if !invalidTimeShift(end, int64(tailOverlap)) {
		start = min(start, end-int64(tailOverlap))
	}
	if invalidTimeShift(start, int64(p.offset)) {
		return errors.New("tail time_offset puts the window outside the supported range")
	}
	start -= int64(p.offset)
	if start == 0 {
		start = 1 // timestamp zero is reserved for an absent storage bound
	}
	scan := p.Scan
	if scan.Start == 0 || scan.Start < start {
		scan.Start = start
	}
	// A relative predicate's upper bound advances. A fixed HTTP end
	// still applies, including when time_offset shifts the scan.
	if p.predicate.Possible != nil || slices.ContainsFunc(p.filters, func(f ql.Filter) bool { return f.Possible != nil }) {
		scan.End = p.Request.End
		if scan.End != 0 {
			if invalidTimeShift(scan.End, int64(p.offset)) || scan.End == int64(p.offset) {
				return errors.New("tail time_offset puts the end outside the supported range")
			}
			scan.End -= int64(p.offset)
		}
	}
	tail, err := source.Subscribe(ctx, p.Request.Tenant)
	if err != nil {
		return err
	}
	defer tail.Close()
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("X-Accel-Buffering", "no")
	w.Header().Add("Trailer", "X-Open-VLogs-Error")
	b := tailBuffer{plan: p}
	if err := tail.History(ctx, scan, b.add); err != nil {
		return err
	}
	buf := ndjsonWriter{out: w}
	emit := func(rows []ql.Row) error {
		if err := buf.writeRows(ctx, rows, p.Columns); err != nil {
			return err
		}
		w.Flush()
		return nil
	}
	if err := b.deliver(p.Request.liveClock(), opts.delay, opts.start, emit); err != nil {
		return err
	}
	w.Flush()
	ticker := time.NewTicker(opts.refresh)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := b.deliver(p.Request.liveClock(), opts.delay, math.MinInt64, emit); err != nil {
				return err
			}
		case batch, ok := <-tail.Updates():
			if !ok {
				return tail.Err()
			}
			if err := b.add(batch); err != nil {
				return err
			}
		}
	}
}
