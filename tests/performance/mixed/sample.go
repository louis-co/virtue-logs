package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/louis-co/open-vlogs/tests/performance/internal/benchserver"
)

// Every arm replays exactly this sequence. A slow worker waits for its own
// outstanding response before issuing more requests, never dropping a slot.
var families = [...]string{"totals", "services", "latest", "phrase", "trace"}

type sample struct {
	start, finish, lag time.Duration
	status             int
	visible            int
	err                error
}

type percentiles struct {
	P50 float64 `json:"p50"`
	P95 float64 `json:"p95"`
	P99 float64 `json:"p99"`
	Max float64 `json:"max"`
}

type summary struct {
	Planned            int            `json:"planned"`
	Completed          int            `json:"completed"`
	OK                 int            `json:"ok"`
	Errors             int            `json:"errors"`
	Statuses           map[string]int `json:"status_counts"`
	FirstErrors        []string       `json:"first_errors,omitempty"`
	ElapsedMS          float64        `json:"elapsed_ms"`
	CompletedPerSecond float64        `json:"completed_per_s"`
	OKPerSecond        float64        `json:"ok_per_s"`
	Latency            *percentiles   `json:"successful_latency_ms"`
	Lag                *percentiles   `json:"schedule_lag_ms,omitempty"`
	ScheduledLatency   *percentiles   `json:"successful_scheduled_to_response_ms,omitempty"`
}

type mixedReport struct {
	Started        time.Time          `json:"barrier_utc"`
	Posts          summary            `json:"writes"`
	Reads          summary            `json:"reads"`
	ByQuery        map[string]summary `json:"reads_by_family"`
	DuringWrites   int                `json:"reads_started_before_writes_finished"`
	Overlap        int                `json:"successful_reads_overlapping_write_http"`
	OverlapLatency *percentiles       `json:"overlap_latency_ms"`
	Visible        int                `json:"max_live_rows_observed"`
	FirstLiveMS    *float64           `json:"first_observed_live_ms"`
	VisibleDuring  int                `json:"max_live_rows_observed_before_last_write_response"`
	Acked          int                `json:"acknowledged_rows"`
	AckRate        float64            `json:"ack_rows_per_s"`
	MixedMS        float64            `json:"mixed_ms"`
	DrainMS        float64            `json:"post_write_drain_ms"`
	FlushMS        float64            `json:"force_flush_ms"`
	ThroughFlushMS float64            `json:"through_flush_ms"`
	FlushRate      float64            `json:"through_flush_rows_per_s"`
	FlushStatus    int                `json:"force_flush_http_status"`
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
func perSecond(n int, d time.Duration) float64 {
	if d <= 0 {
		return 0
	}
	return float64(n) / d.Seconds()
}

func quantiles(values []time.Duration) *percentiles {
	if len(values) == 0 {
		return nil
	}
	slices.Sort(values)
	p := func(n int) float64 { return ms(values[(n*len(values)-1)/100]) }
	return &percentiles{P50: p(50), P95: p(95), P99: p(99), Max: p(100)}
}

func summarize(samples []sample, paced bool, elapsed time.Duration) (summary, time.Duration) {
	report := summary{Planned: len(samples), Statuses: map[string]int{}}
	var latency, lag, scheduled []time.Duration
	for _, v := range samples {
		if v.finish == 0 {
			continue
		}
		report.Completed++
		elapsed = max(elapsed, v.finish)
		key := strconv.Itoa(v.status)
		if v.status == 0 {
			key = "transport"
		}
		report.Statuses[key]++
		if paced {
			lag = append(lag, v.lag)
		}
		if v.err == nil {
			report.OK++
			latency = append(latency, v.finish-v.start)
			if paced {
				scheduled = append(scheduled, v.lag+v.finish-v.start)
			}
		} else {
			report.Errors++
			if len(report.FirstErrors) < 3 {
				report.FirstErrors = append(report.FirstErrors, v.err.Error())
			}
		}
	}
	report.ElapsedMS = ms(elapsed)
	report.CompletedPerSecond = perSecond(report.Completed, elapsed)
	report.OKPerSecond = perSecond(report.OK, elapsed)
	report.Latency = quantiles(latency)
	report.Lag = quantiles(lag)
	report.ScheduledLatency = quantiles(scheduled)
	return report, elapsed
}

// Count successful reads whose measured HTTP intervals intersect a
// successful write. Waiting between paced write waves is excluded.
func overlaps(writes, reads []sample) []time.Duration {
	var intervals []sample
	for _, w := range writes {
		if w.err == nil && w.finish > w.start {
			intervals = append(intervals, w)
		}
	}
	byStart := func(a, b sample) int { return cmp.Compare(a.start, b.start) }
	slices.SortFunc(intervals, byStart)
	sorted := slices.Clone(reads)
	slices.SortFunc(sorted, byStart)
	var result []time.Duration
	for _, q := range sorted {
		if q.err != nil || q.finish <= q.start {
			continue
		}
		for len(intervals) > 0 && intervals[0].finish <= q.start {
			intervals = intervals[1:]
		}
		if len(intervals) > 0 && intervals[0].start < q.finish {
			result = append(result, q.finish-q.start)
		}
	}
	return result
}

func due(i, n, workers int, d time.Duration) time.Duration {
	// The first and last waves land exactly at the two ends of the
	// requested interval, including when the last wave is incomplete.
	if n <= workers {
		return 0
	}
	return d * time.Duration(i/workers) / time.Duration((n-1)/workers)
}

func waitUntil(ctx context.Context, when time.Time) bool {
	if delay := time.Until(when); delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return false
		case <-timer.C:
		}
	}
	return ctx.Err() == nil
}

func (f *fixture) rowsInBatch(i int) int { return min(f.cfg.Batch, f.cfg.Rows-i*f.cfg.Batch) }

func (f *fixture) mix(ctx context.Context, s *benchserver.Server) (mixedReport, error) {
	cfg := f.cfg
	writes := make([]sample, len(f.batches))
	reads := make([]sample, cfg.Queries)
	forms := make(map[string][]byte)
	for name, q := range f.info.Queries {
		forms[name] = benchserver.Form(q)
	}
	posted := f.progress()
	var start time.Time
	barrier := make(chan struct{})
	var ready, done sync.WaitGroup
	launch := func(workers int, samples []sample, send func(int, *sample)) {
		for worker := range workers {
			ready.Add(1)
			done.Go(func() {
				ready.Done()
				<-barrier
				for i := worker; i < len(samples); i += workers {
					scheduled := due(i, len(samples), workers, cfg.Duration)
					if !waitUntil(ctx, start.Add(scheduled)) {
						return
					}
					record := &samples[i]
					record.start = time.Since(start)
					record.lag = record.start - scheduled
					send(i, record)
				}
			})
		}
	}
	launch(cfg.Writers, writes, func(i int, out *sample) {
		posted.submit(i, f.deltas[i])
		out.status, _, out.err = s.Call(ctx, insertPath, f.batches[i])
		out.finish = time.Since(start)
	})
	launch(cfg.Readers, reads, func(i int, out *sample) {
		name := families[i%len(families)]
		var raw []byte
		out.status, raw, out.err = s.Call(ctx, queryPath, forms[name])
		out.finish = time.Since(start)
		if out.err == nil {
			out.visible, out.err = f.validate(name, raw, posted)
		}
	})
	ready.Wait()
	start = time.Now()
	close(barrier)
	done.Wait()
	drained := time.Since(start)
	status, _, flushErr := s.Call(ctx, "/internal/force_flush", []byte{})
	flushed := time.Since(start)

	r := mixedReport{Started: start.UTC(), MixedMS: ms(drained), FlushMS: ms(flushed - drained),
		ThroughFlushMS: ms(flushed), FlushStatus: status, ByQuery: map[string]summary{}}
	var writeEnd, readEnd time.Duration
	r.Posts, writeEnd = summarize(writes, cfg.Duration > 0, 0)
	r.Reads, readEnd = summarize(reads, cfg.Duration > 0, 0)
	r.DrainMS = ms(drained - writeEnd)
	for i, w := range writes {
		if w.finish != 0 && w.err == nil {
			r.Acked += f.rowsInBatch(i)
		}
	}
	r.AckRate = perSecond(r.Acked, writeEnd)
	if flushErr == nil {
		r.FlushRate = perSecond(r.Acked, flushed)
	}
	for j, name := range families {
		var group []sample
		for i := j; i < len(reads); i += len(families) {
			q := reads[i]
			group = append(group, q)
			if q.err != nil || q.finish == 0 {
				continue
			}
			r.Visible = max(r.Visible, q.visible)
			if q.visible > 0 && (r.FirstLiveMS == nil || ms(q.finish) < *r.FirstLiveMS) {
				first := ms(q.finish)
				r.FirstLiveMS = &first
			}
			if q.start < writeEnd {
				r.DuringWrites++
			}
			if q.finish <= writeEnd {
				r.VisibleDuring = max(r.VisibleDuring, q.visible)
			}
		}
		// All families share the full read window, so their rates add up.
		r.ByQuery[name], _ = summarize(group, cfg.Duration > 0, readEnd)
	}
	both := overlaps(writes, reads)
	r.Overlap, r.OverlapLatency = len(both), quantiles(both)
	switch {
	case ctx.Err() != nil:
		return r, ctx.Err()
	case flushErr != nil:
		return r, fmt.Errorf("force flush: %w", flushErr)
	case r.Acked != cfg.Rows || r.Posts.OK != len(writes) || r.Reads.OK != len(reads):
		return r, errors.New("failed, invalid or missing requests")
	case r.Overlap == 0:
		return r, errors.New("no successful read overlapped a write request")
	case cfg.RequireLive && r.VisibleDuring == 0:
		return r, errors.New("population queries observed only the baseline during writes")
	}
	return r, nil
}
