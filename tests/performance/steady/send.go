package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/louis-co/open-vlogs/tests/performance/internal/benchserver"
)

const maxRowBuffer = 1536 // allocation hint, verified with representative generated records

type latency struct {
	P50 float64 `json:"p50"`
	P95 float64 `json:"p95"`
	P99 float64 `json:"p99"`
	Max float64 `json:"max"`
}
type writeReport struct {
	Batches            int       `json:"batches"`
	Rows               int       `json:"ack_rows"`
	InputBytes         int64     `json:"input_bytes"`
	Fingerprint        string    `json:"ordered_batch_sha256"`
	InitialBufferBytes int64     `json:"producer_buffer_bytes"`
	Started            time.Time `json:"started_utc"`
	PrewarmMS          float64   `json:"prewarm_ms"`
	AckMS              float64   `json:"ack_ms"`
	AckRate            float64   `json:"ack_rows_per_second"`
	FlushMS            float64   `json:"flush_ms"`
	ThroughFlushRate   float64   `json:"through_flush_rows_per_second"`
	ExitMS             float64   `json:"through_shutdown_ms"`
	ExitRate           float64   `json:"through_shutdown_rows_per_second"`
	BatchMS            latency   `json:"batch_ms"`
	LagMS              *latency  `json:"schedule_lag_ms,omitempty"`
	OverrunMS          float64   `json:"overrun_ms,omitempty"`
	GeneratorStalls    int       `json:"generator_stalls"`
	ProducerWaitMS     float64   `json:"aggregate_generator_wait_ms"`
	BySecond           []int     `json:"ack_rows_by_second"`
	start              time.Time
}

func ms(d time.Duration) float64 { return round3(float64(d) / float64(time.Millisecond)) }
func speed(rows int, d time.Duration) float64 {
	if d <= 0 {
		return 0
	}
	return round3(float64(rows) / d.Seconds())
}

func distribution(sample []time.Duration) latency {
	if len(sample) == 0 {
		return latency{}
	}
	slices.Sort(sample)
	p := func(q int) float64 { return ms(sample[(q*len(sample)-1)/100]) }
	return latency{p(50), p(95), p(99), p(100)}
}

// Deadlines are anchored to one monotonic start. Every writer owns every
// W-th batch, so a slow response creates delay, never a dropped batch.
func deadline(seq, rate int) time.Duration {
	if rate == 0 {
		return 0
	}
	return time.Duration(seq) * time.Second / time.Duration(rate)
}

func waitFor(ctx context.Context, t time.Time) error {
	d := time.Until(t)
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *writeReport) finish() {
	if r.start.IsZero() {
		return
	}
	elapsed := time.Since(r.start)
	r.ExitMS = ms(elapsed)
	r.ExitRate = speed(r.Rows, elapsed)
}

type response struct {
	rows                        int
	duration, lag, finish, wait time.Duration
}

// send includes generation stalls once the small per-writer queues have
// been primed. HTTP latency and schedule delay are recorded separately.
func send(ctx context.Context, s *benchserver.Server, w *workloadSpec, c config) (r writeReport, err error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	prewarm := time.Now()
	stream := startBatchStream(ctx, w, c.Writers, queueDepthLimit, 0)
	r.PrewarmMS = ms(time.Since(prewarm))
	r.InitialBufferBytes = stream.bufferBudget
	responses := make([]response, w.numBatches)
	var wg sync.WaitGroup
	start := time.Now()
	r.start = start
	r.Started = start.UTC()
	for worker := range c.Writers {
		wg.Go(func() {
			for i := worker; i < w.numBatches; i += c.Writers {
				due := start.Add(deadline(i*c.Batch, c.Rate))
				if waitFor(ctx, due) != nil {
					return
				}
				item, _, wait, ok := stream.next(ctx, worker)
				if !ok || item.index != i {
					cancel(fmt.Errorf("missing batch %d", i))
					return
				}
				if item.err != nil {
					cancel(item.err)
					return
				}
				if len(item.payload) > item.rows*maxRowBuffer {
					cancel(errors.New("unexpected generator record width"))
					return
				}
				begin := time.Now()
				_, _, e := s.Call(ctx, insertPath, item.payload)
				end := time.Now()
				stream.recycle(worker, item.payload)
				if e != nil {
					cancel(fmt.Errorf("write batch %d: %w", i, e))
					return
				}
				responses[i] = response{item.rows, end.Sub(begin), begin.Sub(due), end.Sub(start), wait}
			}
		})
	}
	wg.Wait()
	ack := time.Now()
	stream.close()
	if err := context.Cause(ctx); err != nil {
		return r, err
	}
	// Flush immediately without waiting for the fingerprint and quantiles.
	_, _, err = s.Call(ctx, "/internal/force_flush", []byte{})
	stop := time.Now()
	if err != nil {
		return r, fmt.Errorf("force flush: %w", err)
	}
	r.Fingerprint, r.InputBytes = stream.fingerprint()
	latencies := make([]time.Duration, len(responses))
	var lags []time.Duration
	if c.Rate != 0 {
		lags = make([]time.Duration, len(responses))
	}
	r.BySecond = make([]int, int(ack.Sub(start)/time.Second)+1)
	var waiting time.Duration
	for i, v := range responses {
		if v.rows <= 0 {
			return r, fmt.Errorf("incomplete batch %d", i)
		}
		r.Batches++
		r.Rows += v.rows
		r.BySecond[v.finish/time.Second] += v.rows
		latencies[i] = v.duration
		if lags != nil {
			lags[i] = v.lag
		}
		if v.wait > 0 {
			waiting += v.wait
			r.GeneratorStalls++
		}
	}
	if r.Rows != c.Rows {
		return r, errors.New("acknowledged row count mismatch")
	}
	r.ProducerWaitMS = ms(waiting)
	r.BatchMS = distribution(latencies)
	if lags != nil {
		l := distribution(lags)
		r.LagMS = &l
		r.OverrunMS = ms(max(0, ack.Sub(start)-deadline(c.Rows, c.Rate)))
	}
	r.AckMS = ms(ack.Sub(start))
	r.AckRate = speed(r.Rows, ack.Sub(start))
	r.FlushMS = ms(stop.Sub(ack))
	r.ThroughFlushRate = speed(r.Rows, stop.Sub(start))
	return r, nil
}
