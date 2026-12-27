package search

import (
	"context"
	"net/url"
	"runtime"
	"sync/atomic"
	"time"

	"github.com/louis-co/open-vlogs/internal/admission"
	"github.com/louis-co/open-vlogs/internal/logging"
	"github.com/louis-co/open-vlogs/internal/metrics"
)

type Totals struct {
	Found, Read, Blocks, Values, Bytes, Decoded, TimestampBytes                  metrics.Distribution
	ElapsedNanos, Slow, MemoryRejected, TimedOut, Tails                          atomic.Int64
	RowsFound, RowsRead, BlocksRead, BlocksSkipped, BytesRead, RawBytes, Partial atomic.Uint64
}

func (s *Server) Capacity() int {
	if s.MaxConcurrent > 0 {
		return s.MaxConcurrent
	}
	return max(4, runtime.GOMAXPROCS(0))
}
func (s *Server) Queue() admission.Stats { return s.gate.Stats() }
func (s *Server) enter(ctx context.Context) error {
	timeout := s.MaxQueueDuration
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	return s.gate.Enter(ctx, s.Capacity(), timeout)
}

// QueryLimit is the maximum number of bytes in a submitted LogsQL query.
func (s *Server) QueryLimit() int64 {
	limit := s.MaxQueryLen
	if limit <= 0 {
		limit = 16 << 10
	}
	return limit
}

// Limit the total bytes of each repeated parameter so splitting an extra
// filter across form and URL fields cannot bypass the budget.
func (s *Server) queryTooLong(v url.Values) bool {
	limit := s.QueryLimit()
	for _, key := range []string{"query", "extra_filters", "extra_stream_filters"} {
		var n int64
		for _, part := range v[key] {
			n += int64(len(part))
		}
		if n > limit {
			return true
		}
	}
	return false
}

func (s *Server) finish(out *reply, api string) {
	elapsed := time.Since(out.started)
	stats := &s.Totals
	stats.ElapsedNanos.Add(elapsed.Nanoseconds())
	var found int64
	var read uint64
	if p := out.plan; p != nil {
		found = p.Found
		read = p.Stats.RowsRead
		stats.RowsRead.Add(read)
		stats.RowsFound.Add(uint64(found))
		stats.BlocksRead.Add(p.Stats.BlocksRead)
		stats.BlocksSkipped.Add(p.Stats.BlocksSkipped)
		stats.BytesRead.Add(p.Stats.BytesRead)
		stats.RawBytes.Add(p.Stats.RawBytes)
		stats.Found.Observe(uint64(max(0, found)))
		stats.Read.Observe(read)
		stats.Blocks.Observe(p.Stats.BlocksRead)
		stats.Values.Observe(p.Stats.ValuesRead)
		stats.Bytes.Observe(p.Stats.BytesRead)
		stats.Decoded.Observe(p.Stats.RawBytes)
		stats.TimestampBytes.Observe(p.Stats.TimestampBytes)
		if p.Stats.Partial {
			stats.Partial.Add(1)
		}
	}
	if api != "tail" && s.LogSlowDuration > 0 && elapsed >= s.LogSlowDuration {
		stats.Slow.Add(1)
		// Query literals, filters and tenant data can include secrets.
		logging.Warnf("slow query endpoint=%s duration=%s rows_read=%d rows_found=%d", api, elapsed, read, found)
	}
}
