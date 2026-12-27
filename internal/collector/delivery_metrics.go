package collector

import (
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/louis-co/open-vlogs/internal/metrics"
)

// Queue.mu protects the counters, including against concurrent scrapes.
// Keep only numeric status codes. Neither URLs nor error text belong here.
type deliveryCounters struct {
	success, errors, retries uint64
	otherStatus              map[int]uint64
	blocksSent, rateLimited  uint64
	sendSeconds              float64
}

// Record each completed receiver attempt after checking claim cancellation.
// A local read, credential or mirror-marker failure has no HTTP outcome.
// firstRequest belongs to one worker and one (possibly coalesced) block.
func (c *deliveryCounters) record(reply response, firstRequest time.Time, success, drop bool) {
	if reply.started.IsZero() {
		return
	}
	switch {
	case success:
		c.success++
	case reply.status == 0:
		c.errors++
	default:
		if c.otherStatus == nil {
			c.otherStatus = make(map[int]uint64)
		}
		c.otherStatus[reply.status]++
	}
	// Like vlagent, account for retry delays when the send loop ends.
	// Retrying local spool cleanup must never count another delivery.
	if success || drop {
		c.sendSeconds += time.Since(firstRequest).Seconds()
	}
}

func (c *deliveryCounters) appendMetrics(r *metrics.Report, id string) {
	requests := func(code string, n uint64) {
		r.Counter("vlagent_remotewrite_requests_total", "Receiver HTTP responses by status, grouping successes as 2XX.", n, "url", id, "status_code", code)
	}
	requests("2XX", c.success)
	for _, status := range slices.Sorted(maps.Keys(c.otherStatus)) {
		requests(strconv.Itoa(status), c.otherStatus[status])
	}
	r.Counter("vlagent_remotewrite_errors_total", "Receiver transport failures without an HTTP response.", c.errors, "url", id)
	r.Counter("vlagent_remotewrite_retries_count_total", "Retries started after a failed receiver request.", c.retries, "url", id)
	r.Counter("vlagent_remotewrite_blocks_sent_total", "Compressed blocks confirmed by a receiver.", c.blocksSent, "url", id)
	r.Counter("vlagent_remotewrite_send_duration_seconds_total", "Time spent sending completed blocks including retry delays.", c.sendSeconds, "url", id)
	r.Counter("vlagent_remotewrite_rate_limit_reached_total", "Send attempts delayed by the destination rate limit.", c.rateLimited, "url", id)
}
