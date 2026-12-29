package logdata

import (
	"context"
	"sync/atomic"
)

type timeDropsKey struct{}

// TrackTimeDrops collects local storage rejections for one HTTP receipt.
// Parser metrics count normalized rows separately. Never infer a request's
// losses from global storage counters shared with other writers.
func TrackTimeDrops(ctx context.Context) (context.Context, *atomic.Int64) {
	n := new(atomic.Int64)
	return context.WithValue(ctx, timeDropsKey{}, n), n
}

// RecordTimeDrops only counts successful writes. Failed batches never
// contribute to the receipt's ingested count in the first place.
func RecordTimeDrops(ctx context.Context, n int) {
	if count, ok := ctx.Value(timeDropsKey{}).(*atomic.Int64); ok {
		count.Add(int64(n))
	}
}
