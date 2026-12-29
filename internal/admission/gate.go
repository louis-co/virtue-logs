// Package admission provides separate bounded execution slots for readers
// and writers. A queued upload consumes no decompression or parsing state.
package admission

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

var ErrTimeout = errors.New("admission queue timed out")

type Gate struct {
	once                                       sync.Once
	slots                                      chan struct{}
	waiting, queued, timeouts, elapsed, active atomic.Int64
}

type Stats struct {
	Active, Waiting, Queued, Timeouts int64
	QueueTime                         time.Duration
}

// Enter must be paired with Leave on success. Limit is read once, on the
// first call. No timer is allocated when a slot is immediately available.
func (g *Gate) Enter(ctx context.Context, limit int, wait time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	g.once.Do(func() { g.slots = make(chan struct{}, max(1, limit)) })
	select {
	case g.slots <- struct{}{}:
		g.active.Add(1)
		return nil
	default:
	}
	g.waiting.Add(1)
	g.queued.Add(1)
	start := time.Now()
	defer func() {
		g.waiting.Add(-1)
		g.elapsed.Add(int64(time.Since(start)))
	}()
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case g.slots <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-g.slots
			return err
		}
		g.active.Add(1)
		return nil
	case <-timer.C:
		g.timeouts.Add(1)
		return ErrTimeout
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Full is a snapshot for callers already holding a slot. It is only a
// scheduling hint, never a substitute for Enter.
func (g *Gate) Full() bool { return len(g.slots) == cap(g.slots) }

func (g *Gate) Leave() { g.active.Add(-1); <-g.slots }
func (g *Gate) Stats() Stats {
	return Stats{Active: g.active.Load(), Waiting: g.waiting.Load(), Queued: g.queued.Load(), Timeouts: g.timeouts.Load(), QueueTime: time.Duration(g.elapsed.Load())}
}
