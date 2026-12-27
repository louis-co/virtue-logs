package admission

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestCancelAndSaturate(t *testing.T) {
	var g Gate
	acquire := func(ctx context.Context) error { return g.Enter(ctx, 1, 20*time.Millisecond) }
	if err := acquire(t.Context()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if !errors.Is(acquire(ctx), context.Canceled) {
		t.Fatal("expected cancellation")
	}
	if !errors.Is(acquire(t.Context()), ErrTimeout) {
		t.Fatal("expected timeout")
	}
	stats := g.Stats()
	if stats.Active != 1 || stats.Waiting != 0 || stats.Queued != 1 || stats.Timeouts != 1 || stats.QueueTime <= 0 {
		t.Fatal(stats)
	}
	g.Leave()
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Go(func() {
			if err := g.Enter(t.Context(), 1, time.Second); err != nil {
				t.Error(err)
				return
			}
			if g.Stats().Active != 1 {
				t.Error("slot overcommitted")
			}
			g.Leave()
		})
	}
	wg.Wait()
	if stats = g.Stats(); stats.Active != 0 || stats.Waiting != 0 || stats.Timeouts != 1 {
		t.Fatal(stats)
	}
}
