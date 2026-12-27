package ql

import (
	"errors"
	"math"
	"sync"
	"testing"
)

func TestReservationBounds(t *testing.T) {
	p := NewMemoryPool(math.MaxInt64)
	r := p.Begin()
	c := r.Child()
	var a, b int64
	if err := r.Adjust(&a, math.MaxInt64, math.MaxInt64-1); err != nil {
		t.Fatal(err)
	}
	if err := c.Adjust(&b, 10, 2); !errors.Is(err, ErrMemory) || b != 0 || p.Used() != math.MaxInt64-1 {
		t.Fatal("pool overflow", err)
	}
	if err := r.Adjust(&a, math.MaxInt64, 2); !errors.Is(err, ErrMemory) || a != math.MaxInt64-1 {
		t.Fatal("stage overflow", err)
	}
	if err := r.Adjust(&a, math.MaxInt64, math.MinInt64); !errors.Is(err, ErrMemory) || a != math.MaxInt64-1 {
		t.Fatal("underflow", err)
	}
	if err := r.Adjust(&a, math.MaxInt64, -1); err != nil {
		t.Fatal(err)
	}
	if err := c.Adjust(&b, 10, 2); err != nil || p.Used() != math.MaxInt64 {
		t.Fatal(err)
	}
	c.Release()
	c.Release()
	if p.Used() != a || p.Rejected() != 1 {
		t.Fatal(p.Used(), p.Rejected())
	}
	r.Release()
	if p.Used() != 0 {
		t.Fatal("leak")
	}
}

func TestReservationContention(t *testing.T) {
	p := NewMemoryPool(17)
	var ready, done sync.WaitGroup
	release := make(chan struct{})
	ready.Add(64)
	for range 64 {
		done.Go(func() {
			r := p.Begin()
			defer r.Release()
			var n int64
			_ = r.Adjust(&n, 10, 1)
			ready.Done()
			<-release
		})
	}
	ready.Wait()
	if p.Used() != 17 || p.Rejected() != 47 {
		t.Error(p.Used(), p.Rejected())
	}
	close(release)
	done.Wait()
	if p.Used() != 0 {
		t.Fatal(p.Used())
	}
}
