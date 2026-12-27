package ql

import (
	"errors"
	"fmt"
	"sync/atomic"
)

var ErrMemory = errors.New("query memory limit exceeded, narrow the time range or add a filter")
var errSharedMemory = fmt.Errorf("shared query memory exhausted, retry later: %w", ErrMemory)

// MemoryPool coordinates all concurrent plans served by one frontend.
type MemoryPool struct {
	limit          int64
	used, rejected atomic.Int64
}

func NewMemoryPool(limit int64) *MemoryPool {
	return &MemoryPool{limit: max(1, limit)}
}

func (p *MemoryPool) Limit() int64    { return p.limit }
func (p *MemoryPool) Used() int64     { return p.used.Load() }
func (p *MemoryPool) Rejected() int64 { return p.rejected.Load() }

// Reservation belongs to one serialized plan, including its compile phase.
// A child shares the pool but can release its scratch state independently.
// A nil reservation keeps the local stage limits for standalone compilers.
type Reservation struct {
	pool *MemoryPool
	held int64
}

func (p *MemoryPool) Begin() *Reservation { return &Reservation{pool: p} }

func (r *Reservation) Child() *Reservation {
	if r == nil {
		return nil
	}
	return r.pool.Begin()
}

func (r *Reservation) Release() {
	if r != nil && r.held > 0 {
		r.pool.used.Add(-r.held)
		r.held = 0
	}
}

// Adjust commits the stage and pool changes together. Check by subtraction
// before adding, even for very large user-specified limits. Negative deltas
// are for replacements and evictions from this same stage.
func (r *Reservation) Adjust(used *int64, limit, delta int64) error {
	if delta < -*used || delta > limit-*used {
		return ErrMemory
	}
	if r != nil && delta != 0 {
		if delta < -r.held {
			return ErrMemory
		}
		p := r.pool
		for {
			n := p.used.Load()
			if delta > p.limit-n {
				p.rejected.Add(1)
				return errSharedMemory
			}
			if p.used.CompareAndSwap(n, n+delta) {
				break
			}
		}
		r.held += delta
	}
	*used += delta
	return nil
}
