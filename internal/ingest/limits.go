package ingest

import (
	"context"
	"runtime"
	"time"

	"github.com/louis-co/open-vlogs/internal/admission"
)

func (s *Server) Capacity() int {
	if s.MaxConcurrent > 0 {
		return s.MaxConcurrent
	}
	return 2 * runtime.GOMAXPROCS(0)
}
func (s *Server) enter(ctx context.Context) error {
	wait := s.MaxQueueDuration
	if wait <= 0 {
		wait = time.Minute
	}
	return s.gate.Enter(ctx, s.Capacity(), wait)
}
func (s *Server) Queue() admission.Stats { return s.gate.Stats() }

// EnableSmallCommits lets fully parsed, small local writes share a WAL sync
// without occupying all the parser slots. An explicit limit always bounds
// entire requests. Configure once, before starting the listeners.
func (s *Server) EnableSmallCommits() {
	if s.MaxConcurrent == 0 {
		s.smallCommits = make(chan struct{}, 32)
	}
}

func (s *Server) SmallCommits() (active, capacity int) {
	return len(s.smallCommits), cap(s.smallCommits)
}
