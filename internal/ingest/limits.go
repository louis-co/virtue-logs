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
