package search

import (
	"github.com/louis-co/open-vlogs/internal/membudget"
	"github.com/louis-co/open-vlogs/internal/ql"
)

// DefaultQueryMemory matches half of the default 60% memory allowance.
// If neither the host nor the runtime reports a limit, allow one full
// default blocking stage across all queries.
func DefaultQueryMemory(total int64) int64 {
	if total <= 0 {
		return 256 << 20
	}
	return max(1, total/10*3+total%10*3/10)
}

func (s *Server) MemoryPool() *ql.MemoryPool {
	s.memoryOnce.Do(func() {
		if s.SharedMemory == nil {
			s.SharedMemory = ql.NewMemoryPool(DefaultQueryMemory(membudget.AvailableRAM()))
		}
	})
	return s.SharedMemory
}

func (p *Plan) reserve(used *int64, delta int64) error {
	return p.env.Memory.Adjust(used, p.env.MaxBytes, delta)
}
