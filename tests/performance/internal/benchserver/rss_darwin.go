package benchserver

import (
	"os"
	"syscall"
)

func peakRSS(p *os.ProcessState) int64 {
	if p == nil {
		return 0
	}
	r, ok := p.SysUsage().(*syscall.Rusage)
	if !ok {
		return 0
	}
	return int64(r.Maxrss)
}
