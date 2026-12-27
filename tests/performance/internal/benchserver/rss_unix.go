//go:build linux || darwin

package benchserver

import (
	"os"
	"runtime"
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
	if runtime.GOOS == "darwin" {
		return int64(r.Maxrss)
	}
	return int64(r.Maxrss) * 1024
}
