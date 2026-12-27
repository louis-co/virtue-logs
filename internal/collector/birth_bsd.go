//go:build darwin || freebsd

package collector

import (
	"os"
	"syscall"
)

func fileBirth(_ string, _ *os.File, info os.FileInfo) int64 {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return 0
	}
	return birthNanos(st.Birthtimespec.Unix())
}
