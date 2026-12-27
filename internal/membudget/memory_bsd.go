//go:build freebsd || openbsd

package membudget

import "golang.org/x/sys/unix"

func hostMemory() int64 {
	n, _ := unix.SysctlUint64("hw.physmem")
	return int64(n)
}
