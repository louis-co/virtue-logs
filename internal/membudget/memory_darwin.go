package membudget

import "golang.org/x/sys/unix"

func hostMemory() int64 {
	n, _ := unix.SysctlUint64("hw.memsize")
	return int64(n)
}
