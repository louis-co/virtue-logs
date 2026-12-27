package membudget

import (
	"os"

	"golang.org/x/sys/unix"
)

func hostMemory() int64 {
	var total int64
	var info unix.Sysinfo_t
	if unix.Sysinfo(&info) == nil {
		total = int64(info.Totalram) * int64(info.Unit)
	}
	membership, _ := os.ReadFile("/proc/self/cgroup")
	limit := cgroupMemory(os.DirFS("/sys/fs/cgroup"), string(membership))
	if limit > 0 && (total <= 0 || limit < total) {
		return limit
	}
	return total
}
