// Package membudget detects the memory available to this process for sizing caches.
package membudget

import (
	"io/fs"
	"math"
	"path"
	"runtime/debug"
	"strconv"
	"strings"
)

// AvailableRAM returns the smallest known host, cgroup or positive Go memory
// limit, or zero when unknown. A negative argument only queries the runtime.
func AvailableRAM() int64 {
	total := hostMemory()
	if limit := debug.SetMemoryLimit(-1); limit > 0 && limit < math.MaxInt64 && (total == 0 || limit < total) {
		total = limit
	}
	return total
}

// Read the process cgroup and its ancestors. A nested child may report
// "max" while an owner cgroup is constrained. Support unified and legacy
// layouts as well as container namespaces rooted at the current group.
func cgroupMemory(root fs.FS, membership string) int64 {
	var limit int64
	read := func(name string) {
		data, err := fs.ReadFile(root, name)
		if err != nil {
			return
		}
		n, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
		if err == nil && n > 0 && n < 1<<60 && (limit == 0 || n < limit) {
			limit = n
		}
	}
	read("memory.max")
	read("memory/memory.limit_in_bytes")
	for line := range strings.SplitSeq(membership, "\n") {
		fields := strings.SplitN(line, ":", 3)
		if len(fields) != 3 {
			continue
		}
		dir := strings.TrimPrefix(path.Clean("/"+fields[2]), "/")
		v2 := fields[0] == "0" && fields[1] == ""
		if !v2 && !strings.Contains(","+fields[1]+",", ",memory,") {
			continue
		}
		for dir != "" && dir != "." {
			if v2 {
				read(path.Join(dir, "memory.max"))
			} else {
				read(path.Join("memory", dir, "memory.limit_in_bytes"))
			}
			dir = path.Dir(dir)
		}
	}
	return limit
}
