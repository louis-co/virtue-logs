package metrics

import (
	"os"
	"path"
	"slices"
	"strings"
)

func (s *processSamples) readCPUGroup(proc *os.Root, groupPath string) {
	member, v2 := cpuMember(readText(proc, "self/cgroup", 64<<10))
	if member == "" {
		return
	}
	dir, ok := cpuMount(member, v2, readText(proc, "self/mountinfo", 1<<20))
	if !ok {
		return
	}
	groups, err := os.OpenRoot(groupPath)
	if err != nil {
		return
	}
	defer groups.Close()
	// Never open an absolute path supplied by procfs. OpenRoot also
	// prevents nested symlinks from escaping the cgroup filesystem.
	root, err := groups.OpenRoot(dir)
	if err != nil {
		return
	}
	defer root.Close()
	key, scale := "throttled_time", 1e9 // v1 uses nanoseconds
	if v2 {
		key, scale = "throttled_usec", 1e6
	}
	if n, ok := scalar(readText(root, "cpu.stat", 64<<10), key, ""); ok {
		s.counter("process_cgroup_cpu_throttled_seconds_total", "Accumulated CPU quota throttling time in this process's cgroup, in seconds.", float64(n)/scale)
	}
	if v2 {
		cpu := readText(root, "cpu.pressure", 4096)
		if n, ok := pressure(cpu, "some"); ok {
			s.counter("process_pressure_cpu_waiting_seconds_total", "Cgroup time with at least one runnable task waiting for CPU, in seconds.", n)
		}
		if n, ok := pressure(cpu, "full"); ok {
			s.counter("process_pressure_cpu_stalled_seconds_total", "Cgroup time with all non-idle tasks waiting for CPU, in seconds.", n)
		}
	}
}

// A hybrid system may still delegate the CPU controller to v1. Do not
// substitute an unrelated mount root if the process's own group is hidden.
func cpuMember(text string) (string, bool) {
	var unified string
	for line := range strings.SplitSeq(text, "\n") {
		f := strings.SplitN(line, ":", 3)
		if len(f) != 3 {
			continue
		}
		if slices.Contains(strings.Split(f[1], ","), "cpu") {
			if absolute(f[2]) {
				return f[2], false
			}
			return "", false
		}
		if f[0] == "0" && f[1] == "" && absolute(f[2]) {
			unified = f[2]
		}
	}
	return unified, true
}

func absolute(p string) bool {
	return path.IsAbs(p) && path.Clean(p) == p && !strings.ContainsRune(p, 0)
}

var mountUnescape = strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)

// Mount fields 4 and 5 are the mounted subtree and mount point. Match
// complete components and prefer the most specific visible subtree.
func cpuMount(member string, v2 bool, mounts string) (string, bool) {
	const base = "/sys/fs/cgroup"
	var dir string
	best := 0
	for line := range strings.SplitSeq(mounts, "\n") {
		pre, post, ok := strings.Cut(line, " - ")
		if !ok || !strings.HasPrefix(post, "cgroup") {
			continue
		}
		f := strings.Fields(post)
		if len(f) < 3 || v2 && f[0] != "cgroup2" || !v2 && (f[0] != "cgroup" || !slices.Contains(strings.Split(f[2], ","), "cpu")) {
			continue
		}
		fields := strings.Fields(pre)
		if len(fields) < 6 {
			continue
		}
		tree, point := mountUnescape.Replace(fields[3]), mountUnescape.Replace(fields[4])
		if !absolute(point) || !absolute(tree) || len(tree) <= best ||
			point != base && !strings.HasPrefix(point, base+"/") ||
			tree != "/" && member != tree && !strings.HasPrefix(member, tree+"/") {
			continue
		}
		best = len(tree)
		dir = path.Join(".", strings.TrimPrefix(point, base), strings.TrimPrefix(member, tree))
		dir = strings.TrimPrefix(dir, "/")
		if dir == "" {
			dir = "."
		}
	}
	return dir, best > 0
}

func pressure(text, kind string) (float64, bool) {
	for line := range strings.SplitSeq(text, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 || fields[0] != kind {
			continue
		}
		for _, value := range fields[1:] {
			if total, ok := strings.CutPrefix(value, "total="); ok {
				n, valid := unsigned(total)
				return float64(n) / 1e6, valid
			}
		}
	}
	return 0, false
}
