package metrics

import (
	"bufio"
	"bytes"
	"io"
	"os"
	"strconv"
	"strings"
)

// Keep parsers platform-independent so the Linux inputs can be exercised
// with snapshots elsewhere. Roots are fixed by AppendProcess, never flags.
func linuxSamples(procPath, groupPath string) processSamples {
	proc, err := os.OpenRoot(procPath)
	if err != nil {
		return nil
	}
	defer proc.Close()
	var s processSamples
	if n, ok := unsigned(strings.TrimSpace(readText(proc, "sys/vm/max_map_count", 64))); ok && n > 0 {
		s.gauge("vm_max_map_count", "Linux per-process limit on virtual memory areas.", n)
	}
	if all, files, ok := mapCounts(proc); ok {
		s.gauge("open_vlogs_process_mapped_areas", "Virtual memory areas in this process, including anonymous mappings.", all)
		s.gauge("vm_mmapped_files", "File-backed mappings in this process, counting each mapped area separately.", files)
	}
	if n, ok := countDescriptors(proc); ok {
		s.gauge("process_open_fds", "Open file descriptors observed while sampling this process.", n)
	}
	status := readText(proc, "self/status", 256<<10)
	for _, field := range []struct{ key, name, help string }{
		{"VmSize:", "process_virtual_memory_bytes", "Virtual memory size of this process in bytes."},
		{"VmRSS:", "process_resident_memory_bytes", "Resident memory of this process in bytes."},
		{"RssAnon:", "process_resident_memory_anon_bytes", "Anonymous resident memory of this process in bytes."},
	} {
		if n, ok := scalar(status, field.key, "kB"); ok && n <= ^uint64(0)/1024 {
			s.gauge(field.name, field.help, n*1024)
		}
	}
	if n, ok := scalar(status, "Threads:", ""); ok {
		s.gauge("process_num_threads", "Current thread count of this process.", n)
	}
	if n, ok := scalar(readText(proc, "meminfo", 64<<10), "MemTotal:", "kB"); ok && n <= ^uint64(0)/1024 {
		s.gauge("process_memory_host_bytes", "Total physical memory reported in Linux MemTotal, in bytes.", n*1024)
	}
	if n, ok := pressure(readText(proc, "pressure/cpu", 4096), "some"); ok {
		s.counter("open_vlogs_host_pressure_cpu_waiting_seconds_total", "Host time with at least one runnable task waiting for CPU, in seconds.", n)
	}
	s.readCPUGroup(proc, groupPath)
	return s
}

func readText(root *os.Root, name string, limit int64) string {
	file, err := root.Open(name)
	if err != nil {
		return ""
	}
	defer file.Close()
	b, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil || int64(len(b)) > limit {
		return ""
	}
	return string(b)
}

func unsigned(s string) (uint64, bool) {
	n, err := strconv.ParseUint(s, 10, 64)
	return n, err == nil
}

// scalar accepts one complete key, unsigned value and optional unit.
func scalar(text, key, unit string) (uint64, bool) {
	var n uint64
	found := false
	for line := range strings.SplitSeq(text, "\n") {
		if !strings.HasPrefix(line, key) {
			continue
		}
		f := strings.Fields(line)
		if len(f) == 0 || f[0] != key {
			continue
		}
		if found || unit == "" && len(f) != 2 || unit != "" && (len(f) != 3 || f[2] != unit) {
			return 0, false
		}
		n, found = unsigned(f[1])
		if !found {
			return 0, false
		}
	}
	return n, found
}

// Process maps can be large. Read one line at a time and reject a short
// final line, an overlong record or an incomplete scan instead of silently
// undercounting when the process is closest to its limit.
func mapCounts(proc *os.Root) (int, int, bool) {
	file, err := proc.Open("self/maps")
	if err != nil {
		return 0, 0, false
	}
	defer file.Close()
	const maxBytes = 64 << 20
	source := &io.LimitedReader{R: file, N: maxBytes + 1}
	reader := bufio.NewReaderSize(source, 16<<10)
	var all, files int
	for {
		line, err := reader.ReadSlice('\n')
		if err == io.EOF && len(line) == 0 {
			return all, files, all > 0
		}
		if err != nil || source.N == 0 {
			return 0, 0, false
		}
		// The fifth column is zero for anonymous memory. A path may
		// contain whitespace and is never retained or used as a label.
		var inode []byte
		fields := 0
		for part := range bytes.FieldsSeq(line) {
			fields++
			if fields == 1 && !bytes.Contains(part, []byte("-")) {
				return 0, 0, false
			}
			if fields == 5 {
				inode = part
				break
			}
		}
		n, ok := unsigned(string(inode))
		if !ok {
			return 0, 0, false
		}
		all++
		if n > 0 {
			files++
		}
	}
}

func countDescriptors(proc *os.Root) (int, bool) {
	dir, err := proc.Open("self/fd")
	if err != nil {
		return 0, false
	}
	defer dir.Close()
	n := 0
	for {
		names, err := dir.Readdirnames(128)
		n += len(names)
		if n > 1<<17 {
			return 0, false
		}
		if err == io.EOF {
			return n, true
		}
		if err != nil {
			return 0, false
		}
	}
}
