package metrics

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

const unifiedMount = "104 22 0:25 / /sys/fs/cgroup rw,nosuid,nodev,noexec,relatime - cgroup2 cgroup rw\n"

func writeSnapshot(t testing.TB, root string, files map[string]string) {
	t.Helper()
	for name, contents := range files {
		p := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(p), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
}

func snapshot(root string) processSamples {
	return linuxSamples(filepath.Join(root, "proc"), filepath.Join(root, "groups"))
}

// This exact synthetic report also drives the real Prometheus and Grafana
// integration tests on systems without procfs or delegated controllers.
func TestLinuxProcessSamples(t *testing.T) {
	root := t.TempDir()
	writeSnapshot(t, root, map[string]string{
		"proc/sys/vm/max_map_count": "65530\n",
		"proc/meminfo":              "MemTotal:      4194304 kB\nMemFree: 42 kB\n",
		"proc/pressure/cpu":         "some avg10=0.53 avg60=0.41 avg300=0.09 total=4500000\n",
		"proc/self/status":          "Name:\tworker\nVmRSS:\t3072 kB\nVmSize: 8192 kB\nRssAnon: 2048 kB\nThreads: 9\n",
		"proc/self/fd/0":            "", "proc/self/fd/1": "", "proc/self/fd/2": "",
		"proc/self/maps": `00400000-00452000 r-xp 00000000 08:02 173521 /opt/example binary
00651000-00652000 r--p 00051000 08:02 173521 /opt/example binary (deleted)
00652000-00653000 rw-p 00000000 00:00 0
00653000-00873000 rw-p 00000000 00:00 0       [heap]
`,
		"proc/self/cgroup":                              "0::/example.slice/workload:42\n",
		"proc/self/mountinfo":                           unifiedMount,
		"groups/example.slice/workload:42/cpu.stat":     "usage_usec 840204\nnr_throttled 5\nthrottled_usec 1250000\n",
		"groups/example.slice/workload:42/cpu.pressure": "some avg10=0.81 avg60=0.69 avg300=0.10 total=750000\nfull avg10=0.71 avg60=0.51 avg300=0.08 total=62500\n",
	})
	s := snapshot(root)
	r := New(true, nil)
	s.appendTo(r)
	want, err := os.ReadFile("../../tests/monitoring/linux-snapshot.prom")
	if err != nil {
		t.Fatal(err)
	}
	if string(want) != string(r.Bytes()) {
		t.Fatalf("expected %s, got %s", want, r.Bytes())
	}
	r = New(true, []string{"site", "local"})
	s.appendTo(r)
	text := string(r.Bytes())
	if !strings.Contains(text, "# TYPE process_cgroup_cpu_throttled_seconds_total counter\n") ||
		!strings.Contains(text, "# TYPE vm_mmapped_files gauge\n") ||
		!strings.Contains(text, `vm_max_map_count{site="local"} 65530`) ||
		strings.Contains(text, "workload:42") || strings.Contains(text, "/opt/") {
		t.Fatal(text)
	}
}

func TestCPUMountsAndUnits(t *testing.T) {
	const legacyMount = "18 22 0:19 /tenant /sys/fs/cgroup/cpu,cpuacct rw shared:2 - cgroup cgroup rw,cpu,cpuacct\n"
	for _, tc := range []struct{ name, membership, mounts, file, value, want string }{
		{"v2 namespace root", "0::/", unifiedMount, "cpu.stat", "throttled_usec 0", "0"},
		{"hybrid uses v1", "0::/\n7:cpuacct,cpu:/tenant/jobs/api", unifiedMount + legacyMount, "cpu,cpuacct/jobs/api/cpu.stat", "nr_throttled 22\nthrottled_time 3500000000", "3.5"},
		{"v1 cpu only", "3:cpu:/tenant", legacyMount, "cpu,cpuacct/cpu.stat", "throttled_time 125000000", "0.125"},
		{"nested bind", "0::/system.slice/app", unifiedMount + "18 22 0:25 /system.slice /sys/fs/cgroup/inner\\040mount rw - cgroup2 cgroup rw", "inner mount/app/cpu.stat", "throttled_usec 12500", "0.0125"},
		{"wrong units", "0::/", unifiedMount, "cpu.stat", "throttled_time 3000000000", ""},
		{"incomplete", "0::/", unifiedMount, "cpu.stat", "usage_usec 4500", ""},
		{"negative", "0::/", unifiedMount, "cpu.stat", "throttled_usec -200", ""},
		{"invalid", "0::/", unifiedMount, "cpu.stat", "throttled_usec nonsense", ""},
		{"duplicate", "0::/", unifiedMount, "cpu.stat", "throttled_usec 1\nthrottled_usec 2", ""},
		{"mount mismatch", "7:cpu:/tenant2", legacyMount, "cpu,cpuacct/cpu.stat", "throttled_time 200", ""},
		{"wrong controller", "7:cpuacct:/tenant", legacyMount, "cpu,cpuacct/cpu.stat", "throttled_time 300", ""},
		{"no fallback to parent", "0::/hidden", unifiedMount, "cpu.stat", "throttled_usec 300", ""},
		{"missing mount", "0::/", "", "cpu.stat", "throttled_usec 300", ""},
		{"outside root", "0::/", strings.Replace(unifiedMount, "/sys/fs/cgroup", "/sys/fs/cgroup2", 1), "cpu.stat", "throttled_usec 300", ""},
		{"traversal", "0::/outside/..", unifiedMount, "cpu.stat", "throttled_usec 300", ""},
		{"relative", "0::relative", unifiedMount, "relative/cpu.stat", "throttled_usec 300", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			writeSnapshot(t, root, map[string]string{"proc/self/cgroup": tc.membership + "\n", "proc/self/mountinfo": tc.mounts, "groups/" + tc.file: tc.value + "\n"})
			r := New(false, nil)
			snapshot(root).appendTo(r)
			want := ""
			if tc.want != "" {
				want = "process_cgroup_cpu_throttled_seconds_total " + tc.want + "\n"
			}
			if string(r.Bytes()) != want {
				t.Fatalf("expected %q, got %q", want, r.Bytes())
			}
		})
	}
}

func TestOmitIncompleteOrEscapingSnapshots(t *testing.T) {
	root := t.TempDir()
	writeSnapshot(t, root, map[string]string{
		"proc/self/cgroup":          "0::/escape\n",
		"proc/self/mountinfo":       unifiedMount,
		"proc/sys/vm/max_map_count": "-1\n",
		"proc/self/status":          "Threads: -1\nVmRSS: 256 B\nRssAnon: 18446744073709551615 kB\n",
		"proc/pressure/cpu":         "some avg10=1 total=wrong\n",
		"groups/other/cpu.stat":     "throttled_usec 10\n",
		"outside/cpu.stat":          "throttled_usec 1000000\n",
	})
	if err := os.Symlink("../outside", filepath.Join(root, "groups/escape")); err != nil {
		t.Fatal(err)
	}
	const valid = "00001000-00002000 rw-p 00000000 00:00 0\n"
	for _, text := range []string{"", "not a map\n", valid + "unterminated", valid + strings.Repeat("x", 17<<10) + "\n"} {
		writeSnapshot(t, root, map[string]string{"proc/self/maps": text})
		if samples := snapshot(root); len(samples) != 0 {
			t.Fatalf("unexpected samples %v", samples)
		}
	}
	// A bad group does not suppress measurements from unrelated files.
	writeSnapshot(t, root, map[string]string{"proc/self/maps": valid, "proc/sys/vm/max_map_count": "32768\n"})
	if s := snapshot(root); len(s) != 3 {
		t.Fatalf("expected independent map gauges, got %v", s)
	}
}

func TestProcessMetricsPlatform(t *testing.T) {
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			r := New(false, nil)
			AppendProcess(r)
			text := string(r.Bytes())
			if runtime.GOOS != "linux" && (strings.Contains(text, "vm_max_map_count ") || strings.Contains(text, "vm_mmapped_files ") || strings.Contains(text, "cgroup_") || strings.Contains(text, "_pressure_") || strings.Contains(text, "_mapped_areas ")) {
				t.Errorf("unsupported Linux samples: %s", text)
			}
			if (runtime.GOOS == "linux" || runtime.GOOS == "darwin" || runtime.GOOS == "freebsd" || runtime.GOOS == "openbsd") && !strings.Contains(text, "process_cpu_seconds_total ") {
				t.Errorf("no native process CPU measurement: %s", text)
			}
		})
	}
	wg.Wait()
}

func TestSampleReuseAndExpiry(t *testing.T) {
	var c processSampler
	root := t.TempDir()
	writeSnapshot(t, root, map[string]string{"sys/vm/max_map_count": "1000\n"})
	if got := c.sample(root, ""); len(got) != 1 || got[0].value != uint64(1000) {
		t.Fatal("missing initial reading")
	}
	// Reader failures on the next refresh must not leave a stale gauge.
	if err := os.Remove(filepath.Join(root, "sys/vm/max_map_count")); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			r := New(false, []string{"agent", "local"})
			c.sample(root, "").appendTo(r)
			if string(r.Bytes()) != "vm_max_map_count{agent=\"local\"} 1000\n" {
				t.Error("cached reading changed or lost per-request labels")
			}
		})
	}
	wg.Wait()
	c.expires = time.Time{}
	if got := c.sample(root, ""); len(got) != 0 {
		t.Fatal("stale gauge after failed read")
	}
}

func TestNativeLinuxProcessMaps(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("requires live Linux procfs")
	}
	f, err := os.Open("/proc/self/maps")
	if err != nil {
		t.Skip("process maps are unavailable on this host")
	}
	f.Close()
	r := New(false, nil)
	AppendProcess(r)
	text := string(r.Bytes())
	if !strings.Contains(text, "open_vlogs_process_mapped_areas ") || !strings.Contains(text, "vm_mmapped_files ") {
		t.Fatal("expected process mapping gauges on a host with readable procfs")
	}
	if data, err := os.ReadFile("/proc/sys/vm/max_map_count"); err == nil {
		if n, ok := unsigned(strings.TrimSpace(string(data))); ok && n > 0 && !strings.Contains(text, "vm_max_map_count "+strings.TrimSpace(string(data))+"\n") {
			t.Fatal("mapping limit differs from Linux sysctl")
		}
	}
}
