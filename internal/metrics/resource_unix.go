//go:build darwin || linux || freebsd || openbsd

package metrics

import "golang.org/x/sys/unix"

func appendResourceUsage(r *Report) {
	var usage unix.Rusage
	if unix.Getrusage(unix.RUSAGE_SELF, &usage) == nil {
		r.Counter("process_cpu_seconds_total", "User and system CPU time used by this process in seconds.", float64(usage.Utime.Nano()+usage.Stime.Nano())/1e9)
	}
	var limits unix.Rlimit
	if unix.Getrlimit(unix.RLIMIT_NOFILE, &limits) == nil && limits.Cur != unix.RLIM_INFINITY {
		r.Gauge("process_max_fds", "Soft limit on open file descriptors for this process.", limits.Cur)
	}
}
