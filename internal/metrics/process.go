package metrics

import (
	"runtime"
	"sync"
	"time"
)

// Procfs can be expensive on a process with thousands of mapped areas.
// Requests and metric pushes share only numeric samples, never paths,
// process text, labels or a previous scrape's rendered report.
type processSampler struct {
	sync.Mutex
	expires time.Time
	values  processSamples
}

var processCache processSampler

func (c *processSampler) sample(procPath, groupPath string) processSamples {
	c.Lock()
	defer c.Unlock()
	if time.Now().After(c.expires) {
		c.values = linuxSamples(procPath, groupPath)
		c.expires = time.Now().Add(5 * time.Second)
	}
	return c.values
}

type processSample struct {
	name, help string
	value      any
	counter    bool
}
type processSamples []processSample

func (s *processSamples) gauge(name, help string, value any) {
	*s = append(*s, processSample{name, help, value, false})
}
func (s *processSamples) counter(name, help string, value any) {
	*s = append(*s, processSample{name, help, value, true})
}
func (s processSamples) appendTo(r *Report) {
	for _, sample := range s {
		if sample.counter {
			r.Counter(sample.name, sample.help, sample.value)
		} else {
			r.Gauge(sample.name, sample.help, sample.value)
		}
	}
}

// AppendProcess includes only measurements observable on this platform.
// A failed refresh removes the unavailable samples until the next attempt.
func AppendProcess(r *Report) {
	appendResourceUsage(r)
	if runtime.GOOS != "linux" {
		return
	}
	processCache.sample("/proc", "/sys/fs/cgroup").appendTo(r)
}
