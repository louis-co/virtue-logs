// Package metrics emits Prometheus text for a fixed set of server metrics.
// Labels are supplied as name/value pairs by the instrumentation, never
// derived from log fields, arbitrary request paths or tenant names.
package metrics

import (
	"bytes"
	"fmt"
	"maps"
	"math/bits"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
)

// Report groups samples by family, including the components of a histogram
// or summary. This keeps HELP and TYPE directives before every sample.
type Report struct {
	metadata bool
	extra    []string
	groups   map[string]*bytes.Buffer
}

func New(metadata bool, extra []string) *Report {
	return &Report{metadata: metadata, extra: extra, groups: make(map[string]*bytes.Buffer)}
}
func (r *Report) Bytes() []byte {
	var b bytes.Buffer
	for _, name := range slices.Sorted(maps.Keys(r.groups)) {
		b.Write(r.groups[name].Bytes())
	}
	return b.Bytes()
}

var escape = strings.NewReplacer("\\", "\\\\", "\"", "\\\"", "\n", "\\n")

func (r *Report) sample(name, kind, help, suffix string, value any, labels ...string) {
	w := r.groups[name]
	if w == nil {
		w = &bytes.Buffer{}
		r.groups[name] = w
		if r.metadata {
			fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, kind)
		}
	}
	w.WriteString(name)
	w.WriteString(suffix)
	if len(labels)+len(r.extra) > 0 {
		w.WriteByte('{')
		sep := ""
		for _, pairs := range [][]string{labels, r.extra} {
			for i := 0; i < len(pairs); i += 2 {
				w.WriteString(sep)
				w.WriteString(pairs[i])
				w.WriteString("=\"")
				w.WriteString(escape.Replace(pairs[i+1]))
				w.WriteByte('"')
				sep = ","
			}
		}
		w.WriteByte('}')
	}
	w.WriteByte(' ')
	fmt.Fprintln(w, value)
}
func (r *Report) Gauge(name, help string, value any, labels ...string) {
	r.sample(name, "gauge", help, "", value, labels...)
}
func (r *Report) Counter(name, help string, value any, labels ...string) {
	r.sample(name, "counter", help, "", value, labels...)
}
func (r *Report) Summary(name, help string, count, sum any, labels ...string) {
	r.sample(name, "summary", help, "_sum", sum, labels...)
	r.sample(name, "summary", help, "_count", count, labels...)
}

// Distribution is a concurrent histogram of nonnegative integer samples.
// Ranges double twice per bucket. The first bucket is reserved for zero.
// Each observation increments one cell. Only scrapes compute cumulative sums.
type Distribution struct {
	counts [24]atomic.Uint64
	sum    atomic.Uint64
}

func (h *Distribution) Observe(value uint64) {
	bucket := 0
	if value > 0 {
		bucket = min(len(h.counts)-1, 1+(bits.Len64(value-1)+1)/2)
	}
	h.counts[bucket].Add(1)
	h.sum.Add(value)
}
func (r *Report) Histogram(name, help string, h *Distribution) {
	var total uint64
	for i := range h.counts {
		total += h.counts[i].Load()
		edge := "0"
		if i == len(h.counts)-1 {
			edge = "+Inf"
		} else if i > 0 {
			edge = strconv.FormatUint(1<<(2*(i-1)), 10)
		}
		r.sample(name, "histogram", help, "_bucket", total, "le", edge)
	}
	r.sample(name, "histogram", help, "_sum", h.sum.Load())
	r.sample(name, "histogram", help, "_count", total)
}
