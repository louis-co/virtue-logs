package main

import (
	"errors"
	"flag"
	"math"
	"strconv"
	"strings"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

type memoryOptions struct {
	bytes   int64
	percent float64
}

func (m *memoryOptions) flags(fs *flag.FlagSet) {
	fs.Func("memory.allowedBytes", "aggregate batch string cache budget in `size` units (KB, MB, GB, TB, KiB, MiB, GiB, TiB), default 0 uses memory.allowedPercent", func(s string) error {
		n, err := memoryBytes(s)
		if err == nil {
			m.bytes = n
		}
		return err
	})
	fs.Float64Var(&m.percent, "memory.allowedPercent", 60, "percentage of available RAM for batch string caches (at least 1 and below 100), overridden by nonzero memory.allowedBytes")
}

// The query number parser also accepts durations. Restrict this setting to
// the size units accepted by vlagent, truncating fractional bytes.
func memoryBytes(s string) (int64, error) {
	s = strings.ToUpper(s)
	scale := float64(1)
	for unit, multiplier := range map[string]float64{
		"KB": 1e3, "MB": 1e6, "GB": 1e9, "TB": 1e12,
		"KIB": 1 << 10, "MIB": 1 << 20, "GIB": 1 << 30, "TIB": 1 << 40,
	} {
		if number, ok := strings.CutSuffix(s, unit); ok {
			s, scale = number, multiplier
			break
		}
	}
	n, err := strconv.ParseFloat(s, 64)
	n *= scale
	if err != nil || math.IsNaN(n) || n < 0 || n >= math.MaxInt64 {
		return 0, errors.New("invalid memory.allowedBytes size")
	}
	return int64(n), nil
}

func (m memoryOptions) budget(total int64) (int64, error) {
	if math.IsNaN(m.percent) || math.IsInf(m.percent, 0) {
		return 0, errors.New("memory.allowedPercent must be finite")
	}
	if m.bytes > 0 {
		if total > 0 && m.bytes >= total {
			return 0, errors.New("memory.allowedBytes must be below available RAM")
		}
		return m.bytes, nil
	}
	if m.percent < 1 || m.percent >= 100 {
		return 0, errors.New("memory.allowedPercent must be at least 1 and below 100")
	}
	if total <= 0 {
		return 0, errors.New("could not determine available memory, set memory.allowedBytes")
	}
	return int64(float64(total) * m.percent / 100), nil
}

func (o *options) configureMemory(total int64, collectors int) error {
	s := &o.server
	// An implicit default must not prevent startup on platforms without a
	// detector. An explicit percentage still requires a known denominator.
	_, explicit := o.service.flags["memory.allowedPercent"]
	if total <= 0 && o.memory.bytes == 0 && !explicit {
		s.InternStringDisableCache = true
		return nil
	}
	budget, err := o.memory.budget(total)
	if err != nil {
		return err
	}
	if s.InternStringDisableCache {
		return nil
	}
	// Each file or Kubernetes collector scans its inputs serially. Network
	// listeners share one HTTP/gRPC gate, while syslog owns separate readers.
	slots := int64(collectors)
	if !o.disableInsert {
		slots += o.system.SyslogBatchSlots()
		if len(o.http.listeners()) != 0 || o.grpcAddr != "" {
			// Fix the gate size before the first request, even if the Go
			// runtime updates GOMAXPROCS in the meantime.
			s.MaxConcurrent = s.Capacity()
			slots += int64(s.MaxConcurrent)
		}
	}
	if slots > 0 {
		limit := logdata.StringCacheMaxLen(budget/slots, s.InternStringMaxLen)
		if limit == 0 {
			s.InternStringDisableCache = true
		} else {
			s.InternStringMaxLen = limit
		}
	}
	return nil
}
