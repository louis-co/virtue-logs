package main

import (
	"errors"
	"flag"
	"math"
	"os"
	"runtime/debug"

	"github.com/louis-co/open-vlogs/internal/membudget"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/search"
)

// A busy writer turns over several short-lived buffers per block. Leave less
// idle headroom between collections while honoring explicit operator tuning.
func configureHeap() {
	if _, set := os.LookupEnv("GOGC"); !set {
		debug.SetGCPercent(60)
	}
}

// The column cache is a subset of process memory. Keep a modest default
// independent of host size, and reduce it further in small containers.
func (o *options) memoryFlags(f *flag.FlagSet) {
	f.Func("memory.allowedBytes", "decoded column cache budget, half also limits concurrent query state, overrides memory.allowedPercent", size(&o.storage.CacheBytes))
	f.Float64Var(&o.cachePercent, "memory.allowedPercent", 0, "cache allowance as a percentage of available RAM, half also limits concurrent query state, 0 defaults to at most 64 MiB cache and 30% RAM for queries")
	f.IntVar(&o.storage.CacheMisses, "blockcache.missesBeforeCaching", 2, "uniform decoded column miss threshold, 0 or 1 admits on first read (unset admits small dictionaries immediately)")
	o.storage.CompressedBufferBytes = 16 << 20
	f.Func("storage.compressedBufferBytes", "global compressed batch staging budget before a part checkpoint, default 16MiB, zero disables", size(&o.storage.CompressedBufferBytes))
	f.Func("storage.hotBytes", "pending data threshold per UTC day before background compression, default 16MiB", func(value string) error {
		var n int64
		if err := size(&n)(value); err != nil {
			return err
		}
		if n < 1 || n > math.MaxInt32 {
			return errors.New("storage.hotBytes must be between 1 and 2147483647")
		}
		o.storage.HotBytes = int(n)
		return nil
	})
}

func (o *options) configureMemory() error {
	if o.storage.CacheMisses < 0 || o.storage.CacheMisses > 65535 {
		return errors.New("blockcache.missesBeforeCaching must be between 0 and 65535")
	}
	o.storage.CacheMisses = max(o.storage.CacheMisses, 1)
	total := membudget.AvailableRAM()
	budget, err := cacheBudget(o.storage.CacheBytes, o.cachePercent, total)
	if err != nil {
		return err
	}
	queryBytes := max(1, budget/2)
	if o.storage.CacheBytes == 0 && o.cachePercent == 0 {
		queryBytes = search.DefaultQueryMemory(total)
	}
	o.config.Search.SharedMemory = ql.NewMemoryPool(queryBytes)
	o.storage.CacheBytes = budget
	return nil
}

func cacheBudget(bytes int64, percent float64, total int64) (int64, error) {
	if bytes < 0 || math.IsNaN(percent) || percent < 0 || percent > 100 {
		return 0, errors.New("invalid cache size or memory percentage")
	}
	if bytes > 0 {
		return bytes, nil
	}
	if percent == 0 {
		if total > 0 {
			return min(64<<20, max(1, total/8)), nil
		}
		return 64 << 20, nil
	}
	if total <= 0 {
		return 0, errors.New("could not determine available memory, set memory.allowedBytes")
	}
	if percent == 100 {
		return total, nil
	}
	return max(1, int64(float64(total)*(percent/100))), nil
}
