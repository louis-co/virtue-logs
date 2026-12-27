package logdata

import "unsafe"

// StringCacheMaxLen returns a maximum interned string length that fits one
// cache into budget bytes. Zero means to skip the cache allocation entirely.
// Account for the fixed table and all text it retains, excluding allocator
// overhead and text retained independently by the rows themselves.
func StringCacheMaxLen(budget int64, requested int) int {
	const table = int64(unsafe.Sizeof(StringCache{}))
	const values = int64(len(StringCache{}.values))
	const streams = int64(len(StringCache{}.streams))
	if budget < table+2*values || requested < 2 {
		return 0
	}
	text := budget - table
	if text >= maxCachedBytes {
		// The cache itself already enforces the aggregate text limit.
		return requested
	}
	limit := text / values
	if limit >= StreamIDLen {
		// At this threshold StreamIdentity can also cache one label set
		// and its fixed-width ID per stream slot. Below it only values fit.
		limit = max(StreamIDLen-1, (text-streams*StreamIDLen)/(values+streams))
	}
	return min(requested, int(limit))
}
