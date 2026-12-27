package store

import (
	"container/list"
	"sync"
	"sync/atomic"
)

// The cache stores immutable decoded columns only. Each part or pending batch gets a process-local
// generation number so reattaching a restored file under the same name can
// never return values from its old contents.
var lastPartID atomic.Uint64

func (p *part) generation() uint64 {
	if n := p.id.Load(); n != 0 {
		return n
	}
	p.id.CompareAndSwap(0, lastPartID.Add(1))
	return p.id.Load()
}

type cacheKey struct {
	derived bool
	shape   bool // template representatives are not complete values
	part    uint64
	offset  int64
}

type columnData struct {
	valueBytes uint32 // content only for pending packed data
	filter     []byte
	values     Vector
	times      []int64
	size       int64
}

type cacheEntry struct {
	key  cacheKey
	data *columnData
}

type columnCache struct {
	mu        sync.Mutex
	order     list.List
	entries   map[cacheKey]*list.Element
	recent    map[cacheKey]uint16
	threshold uint16
	stats     CacheStats
}

type CacheStats struct {
	Hits, Misses, Evictions uint64
	Bytes, Capacity         int64
	Entries                 int
}

func (db *DB) CacheStats() CacheStats {
	c := db.cache
	if c == nil {
		return CacheStats{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.stats
	s.Entries = c.order.Len()
	return s
}

func newColumnCache(limit int64, threshold int) *columnCache {
	if limit < 1 {
		return nil
	}
	return &columnCache{entries: make(map[cacheKey]*list.Element), recent: make(map[cacheKey]uint16),
		threshold: uint16(min(65535, max(1, threshold))), stats: CacheStats{Capacity: limit}}
}

// load does not hold a lock during disk reads or decompression. Racing
// requests may decode the same column, but only one copy is retained.
func (c *columnCache) load(k cacheKey, read func() (*columnData, error)) (*columnData, error) {
	return c.loadColumn(k, false, read)
}

func (c *columnCache) loadColumn(k cacheKey, admit bool, read func() (*columnData, error)) (*columnData, error) {
	if c == nil {
		return read()
	}
	c.mu.Lock()
	if element := c.entries[k]; element != nil {
		c.order.MoveToFront(element)
		c.stats.Hits++
		c.mu.Unlock()
		return element.Value.(cacheEntry).data, nil
	}
	c.stats.Misses++
	seen := c.recent[k] + 1
	keep := admit || seen >= c.threshold
	if !keep {
		if len(c.recent) >= 8192 {
			clear(c.recent)
		}
		c.recent[k] = seen
	}
	c.mu.Unlock()
	raw, err := read()
	if err != nil || !keep {
		return raw, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.recent, k)
	if e := c.entries[k]; e != nil {
		return e.Value.(cacheEntry).data, nil
	}
	// Only resident columns can benefit from reuse. Do not allocate lazy
	// masks for first-read results below the admission threshold.
	raw.reserveMasks()
	// Charge map/list metadata as well as the backing storage.
	raw.size += 256
	if raw.size > c.stats.Capacity {
		return raw, nil
	}
	for c.stats.Bytes > c.stats.Capacity-raw.size {
		e := c.order.Back()
		v := e.Value.(cacheEntry)
		c.order.Remove(e)
		delete(c.entries, v.key)
		c.stats.Bytes -= v.data.size
		c.stats.Evictions++
	}
	c.entries[k] = c.order.PushFront(cacheEntry{key: k, data: raw})
	c.stats.Bytes += raw.size
	return raw, nil
}
