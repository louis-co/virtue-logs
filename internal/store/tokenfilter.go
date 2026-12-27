package store

import (
	"bytes"
	"encoding/binary"
	"math/bits"
	"sync"
	"unicode"
	"unicode/utf8"

	"github.com/cespare/xxhash/v2"
)

// OVL3 token Bloom filter (v1): byte 0 is (version<<4)|k (v=1, k in 1..15);
// bytes 1.. are a bitset of 8, 16, 32, or 64*N bytes. Lengths >= 64 use 512-bit
// blocks indexed by (uint64(uint32(h))*N)>>32 with h=xxhash.Sum64(token) and
// k probes stepping from uint32(h>>32) by uint32(h>>48)|1.
const (
	tokenFilterVersion       = 1
	uuidFilterVersion        = 2
	minTokenFilterRows       = 16
	maxTokenFilterBytes      = 16 << 10
	maxTokenFilterBlocks     = (maxTokenFilterBytes - 1) / 64 // 255 -> 16321B total
	maxTokenFilterDistinct   = 24576                          // ~5.31 bits/token at 16KiB
	maxTokenFilterInputBytes = 4 << 20
	maxTokenFilterWork       = 512 << 10
	tokenFilterBitsPerToken  = 11
)

var (
	charClass    [256]uint8 // 0 = ASCII delimiter, 1 = ASCII word, 2 = non-ASCII
	tokenSetPool = sync.Pool{New: func() any { return new(tokenHashSet) }}
)

func init() {
	for i := range 256 {
		if i >= utf8.RuneSelf {
			charClass[i] = 2
		} else if i == '_' || ('0' <= i && i <= '9') || ('A' <= i && i <= 'Z') || ('a' <= i && i <= 'z') {
			charClass[i] = 1
		}
	}
}

// Sparse slots point into a dense list. Each lookup checks the generation
// before the offset, so neither a memset nor a scan of empty slots is needed
// for every column. Only hashes, never slices into source values, are pooled.
type tokenHashSet struct {
	tab                [32768]uint32
	hashes             [maxTokenFilterDistinct]uint64
	hot                [128]uint64
	count, work, limit int
	generation         uint32
}

func (s *tokenHashSet) reset(limit int) {
	s.generation += 1 << 16
	if s.generation == 0 {
		clear(s.tab[:])
		s.generation = 1 << 16
	}
	clear(s.hot[:])
	s.count, s.work, s.limit = 0, 0, limit
}

func (s *tokenHashSet) add(h uint64) bool {
	if s.work++; s.work > maxTokenFilterWork {
		return false
	}
	if h != 0 && s.hot[h&127] == h {
		return true
	}
	const mask = 32767
	for i := h & mask; ; i = (i + 1) & mask {
		code := s.tab[i]
		if code&0xffff0000 != s.generation {
			if s.count >= s.limit {
				return false
			}
			s.tab[i] = s.generation | uint32(s.count)
			s.hashes[s.count] = h
			s.count++
			return true
		}
		if s.hashes[uint16(code)] == h {
			s.hot[h&127] = h
			return true
		}
	}
}

// Invert the v1 sizing rule to stop scanning as soon as a filter cannot
// fit its share of the encoded column. All larger counts also fail.
func tokenLimit(bytes int) int {
	body := bytes - 1
	if body >= 64*maxTokenFilterBlocks {
		return maxTokenFilterDistinct
	}
	if body < 8 {
		return 0
	}
	if body < 64 {
		switch {
		case body >= 32:
			body = 32
		case body >= 16:
			body = 16
		default:
			body = 8
		}
	} else {
		body &^= 63
	}
	return body * 8 / tokenFilterBitsPerToken
}

func (c *colBuilder) tokenFilter() []byte { return c.tokenFilterFor(maxTokenFilterBytes) }

func (c *colBuilder) tokenFilterFor(budget int) []byte {
	if c == nil || c.count < minTokenFilterRows || len(c.data) == 0 || len(c.data) > maxTokenFilterInputBytes {
		return nil
	}
	limit := tokenLimit(budget)
	if limit == 0 {
		return nil
	}
	set := tokenSetPool.Get().(*tokenHashSet)
	set.reset(limit)
	defer tokenSetPool.Put(set)
	var prev []byte
	for raw := c.data; len(raw) > 0; {
		_, n1 := binary.Uvarint(raw)
		l, n2 := binary.Uvarint(raw[max(n1, 0):])
		if n1 <= 0 || n2 <= 0 || l > uint64(len(raw)-n1-n2) {
			return nil
		}
		val := raw[n1+n2 : n1+n2+int(l)]
		raw = raw[n1+n2+int(l):]
		if !bytes.Equal(val, prev) {
			prev = val
			if !addValueTokens(set, val) {
				return nil
			}
		}
	}
	return set.filter()
}

// The spaces and slashes between these strings are token boundaries.
// Each distinct dictionary entry only needs to be hashed once.
func wordFilter(raw []byte, rows, budget int) []byte {
	_, terms, _, ok := splitWords(raw, rows)
	limit := tokenLimit(budget)
	if !ok || limit == 0 {
		return nil
	}
	set := tokenSetPool.Get().(*tokenHashSet)
	set.reset(limit)
	defer tokenSetPool.Put(set)
	for len(terms) > 0 {
		word, rest, ok := nextWord(terms)
		if !ok || !addValueTokens(set, word) {
			return nil
		}
		terms = rest
	}
	return set.filter()
}

func (set *tokenHashSet) filter() []byte {
	if set.count == 0 {
		return nil
	}
	bodyBytes := min(maxTokenFilterBlocks, (set.count*tokenFilterBitsPerToken+511)/512) * 64
	for n := 32; n >= 8 && n*8 >= set.count*tokenFilterBitsPerToken; n /= 2 {
		bodyBytes = n
	}
	k := min(max(int((uint64(bodyBytes)*8*177+uint64(set.count)*128)/(uint64(set.count)*256)), 3), 7)
	out := make([]byte, 1+bodyBytes)
	out[0] = byte(tokenFilterVersion<<4) | byte(k)
	for _, h := range set.hashes[:set.count] {
		probeTokenHash(out[1:], k, h, true)
	}
	return out
}

// For eight ASCII bytes at once, mark the high bit of each delimiter.
// Adding a threshold sets the high bit on a match. With seven-bit inputs
// no sum carries into an adjacent byte. Fold case only for the letter test.
const laneHigh = uint64(0x8080808080808080)

func tokenDelims(x uint64) uint64 {
	const one = uint64(0x0101010101010101)
	folded := x | 0x20*one
	letters := (folded + (128-'a')*one) &^ (folded + (127-'z')*one)
	digits := (x + (128-'0')*one) &^ (x + (127-'9')*one)
	underscore := ^((x ^ ('_' * one)) + 127*one)
	return laneHigh &^ (letters | digits | underscore)
}

func addValueTokens(set *tokenHashSet, val []byte) bool {
	from, i := 0, 0
	for ; i+8 <= len(val); i += 8 {
		x := binary.LittleEndian.Uint64(val[i:])
		if x&laneHigh != 0 {
			break
		}
		for mask := tokenDelims(x); mask != 0; mask &= mask - 1 {
			end := i + bits.TrailingZeros64(mask)/8
			if end > from && !set.add(xxhash.Sum64(val[from:end])) {
				return false
			}
			from = end + 1
		}
	}
	// The final partial word, or the rest of a mixed UTF-8 string. The
	// current token may have begun in the middle of a previous word.
	for i < len(val) {
		c, size := charClass[val[i]], 1
		if c == 1 {
			i++
			continue
		}
		if c == 2 {
			r, n := utf8.DecodeRune(val[i:])
			if unicode.IsLetter(r) || unicode.IsDigit(r) {
				i += n
				continue
			}
			size = n
		}
		if i > from && !set.add(xxhash.Sum64(val[from:i])) {
			return false
		}
		i += size
		from = i
	}
	return from == len(val) || set.add(xxhash.Sum64(val[from:]))
}

func probeTokenHash(body []byte, k int, h uint64, add bool) bool {
	blk, mask := body, uint32(len(body)*8-1)
	if len(body) >= 64 {
		base := int((uint64(uint32(h))*uint64(len(body)>>6))>>32) << 6
		blk, mask = body[base:base+64], 511
	}
	for pos, step := uint32(h>>32), uint32(h>>48)|1; k > 0; k, pos = k-1, pos+step {
		b := pos & mask
		if bit := byte(1) << (b & 7); add {
			blk[b>>3] |= bit
		} else if blk[b>>3]&bit == 0 {
			return false
		}
	}
	return true
}

// Canonical UUIDs have five words. Only the first has eight bytes.
// Indexing it alone lets exact and phrase queries reject blocks without
// paying five insertions per value. Shorter and longer word tests remain
// conservative. The caller has proved the shape of every stored value.
func (c *colBuilder) uuidFilter(budget int) []byte {
	body := 64 * ((c.count*tokenFilterBitsPerToken + 511) / 512)
	if c.count < minTokenFilterRows || body+1 > budget || body+1 > maxTokenFilterBytes {
		return nil
	}
	const probes = 7
	out := make([]byte, body+1)
	out[0] = uuidFilterVersion<<4 | probes
	data := c.data
	for range c.count {
		_, n := binary.Uvarint(data)
		if n <= 0 || len(data)-n < 37 || data[n] != 36 {
			return nil
		}
		probeTokenHash(out[1:], probes, xxhash.Sum64(data[n+1:n+9]), true)
		data = data[n+37:]
	}
	if len(data) != 0 {
		return nil
	}
	return out
}

func mayHaveTokens(bits []byte, h Hint) bool {
	if len(bits) == 0 || h.Value == "" {
		return true
	}
	switch bits[0] >> 4 {
	case tokenFilterVersion:
	case uuidFilterVersion:
		if !h.Word && len(h.Value) == 36 {
			h.Value, h.Word = h.Value[:8], true
		}
		if !h.Word || len(h.Value) != 8 {
			return true
		}
	default:
		return true
	}
	k, body := int(bits[0]&0x0f), bits[1:]
	if k == 0 || !(len(body) == 8 || len(body) == 16 || len(body) == 32 || (len(body) >= 64 && len(body)%64 == 0 && len(body) <= 1<<30)) {
		return true
	}
	if h.Word {
		return probeTokenHash(body, k, xxhash.Sum64String(h.Value), false)
	}
	s, i := h.Value, 0
	for i < len(s) && charClass[s[i]] == 1 {
		i++
	}
	if i == len(s) {
		return probeTokenHash(body, k, xxhash.Sum64String(s), false)
	}
	from := -1
	for j, r := range s {
		if (r < utf8.RuneSelf && charClass[r] == 1) || (r >= utf8.RuneSelf && (unicode.IsLetter(r) || unicode.IsDigit(r))) {
			if from < 0 {
				from = j
			}
		} else {
			if from >= 0 && !probeTokenHash(body, k, xxhash.Sum64String(s[from:j]), false) {
				return false
			}
			from = -1
		}
	}
	return from < 0 || probeTokenHash(body, k, xxhash.Sum64String(s[from:]), false)
}
