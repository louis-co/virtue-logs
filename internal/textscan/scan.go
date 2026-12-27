// Package textscan scans concatenated row text for rows containing a
// mandatory, case-sensitive literal substring.
package textscan

import (
	"context"
	"math/bits"
	"strings"
)

const (
	ones64 = uint64(0x0101010101010101)
	high64 = uint64(0x8080808080808080)

	// ctxCheckBytes bounds how many haystack bytes are scanned before checking
	// ctx.Err() again, keeping cancellation responsive on large scans with zero
	// overhead in the inner byte-matching loop.
	ctxCheckBytes = 512 << 10

	// ctxCheckVisits bounds how many visited rows pass before checking ctx.Err()
	// again on dense-match scans.
	ctxCheckVisits = 4096

	// sampleBytes is the window size used when dynamically resampling byte
	// frequencies after a static anchor turns out to be common in the haystack.
	sampleBytes = 2048
)

// byteRarity ranks bytes by expected rarity in general logs, URLs, JSON,
// stack traces, and UTF-8 text. Higher values mean rarer bytes.
var byteRarity = buildByteRarity()

func buildByteRarity() [256]uint8 {
	var r [256]uint8
	for i := range r {
		r[i] = 190
	}
	// NUL can be common in binary payloads, though rare in text logs.
	r[0] = 140
	// UTF-8 continuation bytes have higher per-byte entropy than UTF-8 lead bytes.
	for i := 0x80; i <= 0xBF; i++ {
		r[i] = 185
	}
	for i := 0xC0; i <= 0xF4; i++ {
		r[i] = 150
	}
	// Common ASCII bytes in logs, JSON, URLs, timestamps, and English prose.
	common := [...]struct {
		b     byte
		score uint8
	}{
		{' ', 1}, {'e', 5}, {'t', 8}, {'a', 10}, {'"', 11}, {'o', 12}, {':', 13},
		{'i', 14}, {'n', 15}, {'r', 16}, {'s', 17}, {'0', 18}, {'1', 19}, {'2', 20},
		{'/', 21}, {'l', 22}, {',', 23}, {'d', 24}, {'.', 25}, {'c', 26}, {'-', 27},
		{'u', 28}, {'_', 29}, {'m', 30}, {'=', 31}, {'3', 32}, {'4', 33}, {'5', 34},
		{'6', 35}, {'7', 36}, {'8', 37}, {'9', 38}, {'h', 40}, {'p', 42}, {'f', 44},
		{'g', 46}, {'b', 48}, {'y', 50}, {'w', 52}, {'v', 56}, {'k', 64},
		{'{', 55}, {'}', 55}, {'(', 58}, {')', 58}, {'[', 62}, {']', 62},
		{'\n', 45}, {'\t', 54},
		{'x', 90}, {'j', 94}, {'z', 96}, {'q', 98},
	}
	for _, c := range common {
		r[c.b] = c.score
	}
	for c := byte('A'); c <= 'Z'; c++ {
		r[c] = r[c-'A'+'a'] + 65
	}
	// Punctuation that is rarer than structural log delimiters.
	for _, c := range []byte("'!#$%&*+;<>?@\\^`|~") {
		r[c] = 135
	}
	return r
}

// Candidates invokes visit(row) at most once per row in [start, end), in
// ascending row order, for every row whose slice text[ends[row]:ends[row+1]]
// contains needle (case-sensitive).
//
// ends must be monotone starting at 0 with valid offsets for all rows in
// [start, end), and duplicate consecutive offsets represent empty/missing rows.
// Matches never cross row boundaries.
func Candidates(ctx context.Context, text string, ends []uint32, start, end int, needle string, visit func(row int)) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if start >= end {
		return nil
	}
	nlen := len(needle)
	if nlen == 0 {
		for r := start; r < end; r++ {
			if ctx != nil && (r-start)&(ctxCheckVisits-1) == 0 && r > start {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			visit(r)
		}
		return nil
	}

	endByte := int(ends[end])
	if endByte-int(ends[start]) < nlen {
		return nil
	}

	// Skip leading rows that are shorter than needle so that our current row r
	// always satisfies ends[r+1]-ends[r] >= nlen. This guarantees every match
	// (including boundary-crossing matches) advances pos by at least nlen.
	r := start
	for r < end && int(ends[r+1]-ends[r]) < nlen {
		r++
	}
	if r >= end {
		return nil
	}
	pos := int(ends[r])
	if endByte-pos < nlen {
		return nil
	}

	// Fast path for 1-byte needles: pure NEON/AVX2 strings.IndexByte.
	if nlen == 1 {
		return scanSingleByte(ctx, text, ends, r, end, pos, endByte, needle[0], visit)
	}

	var m matcher
	m.init(needle)

	chunk := max(ctxCheckBytes, nlen)
	visits := 0

	for pos+nlen <= endByte {
		maxStart := min(endByte-nlen, pos+chunk-1)
		hit := m.find(text, pos, maxStart)
		if hit < 0 {
			pos = maxStart + 1
			if pos+nlen > endByte {
				break
			}
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			continue
		}

		if uint32(hit) >= ends[r+1] {
			r = findRow(ends, r, end, uint32(hit))
		}
		rowEnd := int(ends[r+1])
		if hit+nlen <= rowEnd {
			visit(r)
			visits++
			if ctx != nil && visits&(ctxCheckVisits-1) == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
		}

		r++
		for r < end && int(ends[r+1]-ends[r]) < nlen {
			r++
		}
		if r >= end {
			break
		}
		pos = int(ends[r])
	}
	return nil
}

func scanSingleByte(ctx context.Context, text string, ends []uint32, r, end, pos, endByte int, b byte, visit func(row int)) error {
	visits := 0
	for pos < endByte {
		limit := min(endByte, pos+ctxCheckBytes)
		idx := strings.IndexByte(text[pos:limit], b)
		if idx < 0 {
			pos = limit
			if pos >= endByte {
				break
			}
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			continue
		}
		hit := pos + idx
		if uint32(hit) >= ends[r+1] {
			r = findRow(ends, r, end, uint32(hit))
		}
		visit(r)
		visits++
		if ctx != nil && visits&(ctxCheckVisits-1) == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		r++
		for r < end && ends[r+1] == ends[r] {
			r++
		}
		if r >= end {
			break
		}
		pos = int(ends[r])
	}
	return nil
}

// findRow returns the unique row index i in [r+1, end) such that
// ends[i] <= pos < ends[i+1], assuming ends[r+1] <= pos < ends[end].
func findRow(ends []uint32, r, end int, pos uint32) int {
	lo := r + 1
	step := 1
	for lo+step < end && ends[lo+step] <= pos {
		lo += step
		step <<= 1
	}
	hi := min(lo+step, end)
	for lo+1 < hi {
		mid := int(uint(lo+hi) >> 1)
		if ends[mid] <= pos {
			lo = mid
		} else {
			hi = mid
		}
	}
	return lo
}

type scanMode uint8

const (
	modeIndexByte scanMode = iota
	modeSWAR
	modeTwoWay
)

type matcher struct {
	needle    string
	nlen      int
	mode      scanMode
	resampled bool

	// Cumulative telemetry across calls in modeIndexByte so dense-match scans
	// with frequent false positives still adapt.
	ibFails   int
	ibScanned int

	// Anchor pair used by modeIndexByte (a1 primary, a2 filter) and modeSWAR (a1 < a2).
	a1, a2 int
	b1, b2 byte
	m1, m2 uint64

	// Two-Way state, populated lazily only when falling back to modeTwoWay.
	twReady    bool
	crit       int
	period     int
	isPeriodic bool
	shift      [256]int
}

func (m *matcher) init(needle string) {
	m.needle = needle
	m.nlen = len(needle)

	// Pick the statically rarest byte as primary anchor a1, and the rarest
	// distinct byte (strongly preferring a different byte value) as filter a2.
	best1 := 0
	best1Score := byteRarity[needle[0]]
	for i := 1; i < len(needle); i++ {
		if sc := byteRarity[needle[i]]; sc > best1Score {
			best1Score = sc
			best1 = i
		}
	}
	b1 := needle[best1]

	best2 := 0
	if best1 == 0 {
		best2 = len(needle) - 1
	}
	best2Score := -1
	for i := 0; i < len(needle); i++ {
		if i == best1 {
			continue
		}
		sc := int(byteRarity[needle[i]])
		if needle[i] != b1 {
			sc += 256
		}
		if sc > best2Score {
			best2Score = sc
			best2 = i
		}
	}

	m.a1, m.b1 = best1, b1
	m.a2, m.b2 = best2, needle[best2]
	m.mode = modeIndexByte
}

// find returns the earliest index hit in [pos, maxStart] such that
// text[hit:hit+m.nlen] == m.needle, or -1 if none exists.
func (m *matcher) find(text string, pos, maxStart int) int {
	switch m.mode {
	case modeIndexByte:
		return m.findIndexByte(text, pos, maxStart)
	case modeSWAR:
		return m.findSWAR(text, pos, maxStart)
	default:
		return m.findTwoWay(text, pos, maxStart)
	}
}

func (m *matcher) findIndexByte(text string, pos, maxStart int) int {
	needle := m.needle
	nlen := m.nlen
	a1, b1 := m.a1, m.b1
	a2, b2 := m.a2, m.b2

	cur := pos + a1
	limit := maxStart + a1 + 1
	startCur := cur
	fails := m.ibFails
	baseScanned := m.ibScanned
	verifies := 0

	for cur < limit {
		idx := strings.IndexByte(text[cur:limit], b1)
		if idx < 0 {
			m.ibFails = fails
			m.ibScanned = baseScanned + (limit - startCur)
			return -1
		}
		p := cur + idx
		hit := p - a1
		if text[hit+a2] == b2 {
			if nlen == 2 || text[hit:hit+nlen] == needle {
				m.ibFails = fails
				m.ibScanned = baseScanned + (p - startCur)
				return hit
			}
			verifies++
			// Guard against O(N*M) blowup when both anchor bytes repeat heavily.
			if verifies*nlen > 256+(p-startCur) {
				m.initTwoWay()
				m.mode = modeTwoWay
				return m.findTwoWay(text, hit+1, maxStart)
			}
		}
		cur = p + 1
		fails++

		// If the chosen anchor byte fires too frequently, adapt based on actual
		// haystack byte frequencies. Before resampling we trigger around ~0.4%
		// (1 in 256 bytes); after resampling we allow up to ~1.5% before moving
		// to 2-byte SWAR (or Two-Way) in case the text distribution shifts mid-scan.
		scanned := baseScanned + (p - startCur)
		var limitFails int
		if !m.resampled {
			limitFails = 12 + scanned>>8
		} else {
			limitFails = 16 + scanned>>6
		}
		if fails > limitFails && hit+1 <= maxStart {
			m.ibFails = 0
			m.ibScanned = 0
			return m.adaptFromIndexByte(text, hit+1, maxStart)
		}
	}
	m.ibFails = fails
	m.ibScanned = baseScanned + (limit - startCur)
	return -1
}

// adaptFromIndexByte measures actual byte frequencies on a small upcoming window
// of text and either picks a genuinely rare anchor byte, switches to 2-byte SWAR,
// or falls back to linear-time Two-Way.
func (m *matcher) adaptFromIndexByte(text string, pos, maxStart int) int {
	if maxStart-pos+1 < 256 {
		m.initTwoWay()
		if m.nlen >= 32 {
			m.mode = modeTwoWay
		}
		return m.findTwoWay(text, pos, maxStart)
	}

	if !m.resampled {
		m.resampled = true
		sampleEnd := min(maxStart+m.nlen, pos+sampleBytes)
		sample := text[pos:sampleEnd]
		var counts [256]uint16
		for i := 0; i < len(sample); i++ {
			counts[sample[i]]++
		}

		needle := m.needle
		best1 := 0
		c1 := counts[needle[0]]
		for i := 1; i < len(needle); i++ {
			if c := counts[needle[i]]; c < c1 {
				c1 = c
				best1 = i
				if c1 == 0 {
					break
				}
			}
		}
		b1 := needle[best1]

		best2 := 0
		if best1 == 0 {
			best2 = len(needle) - 1
		}
		b2Distinct := false
		c2 := uint16(sampleBytes + 1)
		for i := 0; i < len(needle); i++ {
			if i == best1 {
				continue
			}
			b := needle[i]
			c := counts[b]
			distinct := b != b1
			if (distinct && !b2Distinct) || (distinct == b2Distinct && c < c2) {
				b2Distinct = distinct
				c2 = c
				best2 = i
			}
		}

		m.a1, m.b1 = best1, b1
		m.a2, m.b2 = best2, needle[best2]

		// If the rarest byte in the sample is genuinely rare (<= ~0.36% of sample),
		// stay on NEON/AVX2 strings.IndexByte with the newly discovered anchor.
		if int(c1)*280 <= len(sample) {
			return m.findIndexByte(text, pos, maxStart)
		}

		// If we have two distinct bytes, 2-byte SWAR tests both bytes
		// simultaneously across 32 bytes per loop without false-positive stalls.
		if b2Distinct {
			m.prepareSWAR()
			m.mode = modeSWAR
			return m.findSWAR(text, pos, maxStart)
		}
	} else if m.b1 != m.b2 {
		// Distribution shifted after resampling: move from IndexByte to SWAR
		// (which still guards worst-case complexity by falling back to Two-Way).
		m.prepareSWAR()
		m.mode = modeSWAR
		return m.findSWAR(text, pos, maxStart)
	}

	// Needle consists of a single repeated byte that is common in text.
	m.initTwoWay()
	m.mode = modeTwoWay
	return m.findTwoWay(text, pos, maxStart)
}

func (m *matcher) prepareSWAR() {
	if m.a1 > m.a2 {
		m.a1, m.a2 = m.a2, m.a1
		m.b1, m.b2 = m.b2, m.b1
	}
	m.m1 = ones64 * uint64(m.b1)
	m.m2 = ones64 * uint64(m.b2)
}

func loadU64(s string) uint64 {
	_ = s[7]
	return uint64(s[0]) |
		uint64(s[1])<<8 |
		uint64(s[2])<<16 |
		uint64(s[3])<<24 |
		uint64(s[4])<<32 |
		uint64(s[5])<<40 |
		uint64(s[6])<<48 |
		uint64(s[7])<<56
}

func (m *matcher) findSWAR(text string, pos, maxStart int) int {
	needle := m.needle
	nlen := m.nlen
	a1, a2 := m.a1, m.a2
	m1, m2 := m.m1, m.m2
	endByte := maxStart + nlen

	cur := pos
	startPos := pos
	verifies := 0

	// Slice two equal-length views aligned to a1 and a2 so the inner 32-byte
	// loop compiles to unaligned 64-bit LDP loads with zero inner bounds checks.
	if maxSpan := (endByte - a2) - pos; maxSpan >= 8 {
		// Clamp span so cur <= maxStart holds automatically while len >= 32.
		span := min((maxStart-pos)+32, maxSpan)
		s1 := text[pos+a1 : pos+a1+span]
		s2 := text[pos+a2 : pos+a2+span]
		origLen := len(s1)

		for len(s1) >= 32 && len(s2) >= 32 {
			x1 := loadU64(s1) ^ m1
			x2 := loadU64(s2) ^ m2
			t1 := ((x1 - ones64) &^ x1) & ((x2 - ones64) &^ x2)

			x3 := loadU64(s1[8:]) ^ m1
			x4 := loadU64(s2[8:]) ^ m2
			t2 := ((x3 - ones64) &^ x3) & ((x4 - ones64) &^ x4)

			x5 := loadU64(s1[16:]) ^ m1
			x6 := loadU64(s2[16:]) ^ m2
			t3 := ((x5 - ones64) &^ x5) & ((x6 - ones64) &^ x6)

			x7 := loadU64(s1[24:]) ^ m1
			x8 := loadU64(s2[24:]) ^ m2
			t4 := ((x7 - ones64) &^ x7) & ((x8 - ones64) &^ x8)

			if ((t1 | t2 | t3 | t4) & high64) != 0 {
				base := pos + (origLen - len(s1))
				masks := [4]uint64{t1 & high64, t2 & high64, t3 & high64, t4 & high64}
				for w, h := range masks {
					for ; h != 0; h &= h - 1 {
						off := bits.TrailingZeros64(h) >> 3
						hit := base + w*8 + off
						if hit <= maxStart {
							// Always verify full equality: SWAR zero-byte detection can
							// produce borrow false positives on adjacent 0x00/0x01 lanes.
							if text[hit:hit+nlen] == needle {
								return hit
							}
							verifies++
							if verifies*nlen > 256+(hit-startPos) {
								m.initTwoWay()
								m.mode = modeTwoWay
								return m.findTwoWay(text, hit+1, maxStart)
							}
						}
					}
				}
			}
			s1 = s1[32:]
			s2 = s2[32:]
		}

		cur = pos + (origLen - len(s1))
		for len(s1) >= 8 && len(s2) >= 8 && cur <= maxStart {
			x1 := loadU64(s1) ^ m1
			x2 := loadU64(s2) ^ m2
			for h1 := ((x1 - ones64) &^ x1) & ((x2 - ones64) &^ x2) & high64; h1 != 0; h1 &= h1 - 1 {
				off := bits.TrailingZeros64(h1) >> 3
				hit := cur + off
				if hit <= maxStart {
					if text[hit:hit+nlen] == needle {
						return hit
					}
					verifies++
					if verifies*nlen > 256+(hit-startPos) {
						m.initTwoWay()
						m.mode = modeTwoWay
						return m.findTwoWay(text, hit+1, maxStart)
					}
				}
			}
			s1 = s1[8:]
			s2 = s2[8:]
			cur += 8
		}
	}

	b1, b2 := m.b1, m.b2
	for cur <= maxStart {
		if text[cur+a1] == b1 && text[cur+a2] == b2 {
			if nlen == 2 || text[cur:cur+nlen] == needle {
				return cur
			}
		}
		cur++
	}
	return -1
}

// initTwoWay computes the Crochemore-Perrin critical factorization and
// bad-character shift table in O(len(needle)) time and O(1) stack space.
func (m *matcher) initTwoWay() {
	if m.twReady {
		return
	}
	m.twReady = true
	needle := m.needle
	n := len(needle)

	c1, p1 := maximalSuffix(needle, false)
	c2, p2 := maximalSuffix(needle, true)
	if c1 >= c2 {
		m.crit, m.period = c1, p1
	} else {
		m.crit, m.period = c2, p2
	}

	m.isPeriodic = m.crit <= m.period && needle[:m.crit] == needle[m.period:m.period+m.crit]
	if !m.isPeriodic {
		m.period = max(m.crit, n-m.crit) + 1
	}

	for i := range m.shift {
		m.shift[i] = n
	}
	for i := 0; i < n; i++ {
		m.shift[needle[i]] = n - 1 - i
	}
}

func maximalSuffix(needle string, reverse bool) (int, int) {
	m := len(needle)
	ms := -1
	j := 0
	k := 1
	p := 1
	for j+k < m {
		a := needle[j+k]
		b := needle[ms+k]
		if a == b {
			if k == p {
				j += p
				k = 1
			} else {
				k++
			}
		} else if (a < b) != reverse {
			j += k
			k = 1
			p = j - ms
		} else {
			ms = j
			j = ms + 1
			k = 1
			p = 1
		}
	}
	return ms + 1, p
}

// findTwoWay runs the Crochemore-Perrin Two-Way algorithm enhanced with
// Horspool bad-character skipping when memory == 0, preserving strict O(N)
// worst-case time complexity on all inputs.
func (m *matcher) findTwoWay(text string, pos, maxStart int) int {
	needle := m.needle
	n := m.nlen
	crit := m.crit
	period := m.period
	shift := &m.shift

	if !m.isPeriodic {
		for pos <= maxStart {
			if s := shift[text[pos+n-1]]; s > 0 {
				pos += s
				continue
			}
			i := crit
			for i < n-1 && needle[i] == text[pos+i] {
				i++
			}
			if i < n-1 {
				pos += i - crit + 1
				continue
			}
			j := crit - 1
			for j >= 0 && needle[j] == text[pos+j] {
				j--
			}
			if j < 0 {
				return pos
			}
			pos += period
		}
		return -1
	}

	memory := 0
	for pos <= maxStart {
		if memory == 0 {
			if s := shift[text[pos+n-1]]; s > 0 {
				pos += s
				continue
			}
		}
		i := max(crit, memory)
		for i < n && needle[i] == text[pos+i] {
			i++
		}
		if i < n {
			step := i - crit + 1
			if memory == 0 {
				if bc := shift[text[pos+n-1]]; bc > step {
					step = bc
				}
			} else if shift[text[pos+n-1]] == n {
				step = n
			}
			pos += step
			memory = 0
			continue
		}
		j := crit - 1
		for j >= memory && needle[j] == text[pos+j] {
			j--
		}
		if j < memory {
			return pos
		}
		pos += period
		memory = n - period
	}
	return -1
}
