package store

import "math/bits"

// IDs often contain both random bytes and a clock or counter. A small
// per-block range for the ordered bytes can replace a per-token bitmap.
// Only consider contiguous, plain hexadecimal text. With UUID punctuation a
// word can match just one component and cannot be addressed as a full ID.
type hexRange struct {
	lo, hi      uint64
	start, size byte // offsets in decoded bytes
}

// Look at the ordered segments the encoder already identified. Include
// adjacent constant bytes so each block still has a comparable range when a
// counter crosses a power of 256. A narrow interval never establishes a hit.
func selectHexRange(data []byte, stride int, segments []hexSegPlan) *hexRange {
	best := hexRange{}
	bestBits := 0
	for i, seg := range segments {
		if seg.kind < hexSegStride || seg.le {
			continue
		}
		end := seg.colStart + seg.segLen
		start := seg.colStart
		if i > 0 && segments[i-1].kind == hexSegConst {
			start = max(end-8, segments[i-1].colStart)
		}
		n := end - start
		if n < 2 || n > 8 {
			continue
		}
		lo, hi := ^uint64(0), uint64(0)
		for off := start; off < len(data); off += stride {
			x := readUintBE(data[off:], n)
			lo, hi = min(lo, x), max(hi, x)
		}
		gain := n*8 - bits.Len64(hi-lo)
		if hi > lo && gain >= 4 && gain > bestBits {
			bestBits = gain
			best = hexRange{lo: lo, hi: hi, start: byte(start), size: byte(n)}
		}
	}
	if bestBits == 0 {
		return nil
	}
	return &best
}

func (r *hexRange) contains(s string) bool {
	from, n := 2*int(r.start), 2*int(r.size)
	if len(s) < from+n {
		return false
	}
	var x uint64
	for i := from; i < from+n; i++ {
		digit := hexDecLut[s[i]]
		if digit&hexLutInvalid != 0 {
			return false
		}
		x = x<<4 | uint64(digit&15)
	}
	return r.lo <= x && x <= r.hi
}
