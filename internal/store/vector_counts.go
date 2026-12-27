package store

import "math/bits"

// CountCodes counts a contiguous subset of a dictionary column using the
// same masks as Match. A successful call sets counts for every dictionary
// entry (including the missing value). Other slots are unspecified.
// For short or irregular selections, return false and let the caller
// count directly. No indexes or per-query results are retained here.
func (v Vector) CountCodes(s Selection, counts *[256]uint16) bool {
	m := v.masks
	if m == nil || s.indices != nil || s.Len() < max(64, 8*len(v.dict)) {
		return false
	}
	v.indexCodes()
	if s.start == 0 && s.end == len(v.codes) {
		copy(counts[:len(v.dict)], m.frequency[:])
		return true
	}
	first, last := s.start/64, (s.end-1)/64
	left := ^uint64(0) << uint(s.start&63)
	right := ^uint64(0) >> uint((-s.end)&63)
	for code := range v.dict {
		i := code * m.stride
		words := m.data[i+first : i+last+1]
		if first == last {
			counts[code] = uint16(bits.OnesCount64(words[0] & left & right))
			continue
		}
		n := bits.OnesCount64(words[0] & left)
		for _, word := range words[1 : len(words)-1] {
			n += bits.OnesCount64(word)
		}
		n += bits.OnesCount64(words[len(words)-1] & right)
		counts[code] = uint16(n)
	}
	return true
}
