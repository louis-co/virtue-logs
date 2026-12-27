package store

import (
	"hash/maphash"
	"sync"
)

// One cache byte per row, allocated on the first exact lookup of a
// resident, high-cardinality text column. A positive result still requires
// the original predicate. Substrings and phrases never consult this index.
type literalIndex struct {
	once  sync.Once
	words []uint64
}

var literalSeed = maphash.MakeSeed()

func literalBits(value string, n int) (int, uint64) {
	h := maphash.String(literalSeed, value)
	i := int(uint64(uint32(h)) * uint64(n) >> 32)
	z := h >> 32
	bits := uint64(1)<<(z&63) | uint64(1)<<((z>>6)&63) | uint64(1)<<((z>>12)&63) | uint64(1)<<((z>>18)&63)
	return i, bits
}

func (f *literalIndex) possible(v *textVector, value string) bool {
	f.once.Do(func() {
		n := len(v.ends) - 1
		f.words = make([]uint64, (n+7)/8)
		for i := range n {
			s := v.at(i)
			if s != "" {
				w, mask := literalBits(s, len(f.words))
				f.words[w] |= mask
			}
		}
	})
	w, b := literalBits(value, len(f.words))
	return f.words[w]&b == b
}
