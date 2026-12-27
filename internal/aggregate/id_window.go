package aggregate

import (
	"math/bits"
	"strconv"

	"github.com/louis-co/open-vlogs/internal/store"
)

// An exact set can use one bit per possible ID within a small range.
// Values outside the window always use their full uint64 keys. In
// particular, a later block with different bounds never resets a group.
type idWindow struct {
	base   uint64
	nwords uint64
	words  []uint64
	slots  []uint32
	used   int
}

// A typed column contains canonical decimal values. Preserve distinctions
// such as "01", "+1", "-0" and values beyond uint64 in text-bearing blocks.
func canonicalID(s string) (uint64, bool) {
	if len(s) == 0 || len(s) > 20 || s[0] < '0' || s[0] > '9' || len(s) > 1 && s[0] == '0' {
		return 0, false
	}
	x, err := strconv.ParseUint(s, 10, 64)
	return x, err == nil
}

// One window represents at most 1,048,576 values with 128 KiB. Start
// sparse so even many groups with a handful of IDs remain affordable.
// Every slot is an exact offset plus one, reserving zero for an empty slot.
const maxIDWords = 1 << 14

func keySlot(slots []uint32, k uint32) int {
	// Multiplicative hashing also distributes sequences with common
	// low bits. Only the initial bucket depends on the hash.
	mask := len(slots) - 1
	i := int((k * 0x9e3779b9) >> (32 - bits.TrailingZeros(uint(len(slots)))))
	for slots[i] != 0 && slots[i] != k {
		i = (i + 1) & mask
	}
	return i
}

func (d *idWindow) sparse(r *run, a *accumulator, off uint64, cost int64) error {
	k := uint32(off) + 1
	i := keySlot(d.slots, k)
	if d.slots[i] != 0 {
		return nil
	}
	if err := r.reserve(cost); err != nil {
		return err
	}
	a.n++
	d.slots[i] = k
	d.used++
	// Each key was charged at least 49 bytes. Once that covers
	// the bitmap, materialize it and discard the temporary table.
	if uint64(d.used)*48 >= d.nwords*8 {
		d.words = make([]uint64, d.nwords)
		for _, k := range d.slots {
			if k != 0 {
				d.words[(k-1)>>6] |= 1 << ((k - 1) & 63)
			}
		}
		d.slots = nil
	} else if d.used*2 == len(d.slots) {
		bigger := make([]uint32, 2*len(d.slots))
		for _, k := range d.slots {
			if k != 0 {
				bigger[keySlot(bigger, k)] = k
			}
		}
		d.slots = bigger
	}
	return nil
}

func (a *accumulator) observeID(r *run, x uint64, cost int64) error {
	d := a.ids
	if d == nil || x < d.base || (x-d.base)>>6 >= d.nwords {
		return insertDistinct(r, a, &a.hashes, x, cost)
	}
	off := x - d.base
	if d.words == nil {
		return d.sparse(r, a, off, cost)
	}
	word, bit := &d.words[off>>6], uint64(1)<<(off&63)
	if *word&bit != 0 {
		return nil
	}
	if err := r.reserve(cost); err != nil {
		return err
	}
	*word |= bit
	a.n++
	return nil
}

func idCost(x uint64) int64 {
	var buf [20]byte
	return 48 + int64(len(strconv.AppendUint(buf[:0], x, 10)))
}

// count_uniq has the same memory accounting and insertion order as the
// scalar reducer. count_uniq_hash continues to hash the original text.
func reduceIDs[T uint16 | uint64](c *columnGroups, r *run, slot int, s store.Selection, values []T, lo, hi, limit uint64) error {
	words := ((hi - lo) >> 6) + 1
	fixed := idCost(lo)
	if fixed != idCost(hi) {
		fixed = 0
	}
	// With enough headroom even if every ID is new, update the
	// dense bitmap directly. Tight budgets still fail on the very
	// first new key exceeding the limit and always allow duplicates.
	ample := fixed != 0 && fixed*int64(s.Len()) <= r.env.MaxBytes-r.used
	for i := range s.Len() {
		if i&255 == 0 && r.env.Context.Err() != nil {
			return r.env.Context.Err()
		}
		row := s.At(i)
		a := &c.group(i, row).states[slot]
		if limit > 0 && a.n >= limit {
			if c.single != nil {
				return nil
			}
			continue
		}
		x := uint64(values[row])
		d := a.ids
		if d != nil && ample && x >= d.base && (x-d.base)>>6 < uint64(len(d.words)) {
			off := x - d.base
			word, bit := &d.words[off>>6], uint64(1)<<(off&63)
			if *word&bit == 0 {
				if err := r.reserve(fixed); err != nil {
					return err
				}
				*word |= bit
				a.n++
			}
			continue
		}
		if d == nil && words <= maxIDWords && a.hashes == nil {
			a.ids = &idWindow{base: lo, nwords: words, slots: make([]uint32, 16)}
		}
		cost := fixed
		if cost == 0 {
			cost = idCost(x)
		}
		if err := a.observeID(r, x, cost); err != nil {
			return err
		}
	}
	return nil
}
