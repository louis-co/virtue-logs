package aggregate

import (
	"bytes"

	"github.com/louis-co/open-vlogs/internal/store"
)

// addWeighted uses the frequencies of a whole dictionary or a selected
// group. Two different fields may use exactly the same codes (for example
// severity name and severity number). Compare every code, since identical
// dictionaries or a sample alone say nothing about row alignment.
//
// The caller proved every valid dictionary entry is a small integer.
// Check every possible carry before changing any accumulator. Fractional
// or very large prior state must retain the original left-to-right order.
func (c *columnGroups) addWeighted(slot int, s store.Selection, v store.Vector, numbers *[256]float64, valid *[256]bool) bool {
	if c.single != nil {
		order, freq := v.CodeCounts(s)
		a := &c.single.states[slot]
		if order == nil || !exactIntegerBlock(a.sum, s.Len()) {
			return false
		}
		for _, code := range order {
			if valid[code] {
				a.n += uint64(freq[code])
				a.sum += float64(freq[code]) * numbers[code]
			}
		}
		return true
	}
	if c.codes == nil {
		return false
	}
	order := c.order[:c.seen]
	for _, code := range order {
		if !exactIntegerBlock(c.byCode[code].states[slot].sum, s.Len()) {
			return false
		}
	}
	if !bytes.Equal(c.codes, v.Codes()) {
		// Unrelated dictionaries still benefit from a dense inner
		// loop. Count only the values accepted by the numeric parser.
		lo, hi, contiguous := s.Range()
		if !contiguous || hi-lo > 32768 {
			return false
		}
		// Even 32,768 copies of ±65,535 fit in a signed 32-bit sum.
		type pair struct {
			sum   int32
			count uint32
		}
		var terms, totals [256]pair
		for i := range v.Dictionary() {
			if valid[i] {
				terms[i] = pair{int32(numbers[i]), 1}
			}
		}
		values := v.Codes()[lo:hi]
		for i, code := range c.codes[lo:hi] {
			term := terms[values[i]]
			totals[code].sum += term.sum
			totals[code].count += term.count
		}
		for _, code := range order {
			if totals[code].count == 0 {
				continue
			}
			a := &c.byCode[code].states[slot]
			a.n += uint64(totals[code].count)
			a.sum += float64(totals[code].sum)
		}
		return true
	}
	for _, code := range order {
		if valid[code] {
			a := &c.byCode[code].states[slot]
			a.n += uint64(c.weight[code])
			a.sum += float64(c.weight[code]) * numbers[code]
		}
	}
	return true
}
