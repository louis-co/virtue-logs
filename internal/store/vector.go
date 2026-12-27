package store

import (
	"context"
	"encoding/binary"
	"errors"
	"math/bits"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/louis-co/open-vlogs/internal/textscan"
)

// Vector is one immutable column. The zero value represents a missing field.
// For a low-cardinality column, values are dense byte codes into dict.
type Vector struct {
	literals *literalIndex
	text     *textVector
	raw      []string
	codes    []byte
	dict     []string
	constant string
	masks    *dictionaryMasks
	numbers  *smallNumbers
	wide     *wideNumbers
}

func (v Vector) At(i int) string {
	if n := v.numbers; n != nil {
		return n.text[n.values[i]-n.low]
	}
	if v.wide != nil {
		return v.wide.at(i)
	}
	if v.text != nil {
		return v.text.at(i)
	}
	if v.raw != nil {
		return v.raw[i]
	}
	if v.codes != nil {
		return v.dict[v.codes[i]]
	}
	return v.constant
}
func (v Vector) Constant() (string, bool) {
	return v.constant, v.raw == nil && v.codes == nil && v.numbers == nil && v.wide == nil && v.text == nil
}

// Unsigned16 exposes only dense, canonical, unsigned integer vectors
// whose exact values fit in 16 bits. Like Codes, the slice is read-only.
func (v Vector) Unsigned16() []uint16 {
	if v.numbers == nil {
		return nil
	}
	return v.numbers.values
}

// Unsigned16Bounds returns the validated inclusive range for Unsigned16.
func (v Vector) Unsigned16Bounds() (lo, hi uint16) {
	if n := v.numbers; n != nil {
		return n.low, n.low + uint16(len(n.text)-1)
	}
	return 0, 0
}

// Unsigned64 exposes dense, canonical decimal columns stored as wide
// integers, and the checked minimum and maximum over the whole block.
// The returned slice is read-only. A nil slice means this representation
// is unavailable. Small dictionary-backed integers use Unsigned16.
func (v Vector) Unsigned64() (values []uint64, low, high uint64) {
	if w := v.wide; w != nil {
		return w.values, w.lo, w.hi
	}
	return nil, 0, 0
}

// Dictionary and Codes are read-only. Code zero denotes an absent value.
func (v Vector) Dictionary() []string { return v.dict }
func (v Vector) Codes() []byte        { return v.codes }

// Selection retains a contiguous range without allocating a row index for
// every event. Only a non-contiguous filter needs to populate indices.
type Selection struct {
	start, end int
	indices    []int
}

// Range returns the half-open contiguous interval, if any.
func (s Selection) Range() (int, int, bool) { return s.start, s.end, s.indices == nil }

func (s Selection) Len() int { return s.end - s.start }
func (s Selection) At(i int) int {
	if s.indices != nil {
		return s.indices[s.start+i]
	}
	return s.start + i
}
func (s Selection) Slice(i, j int) Selection { s.end = s.start + j; s.start += i; return s }

// Clone makes a selection safe to consume independently with Match or Filter.
// A contiguous interval needs no copy. Only the active part of a sparse
// selection is retained, even when it is a slice of a larger selection.
func (s Selection) Clone() Selection {
	if s.indices == nil {
		return s
	}
	return Selection{indices: slices.Clone(s.indices[s.start:s.end]), end: s.Len()}
}

func (s Selection) Filter(accept func(i int) bool) Selection {
	var keep []int
	if s.indices != nil {
		keep = s.indices[:0]
	}
	for j := 0; j < s.Len(); j++ {
		i := s.At(j)
		if accept(i) {
			keep = append(keep, i)
		}
	}
	return Selection{end: len(keep), indices: keep}
}

// Match consumes the given selection. Each dictionary term is tested at
// most once. This is especially useful for status codes and stream labels.
func (v Vector) Match(ctx context.Context, s Selection, accept func(string) bool) (Selection, error) {
	if err := ctx.Err(); err != nil {
		return Selection{}, err
	}
	if s.Len() == 0 {
		return s, nil
	}
	if x, ok := v.Constant(); ok {
		if !accept(x) {
			return Selection{}, ctx.Err()
		}
		return s, ctx.Err()
	}
	var mask [256]bool
	single := -1
	for i, value := range v.dict {
		mask[i] = accept(value)
		if mask[i] {
			if single == -1 {
				single = i
			} else {
				single = -2
			}
		}
	}
	if lo, hi, ok := s.Range(); ok && hi <= maxBlockRows {
		// Bound the temporary selection to one bit per physical row.
		// Sparse matches need only the surviving indexes, and full
		// matches can retain the input range without allocating at all.
		var selected rowBits
		switch {
		case v.codes != nil && single >= 0 && len(v.codes) <= maxBlockRows && hi-lo >= len(v.codes)/4:
			fillCodeMask(selected[:], v.codes, byte(single))
		case v.codes != nil:
			for i, code := range v.codes[lo:hi] {
				if mask[code] {
					selected.add(lo + i)
				}
			}
		case v.numbers != nil && len(v.numbers.text) <= s.Len():
			if err := v.numbers.match(ctx, lo, hi, accept, &selected); err != nil {
				return Selection{}, err
			}
		case v.raw != nil:
			for i, value := range v.raw[lo:hi] {
				if i%256 == 0 && ctx.Err() != nil {
					return Selection{}, ctx.Err()
				}
				if accept(value) {
					selected.add(lo + i)
				}
			}
		default:
			for i := lo; i < hi; i++ {
				if i%256 == 0 && ctx.Err() != nil {
					return Selection{}, ctx.Err()
				}
				if accept(v.At(i)) {
					selected.add(i)
				}
			}
		}
		return s.intersectBits(&selected), ctx.Err()
	}
	var out []int
	if s.indices != nil {
		out = s.indices[:0]
	}
	if v.codes != nil {
		for j := 0; j < s.Len(); j++ {
			i := s.At(j)
			if mask[v.codes[i]] {
				if out == nil {
					out = make([]int, 0, s.Len()-j)
				}
				out = append(out, i)
			}
		}
	} else {
		for j := 0; j < s.Len(); j++ {
			if j%256 == 0 && ctx.Err() != nil {
				return Selection{}, ctx.Err()
			}
			i := s.At(j)
			if accept(v.At(i)) {
				if out == nil {
					out = make([]int, 0, s.Len()-j)
				}
				out = append(out, i)
			}
		}
	}
	return Selection{end: len(out), indices: out}, nil
}

func decodeTimes(raw []byte, b *block) ([]int64, error) {
	times := make([]int64, b.Rows)
	ns := b.First
	for i := range times {
		x, n := binary.Uvarint(raw)
		if n <= 0 || x > uint64(b.Last-ns) || i == 0 && x != 0 {
			return nil, errors.New("invalid timestamp delta")
		}
		ns += int64(x)
		times[i] = ns
		raw = raw[n:]
	}
	if len(raw) != 0 || ns != b.Last {
		return nil, errors.New("timestamp count mismatch")
	}
	return times, nil
}

// Cold columns use one string and one offset per row. Empty spans
// represent absent fields. There is no sentinel byte to escape or match.
type textVector struct {
	data string
	ends []uint32
}

func (v *textVector) at(i int) string { return v.data[v.ends[i]:v.ends[i+1]] }

func decodeValues(raw []byte, rows int) (*columnData, error) {
	if rows < 0 || rows > maxBlockRows || len(raw) > maxColumnSize {
		return nil, errors.New("invalid text vector size")
	}
	ends := make([]uint32, rows+1)
	var buf strings.Builder
	buf.Grow(len(raw))
	i := 0
	for len(raw) > 0 {
		delta, n := binary.Uvarint(raw)
		if n <= 0 || delta >= uint64(rows-i) {
			return nil, errors.New("invalid sparse row number")
		}
		for range int(delta) {
			i++
			ends[i] = uint32(buf.Len())
		}
		raw = raw[n:]
		l, n := binary.Uvarint(raw)
		if n <= 0 || l > uint64(len(raw)-n) {
			return nil, errors.New("invalid sparse column length")
		}
		raw = raw[n:]
		buf.Write(raw[:l])
		raw = raw[l:]
		i++
		ends[i] = uint32(buf.Len())
	}
	for i < rows {
		i++
		ends[i] = uint32(buf.Len())
	}
	v := &textVector{data: buf.String(), ends: ends}
	// Legacy sparse columns can still benefit from a dictionary. Avoid
	// materializing thousands of strings on high-cardinality blocks.
	if rows >= 32 && v.repeated() {
		plain := make([]string, rows)
		for i := range plain {
			plain[i] = v.at(i)
		}
		if dict, size, ok := newDictionary(plain); ok {
			return &columnData{values: dict, size: size}, nil
		}
	}
	return &columnData{values: Vector{text: v}, size: int64(buf.Cap() + 4*len(ends) + 48)}, nil
}

func (v *textVector) repeated() bool {
	// Probe at most 32 populated values. This only affects representation,
	// never the exact values retained in the column.
	var sample [16]string
	k, n := 0, 0
	for i := 0; i+1 < len(v.ends) && n < 32; i++ {
		s := v.at(i)
		if s == "" {
			continue
		}
		n++
		if !slices.Contains(sample[:k], s) {
			if k == len(sample) {
				return false
			}
			sample[k] = s
			k++
		}
	}
	return true
}

func newDictionary(values []string) (Vector, int64, bool) {
	dict := []string{""}
	index := make(map[string]byte)
	codes := make([]byte, len(values))
	for i, x := range values {
		if x == "" {
			continue
		}
		code, ok := index[x]
		if !ok {
			if len(dict) >= 256 || len(dict)*4 > len(values) {
				return Vector{}, 0, false
			}
			code = byte(len(dict))
			dict = append(dict, x)
			index[x] = code
		}
		codes[i] = code
	}
	// Release the original text buffer instead of retaining it through a
	// handful of substrings. All readers share this compact immutable table.
	dict = slices.Clip(dict)
	size := int64(len(codes) + 16*len(dict))
	for i, v := range dict {
		dict[i] = strings.Clone(v)
		size += int64(len(v))
	}
	return Vector{codes: codes, dict: dict}, size, true
}

// ColumnTest is an exact, row-local predicate. A missing field has value "".
type ColumnTest struct {
	// Labels is an equivalent conjunction over proven stream label columns.
	Labels []ColumnTest
	// DigitInvariant is a proof supplied by the predicate compiler.
	// Accept cannot distinguish any two nonempty ASCII digit runs.
	DigitInvariant bool
	// IntegerExact proves that on a canonical unsigned decimal column
	// Accept is equivalent to literal equality, including leading zeros.
	IntegerExact bool
	// StringExact proves literal equality even on arbitrary dictionary values.
	StringExact bool
	// Literal, when nonempty, is necessary for a match. Accept still
	// verifies every candidate, including complete word boundaries.
	Literal string
	Field   string
	Accept  func(string) bool
}

// Each low-cardinality code owns one bit per row. These masks are indexed
// only by the physical dictionary codes, so e.g. _stream_id and _stream can
// share them while applying different string predicates. Charge the entire
// allocation before cache admission, build it only on first use.
// With 64 values plus the missing code, at most 33,280 bytes of
// bitmaps can be retained for a full 4,096-row block.
const maxMaskedCodes = 65

type dictionaryMasks struct {
	once      sync.Once
	first     atomic.Pointer[singleCodeMask]
	stride    int
	data      []uint64
	frequency [maxMaskedCodes]uint16
	order     [maxMaskedCodes]byte
	seen      int
}

func (d *columnData) reserveMasks() {
	if text := d.values.text; text != nil {
		n := len(text.ends) - 1
		if n >= 128 && n <= maxBlockRows && len(text.data) >= 8*n {
			d.values.literals = &literalIndex{}
			d.size += int64(64 + 8*((n+7)/8))
		}
		return
	}
	n, k := len(d.values.codes), len(d.values.dict)
	if n < 256 || n > maxBlockRows || k < 2 || k > maxMaskedCodes {
		return
	}
	width := (n + 63) / 64
	d.values.masks = &dictionaryMasks{stride: width}
	d.size += int64(352 + 8*(k+1)*width)
}

type rowBits [maxBlockRows / 64]uint64

func (m *rowBits) add(i int) { m[i/64] |= uint64(1) << uint(i&63) }

var fullIndex = &singleCodeMask{code: -1}

func (v Vector) indexCodes() {
	m := v.masks
	m.once.Do(func() {
		m.first.CompareAndSwap(nil, fullIndex)
		m.data = make([]uint64, m.stride*len(v.dict))
		for i, code := range v.codes {
			m.data[int(code)*m.stride+i/64] |= uint64(1) << uint(i&63)
			if m.frequency[code] == 0 {
				m.order[m.seen] = code
				m.seen++
			}
			m.frequency[code]++
		}
	})
}

// CodeCounts returns the present codes in first-appearance order and
// frequencies by code. Both slices are read-only. A partial selection must
// count its own codes, even if it happens to include the same distinct keys.
func (v Vector) CodeCounts(s Selection) (order []byte, frequency []uint16) {
	if v.masks == nil || s.indices != nil || s.start != 0 || s.end != len(v.codes) {
		return nil, nil
	}
	v.indexCodes()
	m := v.masks
	return m.order[:m.seen], m.frequency[:len(v.dict)]
}

// A selective lookup on a dictionary can touch just one code.
// Retain that first bitmap. A second code or a multi-code condition
// falls back to the complete shared index. Both are charged up front.
type singleCodeMask struct {
	code  int
	words []uint64
}

func (v Vector) codeMask(code int) []uint64 {
	m := v.masks
	p := m.first.Load()
	if p == nil {
		p = &singleCodeMask{code: code, words: make([]uint64, m.stride)}
		fillCodeMask(p.words, v.codes, byte(code))
		m.first.CompareAndSwap(nil, p)
	}
	if p.code == code {
		return p.words
	}
	v.indexCodes()
	return m.data[code*m.stride : (code+1)*m.stride]
}

func fillCodeMask(dst []uint64, codes []byte, code byte) {
	const low = 0x7f7f7f7f7f7f7f7f
	target := uint64(code) * 0x0101010101010101
	i := 0
	for ; i+8 <= len(codes); i += 8 {
		x := binary.LittleEndian.Uint64(codes[i:]) ^ target
		// Keeping the low seven bits avoids carries between lanes.
		// Only equal bytes have a clear high bit after the OR.
		equal := ^(((x & low) + low) | x | low)
		pack := (equal >> 7) * 0x0102040810204080 >> 56
		dst[i/64] |= pack << uint(i&63)
	}
	for ; i < len(codes); i++ {
		if codes[i] == code {
			dst[i/64] |= uint64(1) << uint(i&63)
		}
	}
}

func (v Vector) intersect(dst *rowBits, first bool, t ColumnTest) bool {
	m := v.masks
	selected := -1
	var union rowBits
	for code, value := range v.dict {
		if t.StringExact && value != t.Literal || !t.StringExact && !t.Accept(value) {
			continue
		}
		if selected == -1 {
			selected = code
			continue
		}
		if selected >= 0 {
			v.indexCodes()
			copy(union[:], m.data[selected*m.stride:(selected+1)*m.stride])
			selected = -2
		}
		for i, x := range m.data[code*m.stride : (code+1)*m.stride] {
			union[i] |= x
		}
	}
	if selected == -1 {
		return false
	}
	words := union[:m.stride]
	if selected >= 0 {
		words = v.codeMask(selected)
	}
	var any uint64
	for i, x := range words {
		if !first {
			x &= dst[i]
		}
		dst[i] = x
		any |= x
	}
	return any != 0
}

// Restrict bitmap results to the selected time interval. Enumerating set
// bits preserves storage order, including ties in the timestamp column.
func (s Selection) clipCount(mask *rowBits) int {
	first, last := s.start/64, (s.end-1)/64
	mask[first] &= ^uint64(0) << uint(s.start&63)
	mask[last] &= ^uint64(0) >> uint((-s.end)&63)
	n := 0
	for _, w := range mask[first : last+1] {
		n += bits.OnesCount64(w)
	}
	return n
}

func (s Selection) intersectBits(mask *rowBits) Selection {
	n := s.clipCount(mask)
	if n == s.Len() {
		return s
	}
	first, last := s.start/64, (s.end-1)/64
	out := make([]int, 0, n)
	for j := first; j <= last; j++ {
		for w := mask[j]; w != 0; w &= w - 1 {
			out = append(out, j*64+bits.TrailingZeros64(w))
		}
	}
	return Selection{end: n, indices: out}
}

// Match consumes s, fusing consecutive dictionary predicates before
// materializing indices. Hot rows, plain text and large dictionaries use
// ordinary selection matching, with the same authoritative predicate.
func (b *ColumnBlock) Match(s Selection, tests []ColumnTest) (Selection, error) {
	return b.match(s, tests, nil)
}

// CountMatches applies the same tests as Match. When the final result
// is a bitmap, a scalar count needs no slice of matching row positions.
func (b *ColumnBlock) CountMatches(s Selection, tests []ColumnTest) (int, error) {
	var bits int
	rows, err := b.match(s, tests, &bits)
	if err != nil {
		return 0, err
	}
	return rows.Len() + bits, nil
}

func (b *ColumnBlock) match(s Selection, tests []ColumnTest, count *int) (Selection, error) {
	if b.block != nil && len(b.block.labels) > 0 {
		var ok bool
		var buf [4]ColumnTest
		tests, ok = b.labelPredicates(tests, buf[:0])
		if !ok {
			return Selection{}, b.ctx.Err()
		}
	}
	var mask rowBits
	active := false
	for _, t := range tests {
		if err := b.ctx.Err(); err != nil {
			return Selection{}, err
		}
		if s.Len() == 0 {
			break
		}
		v, err := b.column(t.Field, t.DigitInvariant)
		if err != nil {
			return Selection{}, err
		}
		if v.literals != nil && t.StringExact && t.Literal != "" && !v.literals.possible(v.text, t.Literal) {
			return Selection{}, b.ctx.Err()
		}
		if v.masks != nil && s.indices == nil {
			if count != nil && b.stats != nil && v.masks.first.Load() == nil {
				b.stats.buildingMasks = true
			}
			if !v.intersect(&mask, !active, t) {
				return Selection{}, b.ctx.Err()
			}
			active = true
			continue
		}
		if active {
			s = s.intersectBits(&mask)
			active = false
			if s.Len() == 0 {
				break
			}
		}
		if t.IntegerExact && (v.wide != nil || v.numbers != nil) {
			x, ok := decimal([]byte(t.Literal))
			if !ok {
				return Selection{}, b.ctx.Err()
			}
			if v.wide != nil {
				s = equalInteger(s, v.wide.values, x)
			} else {
				s = equalInteger(s, v.numbers.values, x)
			}
		} else if lo, hi, contiguous := s.Range(); v.text != nil && t.Literal != "" && contiguous && hi-lo >= 32 && hi <= maxBlockRows {
			var matched rowBits
			err = textscan.Candidates(b.ctx, v.text.data, v.text.ends, lo, hi, t.Literal, func(row int) {
				if t.Accept(v.text.at(row)) {
					matched.add(row)
				}
			})
			if err == nil {
				s = s.intersectBits(&matched)
			}
		} else {
			s, err = v.Match(b.ctx, s, t.Accept)
		}
		if err != nil {
			return Selection{}, err
		}
	}
	if active {
		if count != nil {
			*count = s.clipCount(&mask)
			return Selection{}, b.ctx.Err()
		}
		s = s.intersectBits(&mask)
	}
	return s, b.ctx.Err()
}
