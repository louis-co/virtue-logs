package store

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"strconv"
	"strings"
	"sync"
)

// All values have canonical unsigned decimal spellings. Keep leading-zero
// identifiers, signed text, sparse columns and overflows in the text codec.
type integerIndex struct {
	Min   uint64 `json:"l"`
	Max   uint64 `json:"h"`
	Delta bool   `json:"d,omitempty"`
}

func decimal(v []byte) (uint64, bool) {
	if len(v) == 0 || len(v) > 20 || len(v) > 1 && v[0] == '0' {
		return 0, false
	}
	var x uint64
	for _, c := range v {
		d := uint64(c - '0')
		if d > 9 || x > math.MaxUint64/10 || x == math.MaxUint64/10 && d > math.MaxUint64%10 {
			return 0, false
		}
		x = x*10 + d
	}
	return x, true
}

func (c *colBuilder) integers(rows int) ([]byte, *integerIndex) {
	if c.count != rows || rows < 32 {
		return nil, nil
	}
	var values [maxBlockRows]uint64
	data := c.data
	lo, hi := uint64(math.MaxUint64), uint64(0)
	ordered := true
	var prev uint64
	for i := range rows {
		// Dense builder, so the skipped-row count is always a single zero.
		data = data[1:]
		n, m := binary.Uvarint(data)
		data = data[m:]
		x, ok := decimal(data[:n])
		if !ok {
			return nil, nil
		}
		data = data[n:]
		lo, hi = min(lo, x), max(hi, x)
		if x < prev {
			ordered = false
		}
		prev = x
		values[i] = x
	}
	if lo == hi {
		return nil, nil
	}
	width := bits.Len64(hi - lo)
	size := (width*rows + 7) / 8
	if ordered && width > 8 {
		raw := make([]byte, 0, size)
		prev = lo
		for _, x := range values[:rows] {
			raw = binary.AppendUvarint(raw, x-prev)
			prev = x
			if len(raw) >= size {
				break
			}
		}
		if len(raw) < size {
			return raw, &integerIndex{Min: lo, Max: hi, Delta: true}
		}
	}
	raw := make([]byte, size)
	offset := 0
	for _, v := range values[:rows] {
		x := v - lo
		left := width
		for left > 0 {
			n := min(left, 8-(offset&7))
			raw[offset>>3] |= byte(x) << (offset & 7)
			offset += n
			x >>= n
			left -= n
		}
	}
	return raw, &integerIndex{Min: lo, Max: hi}
}

func decodeIntegers(raw []byte, info *integerIndex, rows int) (*columnData, error) {
	return decodeIntegerVector(raw, info, rows, false)
}

type smallNumbers struct {
	values []uint16
	low    uint16
	text   []string
}

// Compare the worst-case decoded sizes at this column's maximum decimal
// width. The cache charges the actual text lengths after validation.
func compactRange(lo, hi uint64, rows int) bool {
	if hi > math.MaxUint16 || hi < lo {
		return false
	}
	var scratch [5]byte
	width := len(strconv.AppendUint(scratch[:0], hi, 10))
	return 64+2*rows+int(hi-lo+1)*(16+width) <= rows*(16+width)
}

func (v *smallNumbers) match(ctx context.Context, lo, hi int, accept func(string) bool, selected *rowBits) error {
	var yes [maxBlockRows]bool
	for i, value := range v.text {
		if i%256 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		yes[i] = accept(value)
	}
	for i, x := range v.values[lo:hi] {
		if yes[x-v.low] {
			selected.add(lo + i)
		}
	}
	return nil
}

// Both input types are limited to maxBlockRows by the decoder. Test
// integers directly to avoid allocating text during a point lookup.
func equalInteger[T uint16 | uint64](s Selection, values []T, want uint64) Selection {
	if lo, hi, ok := s.Range(); ok {
		var selected rowBits
		for i, x := range values[lo:hi] {
			if uint64(x) == want {
				selected.add(lo + i)
			}
		}
		return s.intersectBits(&selected)
	}
	return s.Filter(func(i int) bool { return uint64(values[i]) == want })
}

// Wide integers retain their exact uint64 values for reductions without
// decimal conversion. Readers share a lazily rendered text view. Its full
// cost is reserved up front, including offsets for variable digit lengths.
type wideNumbers struct {
	values []uint64
	lo, hi uint64
	width  int
	once   sync.Once
	text   string
	ends   []uint32
}

func (w *wideNumbers) at(i int) string {
	w.once.Do(w.render)
	if w.ends != nil {
		return w.text[w.ends[i]:w.ends[i+1]]
	}
	return w.text[i*w.width : (i+1)*w.width]
}

func (w *wideNumbers) render() {
	if tplDigits(w.lo) != w.width {
		w.ends = make([]uint32, len(w.values)+1)
	}
	var b strings.Builder
	b.Grow(w.width * len(w.values))
	var buf [20]byte
	for i, x := range w.values {
		b.Write(strconv.AppendUint(buf[:0], x, 10))
		if w.ends != nil {
			w.ends[i+1] = uint32(b.Len())
		}
	}
	w.text = b.String()
}

func decodeIntegerVector(raw []byte, info *integerIndex, rows int, compact bool) (*columnData, error) {
	if info.Min >= info.Max || rows < 1 || rows > maxBlockRows {
		return nil, errors.New("invalid integer bounds")
	}
	width := bits.Len64(info.Max - info.Min)
	if !info.Delta && len(raw) != (width*rows+7)/8 {
		return nil, errors.New("invalid packed integer length")
	}
	// A single backing string keeps the cached column compact.
	var ends [maxBlockRows]uint32
	// Keep dense narrow integer ranges in numeric form. A small table
	// supplies the original canonical decimal strings to text consumers.
	// The legacy row reader still expects the original []string layout.
	var short []uint16
	var wide []uint64
	var digits []byte
	if compact && compactRange(info.Min, info.Max, rows) {
		short = make([]uint16, rows)
	} else if compact {
		wide = make([]uint64, rows)
	} else {
		digits = make([]byte, 0, rows*bits.Len64(info.Max)/3+rows)
	}
	prev := info.Min
	lo, hi := uint64(math.MaxUint64), uint64(0)
	offset := 0
	for i := range rows {
		var x uint64
		if info.Delta {
			delta, n := binary.Uvarint(raw)
			if n <= 0 || delta > info.Max-prev {
				return nil, errors.New("invalid integer delta")
			}
			raw = raw[n:]
			x = prev + delta
			prev = x
		} else {
			// Most offsets fit in a single unaligned load. Use the
			// byte loop at the tail and across 64-bit boundaries.
			if width+(offset&7) <= 64 && len(raw)-(offset>>3) >= 8 {
				x = binary.LittleEndian.Uint64(raw[offset>>3:]) >> (offset & 7) & ((uint64(1) << width) - 1)
				offset += width
			} else {
				for shift := 0; shift < width; {
					n := min(width-shift, 8-(offset&7))
					part := uint64(raw[offset>>3]>>(offset&7)) & ((1 << n) - 1)
					x |= part << shift
					offset += n
					shift += n
				}
			}
			if x > info.Max-info.Min {
				return nil, errors.New("invalid integer offset")
			}
			x += info.Min
		}
		lo, hi = min(lo, x), max(hi, x)
		if short != nil {
			short[i] = uint16(x)
		} else if wide != nil {
			wide[i] = x
		} else {
			digits = strconv.AppendUint(digits, x, 10)
			ends[i] = uint32(len(digits))
		}
	}
	if lo != info.Min || hi != info.Max || info.Delta && len(raw) != 0 || !info.Delta && offset&7 != 0 && raw[len(raw)-1]>>(offset&7) != 0 {
		return nil, errors.New("integer column does not match index")
	}
	if wide != nil {
		width := tplDigits(hi)
		size := 112 + rows*(8+width)
		if tplDigits(lo) != width {
			size += 4 * (rows + 1)
		}
		v := Vector{wide: &wideNumbers{values: wide, lo: lo, hi: hi, width: width}}
		return &columnData{values: v, size: int64(size)}, nil
	}
	if short != nil {
		count := int(hi - lo + 1)
		digits = make([]byte, 0, count*5)
		for i := range count {
			digits = strconv.AppendUint(digits, lo+uint64(i), 10)
			ends[i] = uint32(len(digits))
		}
		text := string(digits)
		table := make([]string, count)
		start := uint32(0)
		for i, end := range ends[:count] {
			table[i] = text[start:end]
			start = end
		}
		v := Vector{numbers: &smallNumbers{values: short, low: uint16(lo), text: table}}
		return &columnData{values: v, size: int64(64 + 2*rows + len(text) + 16*count)}, nil
	}
	text := string(digits)
	values := make([]string, rows)
	start := uint32(0)
	for i, end := range ends[:rows] {
		values[i] = text[start:end]
		start = end
	}
	return &columnData{values: Vector{raw: values}, size: int64(len(text) + 16*rows)}, nil
}
