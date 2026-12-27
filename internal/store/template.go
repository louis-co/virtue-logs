package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
)

const (
	tplFormatVersion = 1
	tplFlagFallback  = 1 << 4

	tplSlotBitpack = 0
	tplSlotDelta   = 1
	tplSlotRaw     = 2
	tplSlotDict    = 3

	tplMinRows       = 32
	tplMaxTemplates  = 127
	tplMaxSlots      = 16
	tplMaxDictBytes  = 32 << 10
	tplMaxSlotDict   = 32
	tplMaxFixedWidth = 20
)

var (
	tplErrInvalid  = errors.New("invalid template column")
	tplErrTooLarge = errors.New("template column exceeds maximum size")

	tplDigits100 = "00010203040506070809" +
		"10111213141516171819" +
		"20212223242526272829" +
		"30313233343536373839" +
		"40414243444546474849" +
		"50515253545556575859" +
		"60616263646566676869" +
		"70717273747576777879" +
		"80818283848586878889" +
		"90919293949596979899"

	tplMaxForWidth = [21]uint64{
		0,
		9,
		99,
		999,
		9999,
		99999,
		999999,
		9999999,
		99999999,
		999999999,
		9999999999,
		99999999999,
		999999999999,
		9999999999999,
		99999999999999,
		999999999999999,
		9999999999999999,
		99999999999999999,
		999999999999999999,
		9999999999999999999,
		math.MaxUint64,
	}
)

type tplSpanRef struct {
	off    uint32
	length uint32
}

type tplSlotEnc struct {
	firstOff    uint32
	firstLen    uint32
	firstVal    uint64
	constant    bool
	allUint     bool
	canonical   bool
	sameWidth   bool
	width       uint8
	ordered     bool
	lo          uint64
	hi          uint64
	prev        uint64
	vals        []uint64
	rawArena    []byte
	rawLens     []uint32
	rawTotalLen int
}

type tplDefEnc struct {
	firstOff uint32
	firstLen uint32
	count    int
	lits     []tplSpanRef
	slots    []tplSlotEnc
}

type tplFoldedDef struct {
	count int
	lits  [][]byte
	slots []*tplSlotEnc
}

func tplParseDigits(v []byte) (val uint64, ok bool, leadingZero bool) {
	n := len(v)
	if n == 0 || n > tplMaxFixedWidth {
		return 0, false, false
	}
	leadingZero = n > 1 && v[0] == '0'
	if n < tplMaxFixedWidth {
		for _, b := range v {
			d := uint64(b - '0')
			if d > 9 {
				return 0, false, false
			}
			val = val*10 + d
		}
		return val, true, leadingZero
	}
	for _, b := range v {
		d := uint64(b - '0')
		if d > 9 || val > math.MaxUint64/10 || (val == math.MaxUint64/10 && d > math.MaxUint64%10) {
			return 0, false, false
		}
		val = val*10 + d
	}
	return val, true, leadingZero
}

func tplAppendUint(dst []byte, x uint64) []byte {
	if x < 10 {
		return append(dst, byte('0'+x))
	}
	if x < 100 {
		i := x * 2
		return append(dst, tplDigits100[i], tplDigits100[i+1])
	}
	var tmp [20]byte
	pos := 20
	for x >= 100 {
		q := x / 100
		r := (x - q*100) * 2
		x = q
		pos -= 2
		tmp[pos] = tplDigits100[r]
		tmp[pos+1] = tplDigits100[r+1]
	}
	if x >= 10 {
		i := x * 2
		pos -= 2
		tmp[pos] = tplDigits100[i]
		tmp[pos+1] = tplDigits100[i+1]
	} else {
		pos--
		tmp[pos] = byte('0' + x)
	}
	return append(dst, tmp[pos:]...)
}

func tplAppendFixedWidth(dst []byte, x uint64, width int) []byte {
	var tmp [tplMaxFixedWidth]byte
	for i := width - 1; i >= 0; i-- {
		tmp[i] = byte('0' + x%10)
		x /= 10
	}
	return append(dst, tmp[:width]...)
}

func tplUvarintLen(x uint64) int {
	n := 1
	for x >= 0x80 {
		x >>= 7
		n++
	}
	return n
}

func tplDigits(x uint64) int {
	n := 1
	for x >= 10 {
		x /= 10
		n++
	}
	return n
}

func tplInitSlot(s *tplSlotEnc, data []byte, off, length int) {
	s.firstOff = uint32(off)
	s.firstLen = uint32(length)
	s.constant = true
	span := data[off : off+length]
	val, ok, lz := tplParseDigits(span)
	if ok {
		s.allUint = true
		s.firstVal = val
		s.canonical = !lz
		s.width = uint8(length)
		s.sameWidth = length >= 2 && length <= tplMaxFixedWidth
	}
}

func tplDowngradeSlotToRaw(s *tplSlotEnc, useFixedWidth bool, width int) {
	s.allUint = false
	s.canonical = false
	s.sameWidth = false
	s.rawLens = make([]uint32, 0, len(s.vals)+1)
	if useFixedWidth {
		s.rawArena = make([]byte, 0, len(s.vals)*width+32)
		for _, v := range s.vals {
			s.rawArena = tplAppendFixedWidth(s.rawArena, v, width)
			s.rawLens = append(s.rawLens, uint32(width))
			s.rawTotalLen += width
		}
	} else {
		s.rawArena = make([]byte, 0, len(s.vals)*8+32)
		for _, v := range s.vals {
			before := len(s.rawArena)
			s.rawArena = tplAppendUint(s.rawArena, v)
			l := len(s.rawArena) - before
			s.rawLens = append(s.rawLens, uint32(l))
			s.rawTotalLen += l
		}
	}
	s.vals = nil
}

func tplUpdateSlot(s *tplSlotEnc, data []byte, seen, off, length, capHint int) {
	span := data[off : off+length]
	if s.constant {
		first := data[s.firstOff : s.firstOff+s.firstLen]
		if len(span) == len(first) && bytes.Equal(span, first) {
			return
		}
		s.constant = false
		if s.allUint {
			s.vals = make([]uint64, seen, max(seen+1, capHint))
			for i := range seen {
				s.vals[i] = s.firstVal
			}
			s.lo = s.firstVal
			s.hi = s.firstVal
			s.prev = s.firstVal
			s.ordered = true
		} else {
			s.rawArena = make([]byte, 0, seen*len(first)+len(span))
			s.rawLens = make([]uint32, seen, max(seen+1, 16))
			for i := range seen {
				s.rawArena = append(s.rawArena, first...)
				s.rawLens[i] = uint32(len(first))
				s.rawTotalLen += len(first)
			}
		}
	}
	if s.allUint {
		val, ok, lz := tplParseDigits(span)
		if !ok {
			tplDowngradeSlotToRaw(s, !s.canonical, int(s.width))
			s.rawArena = append(s.rawArena, span...)
			s.rawLens = append(s.rawLens, uint32(length))
			s.rawTotalLen += length
			return
		}
		prevCanonical := s.canonical
		if lz {
			s.canonical = false
		}
		if length != int(s.width) {
			s.sameWidth = false
		}
		if !s.canonical && !s.sameWidth {
			tplDowngradeSlotToRaw(s, !prevCanonical, int(s.width))
			s.rawArena = append(s.rawArena, span...)
			s.rawLens = append(s.rawLens, uint32(length))
			s.rawTotalLen += length
			return
		}
		if val < s.lo {
			s.lo = val
		}
		if val > s.hi {
			s.hi = val
		}
		if val < s.prev {
			s.ordered = false
		}
		s.prev = val
		s.vals = append(s.vals, val)
		return
	}
	s.rawArena = append(s.rawArena, span...)
	s.rawLens = append(s.rawLens, uint32(length))
	s.rawTotalLen += length
}

// tplScanRow splits val on maximal ASCII digit runs [0-9]+.
// It writes the canonical skeleton into keyBuf (replacing each digit run with '0',
// which cannot appear in any literal segment) and returns the number of spans,
// or -1 if the row exceeds tplMaxSlots.
func tplScanRow(val []byte, keyBuf []byte, spans *[tplMaxSlots][2]int) ([]byte, int) {
	keyBuf = keyBuf[:0]
	k := 0
	i := 0
	n := len(val)
	for i < n {
		litStart := i
		for i+8 <= n {
			w := binary.LittleEndian.Uint64(val[i:])
			x := w ^ 0x3030303030303030
			m := (x - 0x0a0a0a0a0a0a0a0a) &^ x & 0x8080808080808080
			if m != 0 {
				i += bits.TrailingZeros64(m) >> 3
				goto foundDigit
			}
			i += 8
		}
		for i < n && val[i]-'0' > 9 {
			i++
		}
	foundDigit:
		if i > litStart {
			keyBuf = append(keyBuf, val[litStart:i]...)
		}
		if i == n {
			break
		}
		if k >= tplMaxSlots {
			return keyBuf, -1
		}
		spanStart := i
		i++
		for i < n && val[i]-'0' <= 9 {
			i++
		}
		spans[k] = [2]int{spanStart, i}
		k++
		keyBuf = append(keyBuf, '0')
	}
	return keyBuf, k
}

func tplGrowZero(out []byte, n int) ([]byte, int) {
	start := len(out)
	if cap(out)-start < n {
		grown := make([]byte, start+n, max(start+n, cap(out)*2))
		copy(grown, out)
		return grown, start
	}
	out = out[:start+n]
	clear(out[start:])
	return out, start
}

func tplPackBits(dst []byte, vals []uint64, lo uint64, width int) {
	switch width {
	case 8:
		for i, v := range vals {
			dst[i] = byte(v - lo)
		}
		return
	case 16:
		for i, v := range vals {
			binary.LittleEndian.PutUint16(dst[i*2:], uint16(v-lo))
		}
		return
	case 32:
		for i, v := range vals {
			binary.LittleEndian.PutUint32(dst[i*4:], uint32(v-lo))
		}
		return
	case 64:
		for i, v := range vals {
			binary.LittleEndian.PutUint64(dst[i*8:], v-lo)
		}
		return
	}
	offset := 0
	for _, v := range vals {
		x := v - lo
		left := width
		for left > 0 {
			n := min(left, 8-(offset&7))
			dst[offset>>3] |= byte(x) << (offset & 7)
			offset += n
			x >>= n
			left -= n
		}
	}
}

func tplPackByteCodes(dst []byte, codes []uint8, width int) {
	if width == 8 {
		copy(dst, codes)
		return
	}
	var pending uint16
	var shift uint
	i := 0
	for _, code := range codes {
		pending |= uint16(code) << shift
		shift += uint(width)
		if shift >= 8 {
			dst[i] = byte(pending)
			i++
			shift -= 8
			pending >>= 8
		}
	}
	if shift != 0 {
		dst[i] = byte(pending)
	}
}

func tplUnpackByteCodes(dst []uint8, src []byte, width, count, limit int) error {
	if width == 8 {
		for i := range count {
			code := src[i]
			if int(code) >= limit {
				return tplErrInvalid
			}
			dst[i] = code
		}
		return nil
	}
	var pending uint16
	var available uint
	mask := uint8((1 << width) - 1)
	p := 0
	for i := range count {
		if available < uint(width) {
			pending |= uint16(src[p]) << available
			p++
			available += 8
		}
		code := uint8(pending) & mask
		if int(code) >= limit {
			return tplErrInvalid
		}
		dst[i] = code
		pending >>= uint(width)
		available -= uint(width)
	}
	if pending != 0 || p != len(src) {
		return tplErrInvalid
	}
	return nil
}

func tplAppendSlot(out []byte, s *tplSlotEnc, cnt int) []byte {
	if s.allUint {
		fixedWidth := uint8(0)
		if !s.canonical {
			fixedWidth = s.width
		}
		lo := s.lo
		span := s.hi - lo
		width := bits.Len64(span)
		bitpackBytes := (width*cnt + 7) / 8
		bitpackTotal := 1 + tplUvarintLen(lo) + tplUvarintLen(span) + bitpackBytes

		bestKind := tplSlotBitpack
		bestTotal := bitpackTotal

		var deltaBuf []byte
		if s.ordered && width > 8 {
			deltaBuf = make([]byte, 0, bitpackBytes)
			prev := lo
			exceeded := false
			for _, x := range s.vals {
				deltaBuf = binary.AppendUvarint(deltaBuf, x-prev)
				prev = x
				if len(deltaBuf) >= bitpackBytes {
					exceeded = true
					break
				}
			}
			if !exceeded {
				deltaTotal := 1 + tplUvarintLen(lo) + tplUvarintLen(span) + len(deltaBuf)
				if deltaTotal < bestTotal {
					bestKind = tplSlotDelta
					bestTotal = deltaTotal
				}
			}
		}

		// Try slot dictionary if bit-width is relatively wide and cardinality is small.
		// Use fixed-size stack storage so high-cardinality slots bail out with zero heap allocs.
		var dictVals [tplMaxSlotDict]uint64
		var dictCodes [maxBlockRows]uint8
		dictCount := 0
		if cnt >= 16 && bestTotal > cnt/2+16 {
			ok := true
			tableBytes := 0
			for i, v := range s.vals {
				code := -1
				for j := range dictCount {
					if dictVals[j] == v {
						code = j
						break
					}
				}
				if code < 0 {
					if dictCount >= tplMaxSlotDict {
						ok = false
						break
					}
					code = dictCount
					dictVals[dictCount] = v
					dictCount++
					dlen := int(fixedWidth)
					if dlen == 0 {
						dlen = tplDigits(v)
					}
					tableBytes += tplUvarintLen(uint64(dlen)) + dlen
				}
				dictCodes[i] = uint8(code)
			}
			if ok && dictCount >= 2 {
				dw := bits.Len8(uint8(dictCount - 1))
				dCodeBytes := (dw*cnt + 7) / 8
				dictTotal := 1 + tplUvarintLen(uint64(dictCount)) + tableBytes + dCodeBytes
				if dictTotal < bestTotal {
					bestKind = tplSlotDict
					bestTotal = dictTotal
				}
			}
		}

		switch bestKind {
		case tplSlotBitpack:
			out = append(out, byte(tplSlotBitpack|(fixedWidth<<3)))
			out = binary.AppendUvarint(out, lo)
			out = binary.AppendUvarint(out, span)
			var start int
			out, start = tplGrowZero(out, bitpackBytes)
			tplPackBits(out[start:], s.vals, lo, width)
			return out
		case tplSlotDelta:
			out = append(out, byte(tplSlotDelta|(fixedWidth<<3)))
			out = binary.AppendUvarint(out, lo)
			out = binary.AppendUvarint(out, span)
			out = append(out, deltaBuf...)
			return out
		case tplSlotDict:
			out = append(out, byte(tplSlotDict))
			out = binary.AppendUvarint(out, uint64(dictCount))
			var scratch [tplMaxFixedWidth]byte
			for j := range dictCount {
				v := dictVals[j]
				var b []byte
				if fixedWidth != 0 {
					b = tplAppendFixedWidth(scratch[:0], v, int(fixedWidth))
				} else {
					b = tplAppendUint(scratch[:0], v)
				}
				out = binary.AppendUvarint(out, uint64(len(b)))
				out = append(out, b...)
			}
			dw := bits.Len8(uint8(dictCount - 1))
			dCodeBytes := (dw*cnt + 7) / 8
			var start int
			out, start = tplGrowZero(out, dCodeBytes)
			tplPackByteCodes(out[start:], dictCodes[:cnt], dw)
			return out
		}
	}

	// Raw slot: try slot dictionary if low cardinality, else raw length-prefixed stream.
	rawTotal := 1 + s.rawTotalLen
	for _, l := range s.rawLens {
		rawTotal += tplUvarintLen(uint64(l))
	}
	if cnt >= 8 {
		var dictSlices [tplMaxSlotDict][]byte
		var dictCodes [maxBlockRows]uint8
		dictCount := 0
		ok := true
		tableBytes := 0
		pos := 0
		for i, l := range s.rawLens {
			b := s.rawArena[pos : pos+int(l)]
			pos += int(l)
			code := -1
			for j := range dictCount {
				if bytes.Equal(dictSlices[j], b) {
					code = j
					break
				}
			}
			if code < 0 {
				if dictCount >= tplMaxSlotDict {
					ok = false
					break
				}
				code = dictCount
				dictSlices[dictCount] = b
				dictCount++
				tableBytes += tplUvarintLen(uint64(l)) + int(l)
			}
			dictCodes[i] = uint8(code)
		}
		if ok && dictCount >= 2 {
			dw := bits.Len8(uint8(dictCount - 1))
			dCodeBytes := (dw*cnt + 7) / 8
			dictTotal := 1 + tplUvarintLen(uint64(dictCount)) + tableBytes + dCodeBytes
			if dictTotal < rawTotal {
				out = append(out, byte(tplSlotDict))
				out = binary.AppendUvarint(out, uint64(dictCount))
				for j := range dictCount {
					b := dictSlices[j]
					out = binary.AppendUvarint(out, uint64(len(b)))
					out = append(out, b...)
				}
				var start int
				out, start = tplGrowZero(out, dCodeBytes)
				tplPackByteCodes(out[start:], dictCodes[:cnt], dw)
				return out
			}
		}
	}

	out = append(out, byte(tplSlotRaw))
	pos := 0
	for _, l := range s.rawLens {
		out = binary.AppendUvarint(out, uint64(l))
		out = append(out, s.rawArena[pos:pos+int(l)]...)
		pos += int(l)
	}
	return out
}

// templateValues encodes a dense, varied text column whose rows repeat a small
// set of literal skeletons separated by numeric spans. It returns nil if the
// column is sparse, constant, has excessive patterns, or does not compress well.
func (c *colBuilder) templateValues(rows int) []byte {
	if rows < tplMinRows || rows > maxBlockRows || c.count != rows || c.last != rows || !c.varied || len(c.data) == 0 || len(c.data) > maxColumnSize {
		return nil
	}
	maxTemplates := min(tplMaxTemplates, rows/4)
	maxFallback := rows / 8

	index := make(map[string]int, 16)
	templates := make([]tplDefEnc, 0, 16)
	litArena := make([]tplSpanRef, 0, 64)
	slotArena := make([]tplSlotEnc, 0, 32)
	var rowTpl [maxBlockRows]uint8
	var fallbacks []tplSpanRef
	var keyStack [512]byte
	keyBuf := keyStack[:0]
	var spans [tplMaxSlots][2]int

	raw := c.data
	dictBytes := 0
	for r := range rows {
		if len(raw) < 2 || raw[0] != 0 {
			return nil
		}
		raw = raw[1:]
		var l uint64
		if raw[0] < 0x80 {
			l = uint64(raw[0])
			raw = raw[1:]
		} else {
			var n int
			l, n = binary.Uvarint(raw)
			if n <= 0 {
				return nil
			}
			raw = raw[n:]
		}
		if l > uint64(len(raw)) {
			return nil
		}
		valOff := len(c.data) - len(raw)
		val := raw[:l]
		raw = raw[l:]

		if int(l) > tplMaxDictBytes {
			if len(fallbacks) >= maxFallback {
				return nil
			}
			rowTpl[r] = 0
			fallbacks = append(fallbacks, tplSpanRef{off: uint32(valOff), length: uint32(l)})
			if (r == 63 && rows >= 128 && len(templates)+len(fallbacks) > 58) ||
				(r == 127 && rows >= 256 && len(templates)+len(fallbacks) > 104) {
				return nil
			}
			continue
		}

		var k int
		keyBuf, k = tplScanRow(val, keyBuf, &spans)
		if k < 0 {
			if len(fallbacks) >= maxFallback {
				return nil
			}
			rowTpl[r] = 0
			fallbacks = append(fallbacks, tplSpanRef{off: uint32(valOff), length: uint32(l)})
			if (r == 63 && rows >= 128 && len(templates)+len(fallbacks) > 58) ||
				(r == 127 && rows >= 256 && len(templates)+len(fallbacks) > 104) {
				return nil
			}
			continue
		}

		tid, ok := index[string(keyBuf)]
		if !ok {
			litSum := len(keyBuf) - k
			if len(templates) >= maxTemplates || dictBytes+litSum > tplMaxDictBytes {
				if len(fallbacks) >= maxFallback {
					return nil
				}
				rowTpl[r] = 0
				fallbacks = append(fallbacks, tplSpanRef{off: uint32(valOff), length: uint32(l)})
				if (r == 63 && rows >= 128 && len(templates)+len(fallbacks) > 58) ||
					(r == 127 && rows >= 256 && len(templates)+len(fallbacks) > 104) {
					return nil
				}
				continue
			}
			litStart := len(litArena)
			pos := 0
			for s := range k {
				litArena = append(litArena, tplSpanRef{off: uint32(valOff + pos), length: uint32(spans[s][0] - pos)})
				pos = spans[s][1]
			}
			litArena = append(litArena, tplSpanRef{off: uint32(valOff + pos), length: uint32(int(l) - pos)})
			lits := litArena[litStart : litStart+k+1 : litStart+k+1]
			var slots []tplSlotEnc
			if k > 0 {
				slotStart := len(slotArena)
				for range k {
					slotArena = append(slotArena, tplSlotEnc{})
				}
				slots = slotArena[slotStart : slotStart+k : slotStart+k]
				for s := range k {
					tplInitSlot(&slots[s], c.data, valOff+spans[s][0], spans[s][1]-spans[s][0])
				}
			}
			tid = len(templates)
			templates = append(templates, tplDefEnc{
				firstOff: uint32(valOff),
				firstLen: uint32(l),
				count:    1,
				lits:     lits,
				slots:    slots,
			})
			index[string(keyBuf)] = tid
			dictBytes += litSum
			rowTpl[r] = uint8(tid + 1)
			if (r == 63 && rows >= 128 && len(templates)+len(fallbacks) > 58) ||
				(r == 127 && rows >= 256 && len(templates)+len(fallbacks) > 104) {
				return nil
			}
			continue
		}

		tpl := &templates[tid]
		capHint := min(max(rows/max(len(templates), 1), 32), 512)
		for s := range k {
			tplUpdateSlot(&tpl.slots[s], c.data, tpl.count, valOff+spans[s][0], spans[s][1]-spans[s][0], capHint)
		}
		tpl.count++
		rowTpl[r] = uint8(tid + 1)
		if (r == 63 && rows >= 128 && len(templates)+len(fallbacks) > 58) ||
			(r == 127 && rows >= 256 && len(templates)+len(fallbacks) > 104) {
			return nil
		}
	}
	if len(raw) != 0 || len(templates) == 0 {
		return nil
	}

	// Demote singleton templates into the verbatim fallback stream when doing so
	// shrinks the template alphabet without exceeding the fallback budget.
	singletons := 0
	for i := range templates {
		if templates[i].count == 1 {
			singletons++
		}
	}
	demoteSingletons := singletons > 0 && (singletons >= 2 || len(fallbacks) > 0) && len(fallbacks)+singletons <= maxFallback

	hasFallback := len(fallbacks) > 0 || demoteSingletons
	var remap [tplMaxTemplates + 1]uint8
	folded := make([]tplFoldedDef, 0, len(templates))
	foldedDictBytes := 0
	numericRows := 0

	for i := range templates {
		t := &templates[i]
		if demoteSingletons && t.count == 1 {
			remap[i+1] = 0
			continue
		}
		// Fold constant numeric spans back into adjacent literal segments.
		f := tplFoldedDef{count: t.count}
		var curLit []byte
		firstLit := c.data[t.lits[0].off : t.lits[0].off+t.lits[0].length]
		curLit = firstLit
		owned := false
		for s := range t.slots {
			slot := &t.slots[s]
			nextLit := c.data[t.lits[s+1].off : t.lits[s+1].off+t.lits[s+1].length]
			if slot.constant {
				constSpan := c.data[slot.firstOff : slot.firstOff+slot.firstLen]
				if !owned {
					buf := make([]byte, 0, len(curLit)+len(constSpan)+len(nextLit))
					buf = append(buf, curLit...)
					curLit = buf
					owned = true
				}
				curLit = append(curLit, constSpan...)
				curLit = append(curLit, nextLit...)
				if foldedDictBytes+len(curLit) > tplMaxDictBytes {
					return nil
				}
			} else {
				foldedDictBytes += len(curLit)
				if foldedDictBytes > tplMaxDictBytes {
					return nil
				}
				f.lits = append(f.lits, curLit)
				f.slots = append(f.slots, slot)
				curLit = nextLit
				owned = false
			}
		}
		foldedDictBytes += len(curLit)
		if foldedDictBytes > tplMaxDictBytes {
			return nil
		}
		f.lits = append(f.lits, curLit)
		if len(f.slots) > 0 {
			numericRows += f.count
		}
		newID := len(folded)
		if hasFallback {
			remap[i+1] = uint8(newID + 1)
		} else {
			remap[i+1] = uint8(newID)
		}
		folded = append(folded, f)
	}

	if len(folded) == 0 || numericRows*2 < rows {
		return nil
	}

	// Build final fallback list in row order and remap rowTpl to final codes.
	var finalFallbacks []tplSpanRef
	fallbackSrcBytes := 0
	if hasFallback {
		finalFallbacks = make([]tplSpanRef, 0, len(fallbacks)+singletons)
		fbIdx := 0
		for r := range rows {
			old := rowTpl[r]
			if old == 0 {
				ref := fallbacks[fbIdx]
				fbIdx++
				finalFallbacks = append(finalFallbacks, ref)
				fallbackSrcBytes += 1 + tplUvarintLen(uint64(ref.length)) + int(ref.length)
				rowTpl[r] = 0
			} else if remap[old] == 0 {
				t := &templates[old-1]
				ref := tplSpanRef{off: t.firstOff, length: t.firstLen}
				finalFallbacks = append(finalFallbacks, ref)
				fallbackSrcBytes += 1 + tplUvarintLen(uint64(ref.length)) + int(ref.length)
				rowTpl[r] = 0
			} else {
				rowTpl[r] = remap[old]
			}
		}
	} else {
		for r := range rows {
			rowTpl[r] = remap[rowTpl[r]]
		}
	}

	// Assemble output buffer with a tight initial capacity estimate.
	outCap := min(len(c.data)/2, foldedDictBytes+fallbackSrcBytes+rows*3+256)
	out := make([]byte, 0, max(outCap, 256))
	hdr := byte(tplFormatVersion)
	if hasFallback {
		hdr |= tplFlagFallback
	}
	out = append(out, hdr)
	out = binary.AppendUvarint(out, uint64(len(folded)))

	// Template dictionary.
	for i := range folded {
		f := &folded[i]
		out = binary.AppendUvarint(out, uint64(len(f.slots)))
		for _, lit := range f.lits {
			out = binary.AppendUvarint(out, uint64(len(lit)))
			out = append(out, lit...)
		}
	}

	// Template IDs (bit-packed when numCodes > 1).
	numCodes := len(folded)
	if hasFallback {
		numCodes++
	}
	if numCodes > 1 {
		idWidth := bits.Len8(uint8(numCodes - 1))
		idBytes := (idWidth*rows + 7) / 8
		var start int
		out, start = tplGrowZero(out, idBytes)
		tplPackByteCodes(out[start:], rowTpl[:rows], idWidth)
	}

	// Fallback stream.
	fbStart := len(out)
	for _, ref := range finalFallbacks {
		out = binary.AppendUvarint(out, uint64(ref.length))
		out = append(out, c.data[ref.off:ref.off+ref.length]...)
	}
	fallbackOutBytes := len(out) - fbStart

	// Per-(template, slot) numeric streams.
	for i := range folded {
		f := &folded[i]
		for _, slot := range f.slots {
			out = tplAppendSlot(out, slot, f.count)
			if len(out) > maxColumnSize {
				return nil
			}
		}
	}

	if len(out) >= len(c.data) || len(out) > maxColumnSize {
		return nil
	}
	nonFallbackOut := len(out) - fallbackOutBytes
	nonFallbackSrc := len(c.data) - fallbackSrcBytes
	if nonFallbackOut*2 > nonFallbackSrc {
		return nil
	}
	return out
}

type tplSlotDec struct {
	kind       uint8
	fixedWidth uint8
	width      uint8
	lo         uint64
	span       uint64
	mask       uint64
	buf        []byte
	deltaVals  []uint64
	rawVals    [][]byte
	dict       [][]byte
}

type tplDefDec struct {
	lits       [][]byte
	slots      []tplSlotDec
	baseLitLen int
}

func tplReadBitpackSlow(buf []byte, bitPos, width int) uint64 {
	var x uint64
	offset := bitPos
	for shift := 0; shift < width; {
		n := min(width-shift, 8-(offset&7))
		part := uint64(buf[offset>>3]>>(offset&7)) & ((uint64(1) << n) - 1)
		x |= part << shift
		offset += n
		shift += n
	}
	return x
}

func tplReadBitpackAt(buf []byte, idx, width int, mask uint64) uint64 {
	if width == 16 {
		return uint64(binary.LittleEndian.Uint16(buf[idx*2:]))
	}
	if width == 8 {
		return uint64(buf[idx])
	}
	bitPos := idx * width
	bytePos := bitPos >> 3
	if width <= 57 && bytePos+8 <= len(buf) {
		return (binary.LittleEndian.Uint64(buf[bytePos:]) >> uint(bitPos&7)) & mask
	}
	if width == 64 {
		return binary.LittleEndian.Uint64(buf[idx*8:])
	}
	return tplReadBitpackSlow(buf, bitPos, width)
}

// expandTemplateValues decodes a template-encoded column back into the
// canonical colBuilder.data wire format accepted by decodeValues:
// (uvarint zero skip, uvarint length, text) per row.
func expandTemplateValues(raw []byte, rows int) ([]byte, error) {
	return expandTemplateLimit(raw, rows, maxColumnSize)
}

func expandTemplateLimit(raw []byte, rows, limit int) ([]byte, error) {
	return readTemplateValues(raw, rows, limit, nil)
}

func readTemplateValues(raw []byte, rows, limit int, shapes *columnData) ([]byte, error) {
	if limit < 1 || limit > maxColumnSize || rows < 1 || rows > maxBlockRows || len(raw) < 2 || len(raw) > limit {
		return nil, tplErrInvalid
	}
	hdr := raw[0]
	rem := raw[1:]
	if hdr&0x0F != tplFormatVersion || hdr&^0x1F != 0 {
		return nil, tplErrInvalid
	}
	hasFallback := hdr&tplFlagFallback != 0

	numTpl64, n := binary.Uvarint(rem)
	if n <= 0 || numTpl64 == 0 || numTpl64 > tplMaxTemplates || numTpl64 > uint64(rows) {
		return nil, tplErrInvalid
	}
	rem = rem[n:]
	nt := int(numTpl64)

	templates := make([]tplDefDec, nt)
	totalDictBytes := 0
	for t := range nt {
		numSlots64, m := binary.Uvarint(rem)
		if m <= 0 || numSlots64 > tplMaxSlots {
			return nil, tplErrInvalid
		}
		rem = rem[m:]
		ns := int(numSlots64)
		lits := make([][]byte, ns+1)
		baseLitLen := 0
		for j := range ns + 1 {
			litLen, m := binary.Uvarint(rem)
			if m <= 0 || litLen > uint64(len(rem)-m) {
				return nil, tplErrInvalid
			}
			if litLen > uint64(tplMaxDictBytes-totalDictBytes) {
				return nil, tplErrInvalid
			}
			rem = rem[m:]
			lits[j] = rem[:litLen]
			rem = rem[litLen:]
			totalDictBytes += int(litLen)
			baseLitLen += int(litLen)
		}
		var slots []tplSlotDec
		if ns > 0 {
			slots = make([]tplSlotDec, ns)
		}
		templates[t] = tplDefDec{lits: lits, slots: slots, baseLitLen: baseLitLen}
	}

	// Decode template IDs.
	var codes [maxBlockRows]uint8
	var tplCount [tplMaxTemplates]uint16
	fallbackCount := 0
	numCodes := nt
	if hasFallback {
		numCodes++
	}
	if numCodes == 1 {
		tplCount[0] = uint16(rows)
	} else {
		width := bits.Len8(uint8(numCodes - 1))
		codeBytes := (width*rows + 7) / 8
		if len(rem) < codeBytes {
			return nil, tplErrInvalid
		}
		if err := tplUnpackByteCodes(codes[:rows], rem[:codeBytes], width, rows, numCodes); err != nil {
			return nil, err
		}
		rem = rem[codeBytes:]
	}
	if numCodes > 1 {
		if hasFallback {
			for i := range rows {
				c := codes[i]
				if c == 0 {
					fallbackCount++
				} else {
					tplCount[c-1]++
				}
			}
		} else {
			for i := range rows {
				tplCount[codes[i]]++
			}
		}
	}
	if hasFallback && fallbackCount == 0 {
		return nil, tplErrInvalid
	}
	for t := range nt {
		if tplCount[t] == 0 {
			return nil, tplErrInvalid
		}
	}

	minOutBytes := rows * 2
	estOutBytes := rows * 2

	// Read fallback stream.
	var fallbacks [][]byte
	if hasFallback {
		fallbacks = make([][]byte, fallbackCount)
		for f := range fallbackCount {
			l, m := binary.Uvarint(rem)
			if m <= 0 || l > uint64(len(rem)-m) {
				return nil, tplErrInvalid
			}
			rem = rem[m:]
			fallbacks[f] = rem[:l]
			rem = rem[l:]
			add := int(l) + tplUvarintLen(l) - 1
			if add > limit-minOutBytes {
				return nil, tplErrTooLarge
			}
			minOutBytes += add
			estOutBytes += add
		}
	}

	// Account for template literal lengths before parsing slots.
	for t := range nt {
		cnt := int(tplCount[t])
		litAdd := cnt * (templates[t].baseLitLen + tplUvarintLen(uint64(templates[t].baseLitLen)) - 1)
		if litAdd > limit-minOutBytes {
			return nil, tplErrTooLarge
		}
		minOutBytes += litAdd
		estOutBytes += litAdd
	}

	// Parse and validate slot streams.
	for t := range nt {
		cnt := int(tplCount[t])
		tpl := &templates[t]
		for s := range tpl.slots {
			if len(rem) == 0 {
				return nil, tplErrInvalid
			}
			tag := rem[0]
			rem = rem[1:]
			kind := tag & 0x07
			fw := int(tag >> 3)
			slot := &tpl.slots[s]
			slot.kind = kind
			slot.fixedWidth = uint8(fw)

			switch kind {
			case tplSlotBitpack:
				if fw == 1 || fw > tplMaxFixedWidth {
					return nil, tplErrInvalid
				}
				lo, m := binary.Uvarint(rem)
				if m <= 0 {
					return nil, tplErrInvalid
				}
				rem = rem[m:]
				span, m := binary.Uvarint(rem)
				if m <= 0 || span == 0 || span > math.MaxUint64-lo {
					return nil, tplErrInvalid
				}
				rem = rem[m:]
				hi := lo + span
				if fw != 0 && hi > tplMaxForWidth[fw] {
					return nil, tplErrInvalid
				}
				width := bits.Len64(span)
				nbytes := (width*cnt + 7) / 8
				if len(rem) < nbytes {
					return nil, tplErrInvalid
				}
				buf := rem[:nbytes]
				rem = rem[nbytes:]
				if remBits := (width * cnt) & 7; remBits != 0 && buf[nbytes-1]>>uint(remBits) != 0 {
					return nil, tplErrInvalid
				}
				slot.width = uint8(width)
				slot.lo = lo
				slot.span = span
				if width == 64 {
					slot.mask = math.MaxUint64
				} else {
					slot.mask = (uint64(1) << width) - 1
				}
				slot.buf = buf
				minAdd := cnt * tplDigits(lo)
				maxAdd := cnt * tplDigits(hi)
				if fw != 0 {
					minAdd = cnt * fw
					maxAdd = cnt * fw
				}
				if minAdd > limit-minOutBytes {
					return nil, tplErrTooLarge
				}
				minOutBytes += minAdd
				estOutBytes += maxAdd

			case tplSlotDelta:
				if fw == 1 || fw > tplMaxFixedWidth {
					return nil, tplErrInvalid
				}
				lo, m := binary.Uvarint(rem)
				if m <= 0 {
					return nil, tplErrInvalid
				}
				rem = rem[m:]
				span, m := binary.Uvarint(rem)
				if m <= 0 || span == 0 || span > math.MaxUint64-lo {
					return nil, tplErrInvalid
				}
				rem = rem[m:]
				hi := lo + span
				if fw != 0 && hi > tplMaxForWidth[fw] {
					return nil, tplErrInvalid
				}
				vals := make([]uint64, cnt)
				prev := lo
				for j := range cnt {
					delta, m := binary.Uvarint(rem)
					if m <= 0 || delta > hi-prev {
						return nil, tplErrInvalid
					}
					rem = rem[m:]
					prev += delta
					vals[j] = prev
				}
				slot.deltaVals = vals
				minAdd := cnt * tplDigits(lo)
				maxAdd := cnt * tplDigits(hi)
				if fw != 0 {
					minAdd = cnt * fw
					maxAdd = cnt * fw
				}
				if minAdd > limit-minOutBytes {
					return nil, tplErrTooLarge
				}
				minOutBytes += minAdd
				estOutBytes += maxAdd

			case tplSlotRaw:
				if fw != 0 {
					return nil, tplErrInvalid
				}
				rawVals := make([][]byte, cnt)
				for j := range cnt {
					l, m := binary.Uvarint(rem)
					if m <= 0 || l > uint64(len(rem)-m) {
						return nil, tplErrInvalid
					}
					rem = rem[m:]
					rawVals[j] = rem[:l]
					rem = rem[l:]
					if int(l) > limit-minOutBytes {
						return nil, tplErrTooLarge
					}
					minOutBytes += int(l)
					estOutBytes += int(l)
				}
				slot.rawVals = rawVals

			case tplSlotDict:
				if fw != 0 {
					return nil, tplErrInvalid
				}
				k64, m := binary.Uvarint(rem)
				if m <= 0 || k64 < 2 || k64 > tplMaxSlotDict || k64 > uint64(cnt) {
					return nil, tplErrInvalid
				}
				rem = rem[m:]
				k := int(k64)
				dict := make([][]byte, k)
				minDLen := math.MaxInt
				maxDLen := 0
				dictTotal := 0
				for j := range k {
					l, m := binary.Uvarint(rem)
					if m <= 0 || l > uint64(len(rem)-m) {
						return nil, tplErrInvalid
					}
					if l > uint64(limit-dictTotal) {
						return nil, tplErrTooLarge
					}
					rem = rem[m:]
					dict[j] = rem[:l]
					rem = rem[l:]
					dictTotal += int(l)
					if int(l) < minDLen {
						minDLen = int(l)
					}
					if int(l) > maxDLen {
						maxDLen = int(l)
					}
				}
				width := bits.Len8(uint8(k - 1))
				nbytes := (width*cnt + 7) / 8
				if len(rem) < nbytes {
					return nil, tplErrInvalid
				}
				buf := rem[:nbytes]
				rem = rem[nbytes:]
				if remBits := (width * cnt) & 7; remBits != 0 && buf[nbytes-1]>>uint(remBits) != 0 {
					return nil, tplErrInvalid
				}
				slot.width = uint8(width)
				slot.mask = (uint64(1) << width) - 1
				slot.buf = buf
				slot.dict = dict
				if minDLen > 0 && cnt > (limit-minOutBytes)/minDLen {
					return nil, tplErrTooLarge
				}
				minOutBytes += cnt * minDLen
				if maxDLen > 0 && cnt <= (limit-estOutBytes)/maxDLen {
					estOutBytes += cnt * maxDLen
				} else {
					estOutBytes = limit
				}

			default:
				return nil, tplErrInvalid
			}
		}
	}

	if len(rem) != 0 {
		return nil, tplErrInvalid
	}

	// Prefer template codes when the predicate is unchanged by replacing
	// nonempty runs of decimal digits. The entire slot stream was checked
	// above. Do not use this projection for row output or grouping.
	if shapes != nil && shapes.collectShapes(templates, codes[:rows], fallbacks) {
		return nil, nil
	}

	// Bound initial allocation against expansion bombs from unvalidated slotDict estimates,
	// while sizing legitimate numeric/literal columns in a single allocation.
	initCap := estOutBytes
	if initCap > minOutBytes+(256<<10) {
		initCap = min(initCap, max(minOutBytes+(64<<10), len(raw)*16+(64<<10)))
	}
	initCap = min(limit, initCap)
	out := make([]byte, 0, initCap)

	var tplIdx [tplMaxTemplates]int
	fbIdx := 0
	for r := range rows {
		code := codes[r]
		if hasFallback && code == 0 {
			fb := fallbacks[fbIdx]
			fbIdx++
			need := 1 + tplUvarintLen(uint64(len(fb))) + len(fb)
			if need > limit-len(out) {
				return nil, tplErrTooLarge
			}
			out = append(out, 0)
			out = binary.AppendUvarint(out, uint64(len(fb)))
			out = append(out, fb...)
			continue
		}
		tid := int(code)
		if hasFallback {
			tid--
		}
		tpl := &templates[tid]
		occ := tplIdx[tid]
		tplIdx[tid] = occ + 1

		if 2+tpl.baseLitLen > limit-len(out) {
			return nil, tplErrTooLarge
		}
		hdrPos := len(out)
		out = append(out, 0, 0)
		out = append(out, tpl.lits[0]...)
		for s := range tpl.slots {
			slot := &tpl.slots[s]
			switch slot.kind {
			case tplSlotBitpack:
				off := tplReadBitpackAt(slot.buf, occ, int(slot.width), slot.mask)
				if off > slot.span {
					return nil, tplErrInvalid
				}
				val := slot.lo + off
				if slot.fixedWidth != 0 {
					out = tplAppendFixedWidth(out, val, int(slot.fixedWidth))
				} else {
					out = tplAppendUint(out, val)
				}
				if len(out) > limit {
					return nil, tplErrTooLarge
				}
			case tplSlotDelta:
				val := slot.deltaVals[occ]
				if slot.fixedWidth != 0 {
					out = tplAppendFixedWidth(out, val, int(slot.fixedWidth))
				} else {
					out = tplAppendUint(out, val)
				}
				if len(out) > limit {
					return nil, tplErrTooLarge
				}
			case tplSlotRaw:
				b := slot.rawVals[occ]
				if len(b) > limit-len(out) {
					return nil, tplErrTooLarge
				}
				out = append(out, b...)
			case tplSlotDict:
				dcode := int(tplReadBitpackAt(slot.buf, occ, int(slot.width), slot.mask))
				if dcode >= len(slot.dict) {
					return nil, tplErrInvalid
				}
				b := slot.dict[dcode]
				if len(b) > limit-len(out) {
					return nil, tplErrTooLarge
				}
				out = append(out, b...)
			}
			lit := tpl.lits[s+1]
			if len(lit) > limit-len(out) {
				return nil, tplErrTooLarge
			}
			out = append(out, lit...)
		}

		rowLen := len(out) - (hdrPos + 2)
		if rowLen < 128 {
			out[hdrPos+1] = byte(rowLen)
		} else {
			extra := tplUvarintLen(uint64(rowLen)) - 1
			if extra > limit-len(out) {
				return nil, tplErrTooLarge
			}
			var pad [binary.MaxVarintLen64]byte
			out = append(out, pad[:extra]...)
			copy(out[hdrPos+2+extra:], out[hdrPos+2:len(out)-extra])
			binary.PutUvarint(out[hdrPos+1:], uint64(rowLen))
		}
	}
	if len(out) > limit {
		return nil, tplErrTooLarge
	}
	return out, nil
}
