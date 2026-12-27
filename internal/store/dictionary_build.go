package store

import (
	"encoding/binary"
	"hash/crc32"
	"hash/maphash"
	"math/bits"
	"sync"
	"unicode"
	"unicode/utf8"
)

const (
	dictSlotsSize = 512
	dictSlotsMask = dictSlotsSize - 1
)

var (
	dictLongSeed = maphash.MakeSeed()
	dictHashSeed = maphash.String(dictLongSeed, "") | 1

	// dictLenMask masks the low n bytes of a little-endian uint64 for n in 0..8.
	dictLenMask = [9]uint64{
		0x0000_0000_0000_0000,
		0x0000_0000_0000_00FF,
		0x0000_0000_0000_FFFF,
		0x0000_0000_00FF_FFFF,
		0x0000_0000_FFFF_FFFF,
		0x0000_00FF_FFFF_FFFF,
		0x0000_FFFF_FFFF_FFFF,
		0x00FF_FFFF_FFFF_FFFF,
		0xFFFF_FFFF_FFFF_FFFF,
	}

	dictScratchPool = sync.Pool{New: func() any { return new(dictScratch) }}
)

// dictSlot caches up to 24 bytes of a value for exact comparisons
// without touching entries[] or colBuilder.data.
type dictSlot struct {
	w0   uint64 // bytes [0..min(8,len)) zero-extended
	w1   uint64 // bytes [len-8..len) when len > 8
	w2   uint64 // bytes [8..16) when len > 16
	meta uint64 // bits [0..7]=code, [8..23]=len, [24..39]=gen
}

type dictEntry struct {
	off uint32 // byte offset of value in colBuilder.data
	n   uint32 // byte length of value
}

type dictScratch struct {
	codes   [maxBlockRows]byte
	slots   [dictSlotsSize]dictSlot
	entries [256]dictEntry
	gen     uint16
}

// Only the last few bytes of a column require a partial load.
func readShortLE(b []byte) uint64 {
	var tmp [8]byte
	copy(tmp[:], b)
	return binary.LittleEndian.Uint64(tmp[:])
}

// The two words at the start and the final word have already matched.
func (e dictEntry) matchMiddle(raw []byte, start, size int) bool {
	a := int(e.off)
	return string(raw[a+16:a+size-8]) == string(raw[start+16:start+size-8])
}

// Slots use generations so rejecting a high-cardinality column rarely
// requires clearing the table. The scratch contains offsets, never references
// to the input. A reused slot is valid only for its own generation.
func (s *dictScratch) advance() uint64 {
	s.gen++
	if s.gen == 0 {
		clear(s.slots[:])
		s.gen = 1
	}
	return uint64(s.gen) << 24
}

// dictionary operates on the trusted skip and value lengths emitted by
// colBuilder. The reader independently validates the persisted table and codes.
func (c *colBuilder) dictionary(rows int) (data, filter []byte, items uint8, dictBytes uint32) {
	return c.dictionaryWith(rows, nil, nil)
}

func (c *colBuilder) dictionaryWith(rows int, sources []dictionarySource, out *column) (data, filter []byte, items uint8, dictBytes uint32) {
	if c.count < 32 || c.count*4 < rows {
		return
	}
	maxItems := min(255, c.count/4)
	raw := c.data
	rawLen := len(raw)

	s := dictScratchPool.Get().(*dictScratch)
	defer dictScratchPool.Put(s)

	genPrefix := s.advance()

	dense := c.count == rows && c.last == rows
	var codes []byte
	if rows <= maxBlockRows {
		codes = s.codes[:rows]
		if !dense {
			clear(codes)
		}
	} else {
		codes = make([]byte, rows)
	}

	slots := &s.slots
	entries := &s.entries
	seed := dictHashSeed

	count := 0
	tableLen := 0
	pos := 0
	row := -1

	const fibMul = 0x9e3779b97f4a7c15
	const genMask = uint64(0xFFFF) << 24
	const genLenMask = uint64(0xFFFF_FFFF) << 8

	for pos < rawLen {
		if dense {
			row++
			pos++ // dense builder guarantees a single 0x00 skip byte per row
		} else {
			b := raw[pos]
			if b < 0x80 {
				row += int(b) + 1
				pos++
			} else {
				delta, dn := binary.Uvarint(raw[pos:])
				row += int(delta) + 1
				pos += dn
			}
		}

		var size, sn int
		b := raw[pos]
		if b < 0x80 {
			size = int(b)
			sn = 1
			pos++
		} else {
			u, un := binary.Uvarint(raw[pos:])
			size = int(u)
			sn = un
			pos += un
		}

		// The length field has 16 bits. Reject oversize values before a
		// lookup so their length can never overlap the generation bits.
		if size > maxDictionaryBytes {
			return nil, nil, 0, 0
		}
		valStart := pos
		pos += size

		// The table has at most 255 entries in 512 slots. The hash chooses
		// a starting slot only. Short values fit in up to three words,
		// deliberately overlapping at nonmultiples of eight.
		var w0, w1, w2, h uint64
		if size <= 8 {
			if valStart+8 <= rawLen {
				w0 = binary.LittleEndian.Uint64(raw[valStart:]) & dictLenMask[size]
			} else {
				w0 = readShortLE(raw[valStart:pos])
			}
			x := w0 ^ seed ^ uint64(size)
			h = (x ^ (x >> 32)) * fibMul
		} else if size <= 16 {
			v := raw[valStart:pos]
			w0 = binary.LittleEndian.Uint64(v[0:])
			w1 = binary.LittleEndian.Uint64(v[size-8:])
			x := (w0 ^ seed) * fibMul
			x ^= w1 ^ uint64(size)
			h = (x ^ (x >> 32)) * fibMul
		} else if size <= 24 {
			v := raw[valStart:pos]
			w0 = binary.LittleEndian.Uint64(v[0:])
			w2 = binary.LittleEndian.Uint64(v[8:])
			w1 = binary.LittleEndian.Uint64(v[size-8:])
			x := ((w0 ^ seed) * fibMul) ^ w2
			x = (x * fibMul) ^ w1 ^ uint64(size)
			h = (x ^ (x >> 32)) * fibMul
		} else {
			v := raw[valStart:pos]
			w0 = binary.LittleEndian.Uint64(v[0:])
			w2 = binary.LittleEndian.Uint64(v[8:])
			w1 = binary.LittleEndian.Uint64(v[size-8:])
			h = maphash.Bytes(dictLongSeed, v)
		}

		idx := uint32(h>>55) & dictSlotsMask
		wantMeta := genPrefix | (uint64(size) << 8)
		var code byte
		for {
			sl := &slots[idx]
			m := sl.meta
			if m&genLenMask == wantMeta && sl.w0 == w0 {
				if (size <= 8 || sl.w1 == w1) &&
					(size <= 16 || sl.w2 == w2) &&
					(size <= 24 || entries[byte(m)].matchMiddle(raw, valStart, size)) {
					code = byte(m)
					break
				}
			}
			if m&genMask != genPrefix {
				// Miss: insert new dictionary item.
				if count >= maxItems || tableLen+sn+size > maxDictionaryBytes {
					return nil, nil, 0, 0
				}
				count++
				code = byte(count)
				tableLen += sn + size
				// Monotonic lower bound: tableLen and width only increase.
				if (tableLen+(bits.Len8(code)*rows+7)/8)*2 > rawLen {
					return nil, nil, 0, 0
				}
				entries[code] = dictEntry{
					off: uint32(valStart),
					n:   uint32(size),
				}
				*sl = dictSlot{
					w0:   w0,
					w1:   w1,
					w2:   w2,
					meta: wantMeta | uint64(code),
				}
				break
			}
			idx = (idx + 1) & dictSlotsMask
		}
		codes[row] = code
	}

	width := bits.Len8(uint8(count))
	codeBytes := (width*rows + 7) / 8
	if (tableLen+codeBytes)*2 > rawLen {
		return nil, nil, 0, 0
	}

	var mapping [255]byte
	var checksum uint32
	mapped := false
	for i := range sources {
		src := &sources[i]
		if src.project(mapping[:], codes, count, width) {
			out.codec, out.sourceLabel = indexMapped, src.label
			checksum = crc32.Checksum(codes, crcTable)
			codes = mapping[:src.column.DictItems]
			codeBytes = (width*len(codes)+7)/8 + 4
			mapped = true
			break
		}
	}
	data = make([]byte, tableLen+codeBytes)
	off := 0
	for i := 1; i <= count; i++ {
		e := entries[i]
		if e.n < 0x80 {
			data[off] = byte(e.n)
			off++
		} else {
			off += binary.PutUvarint(data[off:], uint64(e.n))
		}
		off += copy(data[off:], raw[e.off:e.off+e.n])
	}
	if mapped {
		packCodes(data[tableLen:len(data)-4], codes, width)
		binary.LittleEndian.PutUint32(data[len(data)-4:], checksum)
	} else {
		packCodes(data[tableLen:], codes, width)
	}

	// The filter indexes each distinct value once, regardless of how many
	// rows reference it. The physical column size stays small for tiny enums.
	filter = make([]byte, max(8, count*4))
	nbits := uint32(8 * len(filter))
	for i := 1; i <= count; i++ {
		e := entries[i]
		dictAddFilterValueBytes(filter, nbits, raw[e.off:e.off+e.n])
	}
	return data, filter, uint8(count), uint32(tableLen)
}

func dictBloomFinish(x uint64) uint64 {
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	return x
}

func dictBloomAddBits(bits []byte, nbits uint32, x uint64) {
	step := uint32(x>>32) | 1
	h := uint32(x)
	j0 := h % nbits
	bits[j0>>3] |= 1 << (j0 & 7)
	j1 := (h + step) % nbits
	bits[j1>>3] |= 1 << (j1 & 7)
	j2 := (h + 2*step) % nbits
	bits[j2>>3] |= 1 << (j2 & 7)
	j3 := (h + 3*step) % nbits
	bits[j3>>3] |= 1 << (j3 & 7)
}

// dictAddFilterValueBytes computes full-value and word-token Bloom hashes in a
// single pass over value, setting the exact same bits as addFilterValue.
func dictAddFilterValueBytes(bits []byte, nbits uint32, value []byte) {
	if len(bits) == 0 {
		return
	}
	const (
		fnvOffset  = 14695981039346656037
		fnvPrime   = 1099511628211
		wordOffset = fnvOffset ^ 0x9e3779b97f4a7c15
	)
	fullH := uint64(fnvOffset)
	tokH := uint64(wordOffset)
	inTok := false

	for i := 0; i < len(value); {
		b := value[i]
		if b < utf8.RuneSelf {
			fullH = (fullH ^ uint64(b)) * fnvPrime
			if charClass[b] == 1 {
				tokH = (tokH ^ uint64(b)) * fnvPrime
				inTok = true
			} else if inTok {
				dictBloomAddBits(bits, nbits, dictBloomFinish(tokH))
				tokH = wordOffset
				inTok = false
			}
			i++
		} else {
			r, sz := utf8.DecodeRune(value[i:])
			isWord := unicode.IsLetter(r) || unicode.IsDigit(r)
			if isWord {
				for k := range sz {
					bb := uint64(value[i+k])
					fullH = (fullH ^ bb) * fnvPrime
					tokH = (tokH ^ bb) * fnvPrime
				}
				inTok = true
			} else {
				for k := range sz {
					fullH = (fullH ^ uint64(value[i+k])) * fnvPrime
				}
				if inTok {
					dictBloomAddBits(bits, nbits, dictBloomFinish(tokH))
					tokH = wordOffset
					inTok = false
				}
			}
			i += sz
		}
	}
	dictBloomAddBits(bits, nbits, dictBloomFinish(fullH))
	if inTok {
		dictBloomAddBits(bits, nbits, dictBloomFinish(tokH))
	}
}
