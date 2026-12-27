package store

import (
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
)

// Fixed-width canonical hexadecimal and standard 36-character UUID column codec.
//
// Wire format (before optional outer zstd):
//
//	byte 0: version (bits 0..3 = 1) | flags:
//	        bit 4: uppercase hex letters ('A'-'F') instead of lowercase ('a'-'f')
//	        bit 5: 36-character canonical UUID (requires byteLen == 16)
//	        bit 6: raw-all fast path (no segment table; payload is rows*byteLen)
//	        bit 7: reserved (must be 0)
//	byte 1: byteLen (decoded bytes per row, 4..255)
//
// If raw-all is clear:
//
//	byte 2: segCount (1..byteLen)
//	followed by segCount contiguous segments covering [0..byteLen):
//	  segTag (1B): bits 0..2 = kind (0..6), bit 3 = little-endian (kinds 2..6 only), bits 4..7 = 0
//	  segLen (1B): 1..byteLen (1..8 for kinds 2..6)
//	  payload:
//	    0 (const):   segLen raw bytes
//	    1 (raw):     rows * segLen raw bytes
//	    2 (stride):  base[segLen] + stride[segLen] (LE unsigned integers, mod 2^(8*segLen))
//	    3 (deltaBP): base[segLen] + minDelta[segLen] + width[1] + packed[ceil(width*(rows-1)/8)]
//	    4 (deltaUV): base[segLen] + varintByteLen(uvarint) + (rows-1) unsigned uvarint deltas
//	    5 (deltaZZ): base[segLen] + varintByteLen(uvarint) + (rows-1) zigzag signed uvarint deltas
//	    6 (rangeBP): lo[segLen] + width[1] + packed[ceil(width*rows/8)]
const (
	hexFormatVersion = 1

	hexFlagUpper    = 1 << 4
	hexFlagUUID     = 1 << 5
	hexFlagRawAll   = 1 << 6
	hexFlagReserved = 1 << 7

	hexSegConst   = 0
	hexSegRaw     = 1
	hexSegStride  = 2
	hexSegDeltaBP = 3
	hexSegDeltaUV = 4
	hexSegDeltaZZ = 5
	hexSegRangeBP = 6
	hexSegFlagLE  = 1 << 3

	hexLutLower   = 0x10
	hexLutUpper   = 0x20
	hexLutMixed   = hexLutLower | hexLutUpper
	hexLutInvalid = 0x80

	minHexRows  = 16
	minHexBytes = 4
	maxHexBytes = 255
	minHexChars = minHexBytes * 2
	maxHexChars = maxHexBytes * 2
)

var (
	hexDecLut   [256]byte
	hexEncLower [256][2]byte
	hexEncUpper [256][2]byte
	uuidByteOff = [16]int{0, 2, 4, 6, 9, 11, 14, 16, 19, 21, 24, 26, 28, 30, 32, 34}
)

func init() {
	for i := range hexDecLut {
		hexDecLut[i] = hexLutInvalid
	}
	for c := byte('0'); c <= '9'; c++ {
		hexDecLut[c] = c - '0'
	}
	for c := byte('a'); c <= 'f'; c++ {
		hexDecLut[c] = hexLutLower | (c - 'a' + 10)
	}
	for c := byte('A'); c <= 'F'; c++ {
		hexDecLut[c] = hexLutUpper | (c - 'A' + 10)
	}
	const lowerDigits = "0123456789abcdef"
	const upperDigits = "0123456789ABCDEF"
	for i := range 256 {
		hexEncLower[i] = [2]byte{lowerDigits[i>>4], lowerDigits[i&0x0f]}
		hexEncUpper[i] = [2]byte{upperDigits[i>>4], upperDigits[i&0x0f]}
	}
}

func decodeHexRow(dst, src []byte) byte {
	var flags byte
	n := len(dst)
	if n == 16 {
		_ = dst[15]
		_ = src[31]
		for i := range 16 {
			a := hexDecLut[src[2*i]]
			b := hexDecLut[src[2*i+1]]
			flags |= a | b
			dst[i] = (a << 4) | (b & 0x0f)
		}
		return flags
	}
	if n == 8 {
		_ = dst[7]
		_ = src[15]
		for i := range 8 {
			a := hexDecLut[src[2*i]]
			b := hexDecLut[src[2*i+1]]
			flags |= a | b
			dst[i] = (a << 4) | (b & 0x0f)
		}
		return flags
	}
	for i := range n {
		a := hexDecLut[src[2*i]]
		b := hexDecLut[src[2*i+1]]
		flags |= a | b
		dst[i] = (a << 4) | (b & 0x0f)
	}
	return flags
}

func decodeUUIDRow(dst, src []byte) byte {
	_ = dst[15]
	_ = src[35]
	if (src[8]^'-')|(src[13]^'-')|(src[18]^'-')|(src[23]^'-') != 0 {
		return hexLutInvalid
	}
	a0, b0 := hexDecLut[src[0]], hexDecLut[src[1]]
	a1, b1 := hexDecLut[src[2]], hexDecLut[src[3]]
	a2, b2 := hexDecLut[src[4]], hexDecLut[src[5]]
	a3, b3 := hexDecLut[src[6]], hexDecLut[src[7]]
	a4, b4 := hexDecLut[src[9]], hexDecLut[src[10]]
	a5, b5 := hexDecLut[src[11]], hexDecLut[src[12]]
	a6, b6 := hexDecLut[src[14]], hexDecLut[src[15]]
	a7, b7 := hexDecLut[src[16]], hexDecLut[src[17]]
	a8, b8 := hexDecLut[src[19]], hexDecLut[src[20]]
	a9, b9 := hexDecLut[src[21]], hexDecLut[src[22]]
	a10, b10 := hexDecLut[src[24]], hexDecLut[src[25]]
	a11, b11 := hexDecLut[src[26]], hexDecLut[src[27]]
	a12, b12 := hexDecLut[src[28]], hexDecLut[src[29]]
	a13, b13 := hexDecLut[src[30]], hexDecLut[src[31]]
	a14, b14 := hexDecLut[src[32]], hexDecLut[src[33]]
	a15, b15 := hexDecLut[src[34]], hexDecLut[src[35]]

	dst[0] = (a0 << 4) | (b0 & 0x0f)
	dst[1] = (a1 << 4) | (b1 & 0x0f)
	dst[2] = (a2 << 4) | (b2 & 0x0f)
	dst[3] = (a3 << 4) | (b3 & 0x0f)
	dst[4] = (a4 << 4) | (b4 & 0x0f)
	dst[5] = (a5 << 4) | (b5 & 0x0f)
	dst[6] = (a6 << 4) | (b6 & 0x0f)
	dst[7] = (a7 << 4) | (b7 & 0x0f)
	dst[8] = (a8 << 4) | (b8 & 0x0f)
	dst[9] = (a9 << 4) | (b9 & 0x0f)
	dst[10] = (a10 << 4) | (b10 & 0x0f)
	dst[11] = (a11 << 4) | (b11 & 0x0f)
	dst[12] = (a12 << 4) | (b12 & 0x0f)
	dst[13] = (a13 << 4) | (b13 & 0x0f)
	dst[14] = (a14 << 4) | (b14 & 0x0f)
	dst[15] = (a15 << 4) | (b15 & 0x0f)

	return a0 | b0 | a1 | b1 | a2 | b2 | a3 | b3 |
		a4 | b4 | a5 | b5 | a6 | b6 | a7 | b7 |
		a8 | b8 | a9 | b9 | a10 | b10 | a11 | b11 |
		a12 | b12 | a13 | b13 | a14 | b14 | a15 | b15
}

func (c *colBuilder) hexValues(rows int) []byte {
	return c.encodeHex(rows, nil)
}

func (c *colBuilder) encodeHex(rows int, summary **hexRange) []byte {
	if c.count != rows || c.last != rows || rows < minHexRows || rows > maxBlockRows {
		return nil
	}
	data := c.data
	if len(data) < 2 || data[0] != 0 {
		return nil
	}
	firstLen, lenBytes := binary.Uvarint(data[1:])
	if lenBytes <= 0 || lenBytes > 2 {
		return nil
	}
	strLen := int(firstLen)
	if strLen < minHexChars || strLen > maxHexChars || (strLen&1 != 0) {
		return nil
	}
	prefixLen := 1 + lenBytes
	stride := prefixLen + strLen
	if len(data) != rows*stride {
		return nil
	}

	// Inspect row 0 before any heap allocation to reject non-hex columns in O(1).
	row0 := data[prefixLen : prefixLen+strLen]
	isUUID := false
	byteLen := strLen >> 1
	if strLen == 36 && row0[8] == '-' && row0[13] == '-' && row0[18] == '-' && row0[23] == '-' {
		isUUID = true
		byteLen = 16
	}

	var probe [maxHexBytes]byte
	var flags byte
	if isUUID {
		flags = decodeUUIDRow(probe[:16], row0)
	} else {
		flags = decodeHexRow(probe[:byteLen], row0)
	}
	if flags&hexLutInvalid != 0 || flags&hexLutMixed == hexLutMixed {
		return nil
	}

	// Quick zero-alloc spot check on row 1 and the last row before allocating.
	hdr1 := data[1]
	hdr2 := byte(0)
	if lenBytes == 2 {
		hdr2 = data[2]
	}
	for _, idx := range [2]int{1, rows - 1} {
		off := idx * stride
		if data[off] != 0 || data[off+1] != hdr1 || (lenBytes == 2 && data[off+2] != hdr2) {
			return nil
		}
		var spot [maxHexBytes]byte
		src := data[off+prefixLen : off+stride]
		if isUUID {
			flags |= decodeUUIDRow(spot[:16], src)
		} else {
			flags |= decodeHexRow(spot[:byteLen], src)
		}
		if flags&hexLutInvalid != 0 || flags&hexLutMixed == hexLutMixed {
			return nil
		}
	}

	// Reserve 2 leading bytes so the full-raw fast path returns without copying.
	rawBuf := make([]byte, 2+rows*byteLen)
	buf := rawBuf[2:]
	copy(buf[:byteLen], probe[:byteLen])

	var diffMask [maxHexBytes]byte
	baseRow := buf[:byteLen]
	switch {
	case isUUID:
		base0 := binary.LittleEndian.Uint64(baseRow[0:8])
		base1 := binary.LittleEndian.Uint64(baseRow[8:16])
		var d0, d1 uint64
		for i := 1; i < rows; i++ {
			off := i * stride
			if data[off] != 0 || data[off+1] != 36 {
				return nil
			}
			dst := buf[i*16 : i*16+16]
			flags |= decodeUUIDRow(dst, data[off+2:off+38])
			if flags&hexLutInvalid != 0 || flags&hexLutMixed == hexLutMixed {
				return nil
			}
			d0 |= binary.LittleEndian.Uint64(dst[0:8]) ^ base0
			d1 |= binary.LittleEndian.Uint64(dst[8:16]) ^ base1
		}
		binary.LittleEndian.PutUint64(diffMask[0:8], d0)
		binary.LittleEndian.PutUint64(diffMask[8:16], d1)
	case byteLen == 16:
		base0 := binary.LittleEndian.Uint64(baseRow[0:8])
		base1 := binary.LittleEndian.Uint64(baseRow[8:16])
		var d0, d1 uint64
		for i := 1; i < rows; i++ {
			off := i * stride
			if data[off] != 0 || data[off+1] != 32 {
				return nil
			}
			dst := buf[i*16 : i*16+16]
			flags |= decodeHexRow(dst, data[off+2:off+34])
			if flags&hexLutInvalid != 0 || flags&hexLutMixed == hexLutMixed {
				return nil
			}
			d0 |= binary.LittleEndian.Uint64(dst[0:8]) ^ base0
			d1 |= binary.LittleEndian.Uint64(dst[8:16]) ^ base1
		}
		binary.LittleEndian.PutUint64(diffMask[0:8], d0)
		binary.LittleEndian.PutUint64(diffMask[8:16], d1)
	case byteLen == 8:
		base0 := binary.LittleEndian.Uint64(baseRow[0:8])
		var d0 uint64
		for i := 1; i < rows; i++ {
			off := i * stride
			if data[off] != 0 || data[off+1] != 16 {
				return nil
			}
			dst := buf[i*8 : i*8+8]
			flags |= decodeHexRow(dst, data[off+2:off+18])
			if flags&hexLutInvalid != 0 || flags&hexLutMixed == hexLutMixed {
				return nil
			}
			d0 |= binary.LittleEndian.Uint64(dst[0:8]) ^ base0
		}
		binary.LittleEndian.PutUint64(diffMask[0:8], d0)
	default:
		for i := 1; i < rows; i++ {
			off := i * stride
			if data[off] != 0 || data[off+1] != hdr1 || (lenBytes == 2 && data[off+2] != hdr2) {
				return nil
			}
			dst := buf[i*byteLen : (i+1)*byteLen]
			flags |= decodeHexRow(dst, data[off+prefixLen:off+stride])
			if flags&hexLutInvalid != 0 || flags&hexLutMixed == hexLutMixed {
				return nil
			}
			j := 0
			for ; j+8 <= byteLen; j += 8 {
				d := binary.LittleEndian.Uint64(dst[j:j+8]) ^ binary.LittleEndian.Uint64(baseRow[j:j+8])
				prev := binary.LittleEndian.Uint64(diffMask[j : j+8])
				binary.LittleEndian.PutUint64(diffMask[j:j+8], prev|d)
			}
			for ; j < byteLen; j++ {
				diffMask[j] |= dst[j] ^ baseRow[j]
			}
		}
	}

	header0 := byte(hexFormatVersion)
	if flags&hexLutUpper != 0 {
		header0 |= hexFlagUpper
	}
	if isUUID {
		header0 |= hexFlagUUID
	}

	// Partition [0..byteLen) into constant and varying runs, then analyze varying runs.
	var plansBuf [32]hexSegPlan
	plans := plansBuf[:0]
	for pos := 0; pos < byteLen; {
		if diffMask[pos] == 0 {
			start := pos
			for pos < byteLen && diffMask[pos] == 0 {
				pos++
			}
			n := pos - start
			plans = append(plans, hexSegPlan{
				kind:     hexSegConst,
				colStart: start,
				segLen:   n,
				estSize:  2 + n,
			})
		} else {
			start := pos
			for pos < byteLen && diffMask[pos] != 0 {
				pos++
			}
			plans = planVaryingRun(buf, rows, byteLen, start, pos, plans)
		}
	}

	// Coalesce adjacent raw segments.
	merged := plans[:0]
	for _, p := range plans {
		if p.kind == hexSegRaw && len(merged) > 0 && merged[len(merged)-1].kind == hexSegRaw {
			last := &merged[len(merged)-1]
			last.segLen += p.segLen
			last.estSize = 2 + rows*last.segLen
			continue
		}
		merged = append(merged, p)
	}
	plans = merged

	segTotal := 3
	for _, p := range plans {
		segTotal += p.estSize
	}

	// Fast path: full raw column (or segmented plan does not beat raw-all).
	rawAllSize := len(rawBuf)
	if (len(plans) == 1 && plans[0].kind == hexSegRaw) || segTotal >= rawAllSize {
		if rawAllSize >= len(c.data) {
			return nil
		}
		rawBuf[0] = header0 | hexFlagRawAll
		rawBuf[1] = byte(byteLen)
		return rawBuf
	}
	if segTotal >= len(c.data) {
		return nil
	}

	out := encodeHexSegmented(buf, rows, byteLen, header0, plans, segTotal)
	if len(out) >= len(c.data) {
		return nil
	}
	if summary != nil && !isUUID {
		*summary = selectHexRange(buf, byteLen, plans)
	}
	return out
}

type hexSegPlan struct {
	kind        uint8
	le          bool
	colStart    int
	segLen      int
	base        uint64
	strideOrMin uint64
	width       uint8
	varintBytes int
	estSize     int
}

func segMask(segLen int) uint64 {
	if segLen == 8 {
		return math.MaxUint64
	}
	return (uint64(1) << (8 * segLen)) - 1
}

func maxVarintLenForSeg(segLen int) int {
	return (8*segLen + 6) / 7
}

func uvarintLen(x uint64) int {
	if x < 0x80 {
		return 1
	}
	if x < 1<<14 {
		return 2
	}
	return (bits.Len64(x) + 6) / 7
}

func readUintBE(b []byte, l int) uint64 {
	switch l {
	case 8:
		return binary.BigEndian.Uint64(b)
	case 4:
		return uint64(binary.BigEndian.Uint32(b))
	case 2:
		return uint64(binary.BigEndian.Uint16(b))
	case 1:
		return uint64(b[0])
	case 6:
		return uint64(binary.BigEndian.Uint16(b))<<32 | uint64(binary.BigEndian.Uint32(b[2:]))
	case 3:
		return uint64(b[0])<<16 | uint64(b[1])<<8 | uint64(b[2])
	case 5:
		return uint64(b[0])<<32 | uint64(binary.BigEndian.Uint32(b[1:]))
	case 7:
		return uint64(b[0])<<48 | uint64(binary.BigEndian.Uint16(b[1:]))<<32 | uint64(binary.BigEndian.Uint32(b[3:]))
	default:
		return 0
	}
}

func readUintLE(b []byte, l int) uint64 {
	switch l {
	case 8:
		return binary.LittleEndian.Uint64(b)
	case 4:
		return uint64(binary.LittleEndian.Uint32(b))
	case 2:
		return uint64(binary.LittleEndian.Uint16(b))
	case 1:
		return uint64(b[0])
	case 6:
		return uint64(binary.LittleEndian.Uint32(b)) | uint64(binary.LittleEndian.Uint16(b[4:]))<<32
	case 3:
		return uint64(b[0]) | uint64(b[1])<<8 | uint64(b[2])<<16
	case 5:
		return uint64(binary.LittleEndian.Uint32(b)) | uint64(b[4])<<32
	case 7:
		return uint64(binary.LittleEndian.Uint32(b)) | uint64(binary.LittleEndian.Uint16(b[4:]))<<32 | uint64(b[6])<<48
	default:
		return 0
	}
}

func readUint(b []byte, l int, le bool) uint64 {
	if le {
		return readUintLE(b, l)
	}
	return readUintBE(b, l)
}

func appendUintLE(dst []byte, v uint64, l int) []byte {
	var tmp [8]byte
	binary.LittleEndian.PutUint64(tmp[:], v)
	return append(dst, tmp[:l]...)
}

func zigzagEncode(prev, cur uint64, segLen int) uint64 {
	shift := uint(64 - 8*segLen)
	diff := int64((cur-prev)<<shift) >> shift
	return uint64((diff << 1) ^ (diff >> 63))
}

func zigzagDecode(u uint64) uint64 {
	return (u >> 1) ^ -(u & 1)
}

// quickProbeInt inspects a small sample of rows to reject random or non-improving
// segments in O(1) without scanning the full block.
func quickProbeInt(buf []byte, rows, byteLen, colStart, segLen int, le bool, minSavings int) bool {
	maxAllowedBytes := rows*segLen - minSavings
	if 2+2*segLen > maxAllowedBytes {
		return false
	}
	mask := segMask(segLen)
	fullBits := 8 * segLen
	maxBits := min(fullBits-2, (maxAllowedBytes*8)/rows)
	if maxBits < 0 {
		return false
	}

	readAt := func(r int) uint64 {
		off := r*byteLen + colStart
		return readUint(buf[off:off+segLen], segLen, le)
	}

	lo := readAt(0)
	hi := lo
	minD := uint64(math.MaxUint64)
	var maxD, maxZZ uint64
	smallSteps := 0
	sameSteps := 0
	totalSteps := 0

	sampleSpan := func(start, end int) {
		prev := readAt(start)
		lo = min(lo, prev)
		hi = max(hi, prev)
		var prevD uint64
		hasPrevD := false
		for r := start + 1; r < end; r++ {
			cur := readAt(r)
			lo = min(lo, cur)
			hi = max(hi, cur)
			d := (cur - prev) & mask
			minD = min(minD, d)
			maxD = max(maxD, d)
			zz := zigzagEncode(prev, cur, segLen)
			maxZZ = max(maxZZ, zz)
			if d < 128 || zz < 128 {
				smallSteps++
			}
			if hasPrevD && d == prevD {
				sameSteps++
			}
			prevD = d
			hasPrevD = true
			prev = cur
			totalSteps++
		}
	}

	if rows <= 20 {
		sampleSpan(0, rows)
	} else {
		sampleSpan(0, 8)
		mid := rows / 2
		sampleSpan(mid, mid+8)
		last := readAt(rows - 1)
		lo = min(lo, last)
		hi = max(hi, last)
	}

	if bits.Len64(hi-lo) <= maxBits {
		return true
	}
	if bits.Len64(maxD-minD) <= maxBits {
		return true
	}
	if bits.Len64(maxZZ) <= maxBits {
		return true
	}
	// Uvarint/zigzag deltas require at least rows-1 bytes plus segment overhead.
	if rows+segLen+2 <= maxAllowedBytes {
		if segLen >= 2 && smallSteps*2 >= totalSteps {
			return true
		}
		if sameSteps*2 >= totalSteps {
			return true
		}
	}
	return false
}

func evalIntEndian(buf []byte, rows, byteLen, colStart, segLen int, le bool, minSavings int) (hexSegPlan, bool) {
	if !quickProbeInt(buf, rows, byteLen, colStart, segLen, le, minSavings) {
		return hexSegPlan{}, false
	}
	mask := segMask(segLen)
	fullBits := 8 * segLen

	prev := readUint(buf[colStart:colStart+segLen], segLen, le)
	base := prev
	lo, hi := prev, prev
	minD, maxD := uint64(math.MaxUint64), uint64(0)
	uvBytes := 0
	zzBytes := 0

	off := byteLen + colStart
	for i := 1; i < rows; i++ {
		cur := readUint(buf[off:off+segLen], segLen, le)
		off += byteLen
		lo = min(lo, cur)
		hi = max(hi, cur)
		d := (cur - prev) & mask
		minD = min(minD, d)
		maxD = max(maxD, d)
		uvBytes += uvarintLen(d)
		zzBytes += uvarintLen(zigzagEncode(prev, cur, segLen))
		prev = cur
	}

	rawSegBytes := rows * segLen

	// 1. Constant stride (0 bytes/row payload).
	if minD == maxD {
		est := 2 + 2*segLen
		if rawSegBytes-est >= minSavings {
			return hexSegPlan{
				kind:        hexSegStride,
				le:          le,
				colStart:    colStart,
				segLen:      segLen,
				base:        base,
				strideOrMin: minD,
				estSize:     est,
			}, true
		}
		return hexSegPlan{}, false
	}

	best := hexSegPlan{estSize: math.MaxInt}

	// 2. Range bitpack.
	if w := bits.Len64(hi - lo); w >= 1 && w < fullBits {
		est := 2 + segLen + 1 + (w*rows+7)/8
		if est < best.estSize {
			best = hexSegPlan{
				kind:     hexSegRangeBP,
				le:       le,
				colStart: colStart,
				segLen:   segLen,
				base:     lo,
				width:    uint8(w),
				estSize:  est,
			}
		}
	}

	// 3. Shifted delta bitpack.
	if w := bits.Len64(maxD - minD); w >= 1 && w < fullBits {
		est := 2 + 2*segLen + 1 + (w*(rows-1)+7)/8
		if est < best.estSize {
			best = hexSegPlan{
				kind:        hexSegDeltaBP,
				le:          le,
				colStart:    colStart,
				segLen:      segLen,
				base:        base,
				strideOrMin: minD,
				width:       uint8(w),
				estSize:     est,
			}
		}
	}

	// 4. Unsigned uvarint deltas.
	if est := 2 + segLen + uvarintLen(uint64(uvBytes)) + uvBytes; est < best.estSize {
		best = hexSegPlan{
			kind:        hexSegDeltaUV,
			le:          le,
			colStart:    colStart,
			segLen:      segLen,
			base:        base,
			varintBytes: uvBytes,
			estSize:     est,
		}
	}

	// 5. Zigzag signed uvarint deltas.
	if est := 2 + segLen + uvarintLen(uint64(zzBytes)) + zzBytes; est < best.estSize {
		best = hexSegPlan{
			kind:        hexSegDeltaZZ,
			le:          le,
			colStart:    colStart,
			segLen:      segLen,
			base:        base,
			varintBytes: zzBytes,
			estSize:     est,
		}
	}

	if best.estSize == math.MaxInt || rawSegBytes-best.estSize < minSavings {
		return hexSegPlan{}, false
	}
	return best, true
}

func baseMinSavings(rows, segLen int) int {
	if segLen == 1 {
		return max(rows*3/4, 16)
	}
	return max(rows/2, 16)
}

func evalIntSegment(buf []byte, rows, byteLen, colStart, segLen, bestSavings int) (hexSegPlan, bool) {
	need := max(baseMinSavings(rows, segLen), bestSavings+1)
	if rows*segLen-need < 2+2*segLen {
		return hexSegPlan{}, false
	}
	best, ok := evalIntEndian(buf, rows, byteLen, colStart, segLen, false, need)
	if ok {
		if best.kind == hexSegStride {
			return best, true
		}
		need = rows*segLen - best.estSize + 1
	}
	if segLen >= 2 {
		if lePlan, leOK := evalIntEndian(buf, rows, byteLen, colStart, segLen, true, need); leOK {
			return lePlan, true
		}
	}
	return best, ok
}

func planVaryingRun(buf []byte, rows, byteLen, a, b int, out []hexSegPlan) []hexSegPlan {
	for a < b {
		v := b - a
		if v <= 8 {
			whole, wholeOK := evalIntSegment(buf, rows, byteLen, a, v, 0)
			if wholeOK && (whole.kind == hexSegStride || whole.estSize <= rows+20) {
				return append(out, whole)
			}
			bestWholeSavings := 0
			if wholeOK {
				bestWholeSavings = rows*v - whole.estSize
			}
			bestPre, preSavings := bestPrefixPlan(buf, rows, byteLen, a, v-1, bestWholeSavings)
			bestSuf, sufSavings := bestSuffixPlan(buf, rows, byteLen, b, v-1, max(bestWholeSavings, preSavings))

			if preSavings > bestWholeSavings && preSavings >= sufSavings {
				out = append(out, bestPre)
				a += bestPre.segLen
				continue
			}
			if sufSavings > bestWholeSavings {
				out = planVaryingRun(buf, rows, byteLen, a, b-bestSuf.segLen, out)
				return append(out, bestSuf)
			}
			if wholeOK {
				return append(out, whole)
			}
			return append(out, hexSegPlan{
				kind:     hexSegRaw,
				colStart: a,
				segLen:   v,
				estSize:  2 + rows*v,
			})
		}

		// v > 8: look for a compressible prefix (length 1..8) or suffix (length 1..8).
		bestPre, preSavings := bestPrefixPlan(buf, rows, byteLen, a, 8, 0)
		if preSavings > 0 {
			out = append(out, bestPre)
			a += bestPre.segLen
			continue
		}
		bestSuf, sufSavings := bestSuffixPlan(buf, rows, byteLen, b, 8, 0)
		if sufSavings > 0 {
			out = planVaryingRun(buf, rows, byteLen, a, b-bestSuf.segLen, out)
			return append(out, bestSuf)
		}
		return append(out, hexSegPlan{
			kind:     hexSegRaw,
			colStart: a,
			segLen:   v,
			estSize:  2 + rows*v,
		})
	}
	return out
}

func bestPrefixPlan(buf []byte, rows, byteLen, start, maxLen, floorSavings int) (hexSegPlan, int) {
	var best hexSegPlan
	bestSavings := floorSavings
	for l := 1; l <= maxLen; l++ {
		if p, ok := evalIntSegment(buf, rows, byteLen, start, l, bestSavings); ok {
			savings := rows*l - p.estSize
			if savings > bestSavings {
				best = p
				bestSavings = savings
			}
		}
	}
	if best.segLen == 0 {
		return hexSegPlan{}, 0
	}
	return best, bestSavings
}

func bestSuffixPlan(buf []byte, rows, byteLen, end, maxLen, floorSavings int) (hexSegPlan, int) {
	var best hexSegPlan
	bestSavings := floorSavings
	for l := maxLen; l >= 1; l-- {
		if p, ok := evalIntSegment(buf, rows, byteLen, end-l, l, bestSavings); ok {
			savings := rows*l - p.estSize
			if savings > bestSavings {
				best = p
				bestSavings = savings
			}
		}
	}
	if best.segLen == 0 {
		return hexSegPlan{}, 0
	}
	return best, bestSavings
}

func encodeHexSegmented(buf []byte, rows, byteLen int, header0 byte, plans []hexSegPlan, totalSize int) []byte {
	out := make([]byte, 0, totalSize)
	out = append(out, header0, byte(byteLen), byte(len(plans)))

	for _, p := range plans {
		tag := p.kind
		if p.le {
			tag |= hexSegFlagLE
		}
		out = append(out, tag, byte(p.segLen))

		switch p.kind {
		case hexSegConst:
			out = append(out, buf[p.colStart:p.colStart+p.segLen]...)
		case hexSegRaw:
			off := p.colStart
			for range rows {
				out = append(out, buf[off:off+p.segLen]...)
				off += byteLen
			}
		case hexSegStride:
			out = appendUintLE(out, p.base, p.segLen)
			out = appendUintLE(out, p.strideOrMin, p.segLen)
		case hexSegRangeBP:
			out = appendUintLE(out, p.base, p.segLen)
			out = append(out, p.width)
			packedLen := (int(p.width)*rows + 7) / 8
			start := len(out)
			out = out[:start+packedLen]
			packHexBits(out[start:], int(p.width), rows, func(i int) uint64 {
				off := i*byteLen + p.colStart
				return readUint(buf[off:off+p.segLen], p.segLen, p.le) - p.base
			})
		case hexSegDeltaBP:
			out = appendUintLE(out, p.base, p.segLen)
			out = appendUintLE(out, p.strideOrMin, p.segLen)
			out = append(out, p.width)
			packedLen := (int(p.width)*(rows-1) + 7) / 8
			start := len(out)
			out = out[:start+packedLen]
			mask := segMask(p.segLen)
			prev := p.base
			packHexBits(out[start:], int(p.width), rows-1, func(i int) uint64 {
				off := (i+1)*byteLen + p.colStart
				cur := readUint(buf[off:off+p.segLen], p.segLen, p.le)
				d := ((cur - prev) & mask) - p.strideOrMin
				prev = cur
				return d
			})
		case hexSegDeltaUV:
			out = appendUintLE(out, p.base, p.segLen)
			out = binary.AppendUvarint(out, uint64(p.varintBytes))
			mask := segMask(p.segLen)
			prev := p.base
			off := byteLen + p.colStart
			for i := 1; i < rows; i++ {
				cur := readUint(buf[off:off+p.segLen], p.segLen, p.le)
				off += byteLen
				out = binary.AppendUvarint(out, (cur-prev)&mask)
				prev = cur
			}
		case hexSegDeltaZZ:
			out = appendUintLE(out, p.base, p.segLen)
			out = binary.AppendUvarint(out, uint64(p.varintBytes))
			prev := p.base
			off := byteLen + p.colStart
			for i := 1; i < rows; i++ {
				cur := readUint(buf[off:off+p.segLen], p.segLen, p.le)
				off += byteLen
				out = binary.AppendUvarint(out, zigzagEncode(prev, cur, p.segLen))
				prev = cur
			}
		}
	}
	return out
}

func packHexBits(dst []byte, width, count int, next func(i int) uint64) {
	var acc uint64
	var accBits uint
	outIdx := 0
	w := uint(width)
	for i := range count {
		v := next(i)
		if accBits+w > 64 {
			acc |= v << accBits
			rem := 64 - accBits
			for range 8 {
				dst[outIdx] = byte(acc)
				outIdx++
				acc >>= 8
			}
			acc = v >> rem
			accBits = w - rem
		} else {
			acc |= v << accBits
			accBits += w
		}
		for accBits >= 8 {
			dst[outIdx] = byte(acc)
			outIdx++
			acc >>= 8
			accBits -= 8
		}
	}
	if accBits > 0 {
		dst[outIdx] = byte(acc)
	}
}

type hexDecSeg struct {
	kind        uint8
	le          bool
	colStart    int
	segLen      int
	base        uint64
	strideOrMin uint64
	width       int
	payload     []byte
}

func decodeHexValues(raw []byte, rows int) (*columnData, error) {
	if rows < 1 || rows > maxBlockRows {
		return nil, errors.New("invalid hex row count")
	}
	if len(raw) < 2 || len(raw) > maxColumnSize {
		return nil, errors.New("invalid hex column length")
	}
	h0 := raw[0]
	if h0&0x0f != hexFormatVersion || h0&hexFlagReserved != 0 {
		return nil, errors.New("unsupported hex column header")
	}
	byteLen := int(raw[1])
	if byteLen < minHexBytes {
		return nil, errors.New("invalid hex width")
	}
	isUUID := h0&hexFlagUUID != 0
	if isUUID && byteLen != 16 {
		return nil, errors.New("invalid uuid width")
	}
	lut := &hexEncLower
	if h0&hexFlagUpper != 0 {
		lut = &hexEncUpper
	}
	strLen := byteLen * 2
	if isUUID {
		strLen = 36
	}

	// Fast path: raw-all column.
	if h0&hexFlagRawAll != 0 {
		if len(raw) != 2+rows*byteLen {
			return nil, errors.New("invalid raw hex column length")
		}
		textBuf := make([]byte, rows*strLen)
		formatHexRawAll(textBuf, raw[2:], rows, byteLen, isUUID, lut)
		return buildHexColumnData(textBuf, rows, strLen), nil
	}

	// Pass 1: validate every segment header and payload slice before allocating output.
	if len(raw) < 3 {
		return nil, errors.New("truncated hex segment header")
	}
	segCount := int(raw[2])
	if segCount < 1 || segCount > byteLen {
		return nil, errors.New("invalid hex segment count")
	}

	var segs [maxHexBytes]hexDecSeg
	p := raw[3:]
	colOff := 0
	for s := range segCount {
		if len(p) < 2 {
			return nil, errors.New("truncated hex segment")
		}
		tag := p[0]
		if tag&0xf0 != 0 {
			return nil, errors.New("invalid hex segment flags")
		}
		kind := tag & 0x07
		le := tag&hexSegFlagLE != 0
		segLen := int(p[1])
		p = p[2:]

		if segLen < 1 || colOff+segLen > byteLen {
			return nil, errors.New("invalid hex segment width")
		}
		seg := hexDecSeg{
			kind:     kind,
			le:       le,
			colStart: colOff,
			segLen:   segLen,
		}
		switch kind {
		case hexSegConst:
			if le || len(p) < segLen {
				return nil, errors.New("invalid hex const segment")
			}
			seg.payload = p[:segLen]
			p = p[segLen:]
		case hexSegRaw:
			need := rows * segLen
			if le || len(p) < need {
				return nil, errors.New("invalid hex raw segment")
			}
			seg.payload = p[:need]
			p = p[need:]
		case hexSegStride:
			if segLen > 8 || len(p) < 2*segLen {
				return nil, errors.New("invalid hex stride segment")
			}
			seg.base = readUintLE(p[:segLen], segLen)
			seg.strideOrMin = readUintLE(p[segLen:2*segLen], segLen)
			p = p[2*segLen:]
		case hexSegDeltaBP:
			if rows < 2 || segLen > 8 || len(p) < 2*segLen+1 {
				return nil, errors.New("invalid hex delta-packed segment")
			}
			seg.base = readUintLE(p[:segLen], segLen)
			seg.strideOrMin = readUintLE(p[segLen:2*segLen], segLen)
			w := int(p[2*segLen])
			if w < 1 || w >= 8*segLen {
				return nil, errors.New("invalid hex delta bit width")
			}
			packedLen := (w*(rows-1) + 7) / 8
			p = p[2*segLen+1:]
			if len(p) < packedLen {
				return nil, errors.New("truncated hex delta-packed payload")
			}
			if rem := (w * (rows - 1)) & 7; rem != 0 && p[packedLen-1]>>rem != 0 {
				return nil, errors.New("nonzero hex delta padding")
			}
			seg.width = w
			seg.payload = p[:packedLen]
			p = p[packedLen:]
		case hexSegDeltaUV, hexSegDeltaZZ:
			if rows < 2 || segLen > 8 || len(p) < segLen+1 {
				return nil, errors.New("invalid hex varint delta segment")
			}
			seg.base = readUintLE(p[:segLen], segLen)
			p = p[segLen:]
			vLen, n := binary.Uvarint(p)
			if n <= 0 || (n > 1 && p[n-1] == 0) {
				return nil, errors.New("invalid hex varint length")
			}
			p = p[n:]
			maxLen := uint64(rows-1) * uint64(maxVarintLenForSeg(segLen))
			if vLen < uint64(rows-1) || vLen > maxLen || vLen > uint64(len(p)) {
				return nil, errors.New("invalid hex varint payload bounds")
			}
			seg.payload = p[:int(vLen)]
			p = p[int(vLen):]
		case hexSegRangeBP:
			if segLen > 8 || len(p) < segLen+1 {
				return nil, errors.New("invalid hex range-packed segment")
			}
			seg.base = readUintLE(p[:segLen], segLen)
			w := int(p[segLen])
			if w < 1 || w >= 8*segLen {
				return nil, errors.New("invalid hex range bit width")
			}
			packedLen := (w*rows + 7) / 8
			p = p[segLen+1:]
			if len(p) < packedLen {
				return nil, errors.New("truncated hex range-packed payload")
			}
			if rem := (w * rows) & 7; rem != 0 && p[packedLen-1]>>rem != 0 {
				return nil, errors.New("nonzero hex range padding")
			}
			seg.width = w
			seg.payload = p[:packedLen]
			p = p[packedLen:]
		default:
			return nil, errors.New("unknown hex segment kind")
		}
		segs[s] = seg
		colOff += segLen
	}
	if colOff != byteLen || len(p) != 0 {
		return nil, errors.New("hex segment coverage mismatch")
	}

	// Pass 2: materialize decoded text directly into one contiguous backing buffer.
	textBuf := make([]byte, rows*strLen)
	if isUUID {
		for off := 0; off < len(textBuf); off += 36 {
			textBuf[off+8] = '-'
			textBuf[off+13] = '-'
			textBuf[off+18] = '-'
			textBuf[off+23] = '-'
		}
	}

	for s := range segCount {
		if err := decodeHexSegment(textBuf, rows, strLen, isUUID, lut, &segs[s]); err != nil {
			return nil, err
		}
	}

	return buildHexColumnData(textBuf, rows, strLen), nil
}

func buildHexColumnData(textBuf []byte, rows, strLen int) *columnData {
	text := string(textBuf)
	values := make([]string, rows)
	off := 0
	for i := range values {
		values[i] = text[off : off+strLen]
		off += strLen
	}
	return &columnData{values: Vector{raw: values}, size: int64(len(text) + 16*rows)}
}

func formatHexRawAll(dst, src []byte, rows, byteLen int, isUUID bool, lut *[256][2]byte) {
	switch {
	case isUUID:
		for i := range rows {
			s := src[i*16 : i*16+16]
			d := dst[i*36 : i*36+36]
			_ = s[15]
			_ = d[35]
			p0, p1, p2, p3 := lut[s[0]], lut[s[1]], lut[s[2]], lut[s[3]]
			d[0], d[1], d[2], d[3], d[4], d[5], d[6], d[7] = p0[0], p0[1], p1[0], p1[1], p2[0], p2[1], p3[0], p3[1]
			d[8] = '-'
			p4, p5 := lut[s[4]], lut[s[5]]
			d[9], d[10], d[11], d[12] = p4[0], p4[1], p5[0], p5[1]
			d[13] = '-'
			p6, p7 := lut[s[6]], lut[s[7]]
			d[14], d[15], d[16], d[17] = p6[0], p6[1], p7[0], p7[1]
			d[18] = '-'
			p8, p9 := lut[s[8]], lut[s[9]]
			d[19], d[20], d[21], d[22] = p8[0], p8[1], p9[0], p9[1]
			d[23] = '-'
			p10, p11, p12, p13, p14, p15 := lut[s[10]], lut[s[11]], lut[s[12]], lut[s[13]], lut[s[14]], lut[s[15]]
			d[24], d[25], d[26], d[27] = p10[0], p10[1], p11[0], p11[1]
			d[28], d[29], d[30], d[31] = p12[0], p12[1], p13[0], p13[1]
			d[32], d[33], d[34], d[35] = p14[0], p14[1], p15[0], p15[1]
		}
	case byteLen == 16:
		for i := range rows {
			s := src[i*16 : i*16+16]
			d := dst[i*32 : i*32+32]
			_ = s[15]
			_ = d[31]
			p0, p1, p2, p3 := lut[s[0]], lut[s[1]], lut[s[2]], lut[s[3]]
			d[0], d[1], d[2], d[3], d[4], d[5], d[6], d[7] = p0[0], p0[1], p1[0], p1[1], p2[0], p2[1], p3[0], p3[1]
			p4, p5, p6, p7 := lut[s[4]], lut[s[5]], lut[s[6]], lut[s[7]]
			d[8], d[9], d[10], d[11], d[12], d[13], d[14], d[15] = p4[0], p4[1], p5[0], p5[1], p6[0], p6[1], p7[0], p7[1]
			p8, p9, p10, p11 := lut[s[8]], lut[s[9]], lut[s[10]], lut[s[11]]
			d[16], d[17], d[18], d[19], d[20], d[21], d[22], d[23] = p8[0], p8[1], p9[0], p9[1], p10[0], p10[1], p11[0], p11[1]
			p12, p13, p14, p15 := lut[s[12]], lut[s[13]], lut[s[14]], lut[s[15]]
			d[24], d[25], d[26], d[27], d[28], d[29], d[30], d[31] = p12[0], p12[1], p13[0], p13[1], p14[0], p14[1], p15[0], p15[1]
		}
	case byteLen == 8:
		for i := range rows {
			s := src[i*8 : i*8+8]
			d := dst[i*16 : i*16+16]
			_ = s[7]
			_ = d[15]
			for j := range 8 {
				pair := lut[s[j]]
				d[2*j] = pair[0]
				d[2*j+1] = pair[1]
			}
		}
	default:
		strLen := byteLen * 2
		for i := range rows {
			s := src[i*byteLen : (i+1)*byteLen]
			d := dst[i*strLen : (i+1)*strLen]
			for j, b := range s {
				pair := lut[b]
				d[2*j] = pair[0]
				d[2*j+1] = pair[1]
			}
		}
	}
}

func writeUintHex(dst []byte, x uint64, colStart, segLen int, le, isUUID bool, lut *[256][2]byte) {
	if !isUUID {
		d := dst[2*colStart : 2*(colStart+segLen)]
		if !le {
			for j := range segLen {
				pair := lut[byte(x>>(8*(segLen-1-j)))]
				d[2*j] = pair[0]
				d[2*j+1] = pair[1]
			}
		} else {
			for j := range segLen {
				pair := lut[byte(x>>(8*j))]
				d[2*j] = pair[0]
				d[2*j+1] = pair[1]
			}
		}
		return
	}
	if !le {
		for j := range segLen {
			pair := lut[byte(x>>(8*(segLen-1-j)))]
			o := uuidByteOff[colStart+j]
			dst[o] = pair[0]
			dst[o+1] = pair[1]
		}
	} else {
		for j := range segLen {
			pair := lut[byte(x>>(8*j))]
			o := uuidByteOff[colStart+j]
			dst[o] = pair[0]
			dst[o+1] = pair[1]
		}
	}
}

func unpackHexBitAt(packed []byte, bitPos, width int, widthMask uint64) uint64 {
	bytePos := bitPos >> 3
	if width <= 57 && bytePos+8 <= len(packed) {
		return (binary.LittleEndian.Uint64(packed[bytePos:]) >> (bitPos & 7)) & widthMask
	}
	var part uint64
	for shift := 0; shift < width; {
		n := min(width-shift, 8-(bitPos&7))
		b := uint64(packed[bitPos>>3]>>(bitPos&7)) & ((uint64(1) << n) - 1)
		part |= b << shift
		bitPos += n
		shift += n
	}
	return part
}

func decodeHexSegment(textBuf []byte, rows, strLen int, isUUID bool, lut *[256][2]byte, seg *hexDecSeg) error {
	colStart := seg.colStart
	segLen := seg.segLen

	switch seg.kind {
	case hexSegConst:
		if !isUUID {
			var encoded [maxHexChars]byte
			for j, b := range seg.payload {
				pair := lut[b]
				encoded[2*j] = pair[0]
				encoded[2*j+1] = pair[1]
			}
			src := encoded[:2*segLen]
			off := 2 * colStart
			for range rows {
				copy(textBuf[off:off+2*segLen], src)
				off += strLen
			}
		} else {
			var pairs [16][2]byte
			for j, b := range seg.payload {
				pairs[j] = lut[b]
			}
			for rowOff := 0; rowOff < len(textBuf); rowOff += 36 {
				for j := range segLen {
					o := rowOff + uuidByteOff[colStart+j]
					textBuf[o] = pairs[j][0]
					textBuf[o+1] = pairs[j][1]
				}
			}
		}
		return nil

	case hexSegRaw:
		p := seg.payload
		if !isUUID {
			off := 2 * colStart
			for i := range rows {
				s := p[i*segLen : (i+1)*segLen]
				d := textBuf[off : off+2*segLen]
				for j, b := range s {
					pair := lut[b]
					d[2*j] = pair[0]
					d[2*j+1] = pair[1]
				}
				off += strLen
			}
		} else {
			for i := range rows {
				s := p[i*segLen : (i+1)*segLen]
				rowOff := i * 36
				for j, b := range s {
					pair := lut[b]
					o := rowOff + uuidByteOff[colStart+j]
					textBuf[o] = pair[0]
					textBuf[o+1] = pair[1]
				}
			}
		}
		return nil

	case hexSegStride:
		mask := segMask(segLen)
		x := seg.base
		stride := seg.strideOrMin
		for i := range rows {
			writeUintHex(textBuf[i*strLen:(i+1)*strLen], x, colStart, segLen, seg.le, isUUID, lut)
			x = (x + stride) & mask
		}
		return nil

	case hexSegDeltaBP:
		mask := segMask(segLen)
		x := seg.base
		minD := seg.strideOrMin
		w := seg.width
		widthMask := (uint64(1) << w) - 1
		packed := seg.payload
		writeUintHex(textBuf[:strLen], x, colStart, segLen, seg.le, isUUID, lut)
		bitPos := 0
		for i := 1; i < rows; i++ {
			part := unpackHexBitAt(packed, bitPos, w, widthMask)
			bitPos += w
			x = (x + minD + part) & mask
			writeUintHex(textBuf[i*strLen:(i+1)*strLen], x, colStart, segLen, seg.le, isUUID, lut)
		}
		return nil

	case hexSegDeltaUV:
		mask := segMask(segLen)
		x := seg.base
		p := seg.payload
		writeUintHex(textBuf[:strLen], x, colStart, segLen, seg.le, isUUID, lut)
		for i := 1; i < rows; i++ {
			d, n := binary.Uvarint(p)
			if n <= 0 || (n > 1 && p[n-1] == 0) || d > mask {
				return errors.New("invalid hex unsigned delta")
			}
			p = p[n:]
			x = (x + d) & mask
			writeUintHex(textBuf[i*strLen:(i+1)*strLen], x, colStart, segLen, seg.le, isUUID, lut)
		}
		if len(p) != 0 {
			return errors.New("trailing hex unsigned delta bytes")
		}
		return nil

	case hexSegDeltaZZ:
		mask := segMask(segLen)
		x := seg.base
		p := seg.payload
		writeUintHex(textBuf[:strLen], x, colStart, segLen, seg.le, isUUID, lut)
		for i := 1; i < rows; i++ {
			u, n := binary.Uvarint(p)
			if n <= 0 || (n > 1 && p[n-1] == 0) || u > mask {
				return errors.New("invalid hex signed delta")
			}
			p = p[n:]
			x = (x + zigzagDecode(u)) & mask
			writeUintHex(textBuf[i*strLen:(i+1)*strLen], x, colStart, segLen, seg.le, isUUID, lut)
		}
		if len(p) != 0 {
			return errors.New("trailing hex signed delta bytes")
		}
		return nil

	case hexSegRangeBP:
		mask := segMask(segLen)
		lo := seg.base
		maxOffset := mask - lo
		w := seg.width
		widthMask := (uint64(1) << w) - 1
		packed := seg.payload
		bitPos := 0
		for i := range rows {
			part := unpackHexBitAt(packed, bitPos, w, widthMask)
			if part > maxOffset {
				return errors.New("hex range offset overflow")
			}
			bitPos += w
			writeUintHex(textBuf[i*strLen:(i+1)*strLen], lo+part, colStart, segLen, seg.le, isUUID, lut)
		}
		return nil

	default:
		return errors.New("unknown hex segment kind")
	}
}
