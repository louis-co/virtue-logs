package store

import (
	"encoding/binary"
	"errors"
)

// The dictionary uses the minimum code width, least significant bit first.
// Each word holds eight byte lanes. Combine adjacent lanes in three stages
// (pairs, groups of four, then eight) or reverse the stages on read.
// A stage copies the low part of each pair and shifts the high part down
// by the number of unused bits in the low part.
// Keep widths constant at each call site. Inlining folds the masks
// and shifts into ordinary register operations.
func packGroup(x uint64, w uint) uint64 {
	pairs := uint64(1<<w-1) * 0x0001000100010001
	quads := uint64(1<<(w*2)-1) * 0x0000000100000001
	halves := uint64(1<<(w*4) - 1)
	x = x&pairs | ((x>>8)&pairs)<<w
	x = x&quads | ((x>>16)&quads)<<(2*w)
	return x&halves | ((x>>32)&halves)<<(4*w)
}

func unpackGroup(x uint64, w uint) uint64 {
	pairs := uint64(1<<w-1) * 0x0001000100010001
	quads := uint64(1<<(w*2)-1) * 0x0000000100000001
	halves := uint64(1<<(w*4) - 1)
	x = x&halves | ((x>>(4*w))&halves)<<32
	x = x&quads | ((x>>(2*w))&quads)<<16
	return x&pairs | ((x>>w)&pairs)<<8
}

// Tiny codes can be unpacked eight or four at a time via a byte table.
var (
	oneBitCodes [256]uint64
	twoBitCodes [256]uint32
)

func init() {
	for i := range 256 {
		oneBitCodes[i] = unpackGroup(uint64(i), 1)
		twoBitCodes[i] = uint32(unpackGroup(uint64(i), 2))
	}
}

// Whole-word accesses may overlap adjacent groups but never exceed the
// reserved packed length. The last partial word uses the scalar loop.
func packCodes(dst, codes []byte, width int) {
	if width == 8 {
		copy(dst, codes)
		return
	}
	dst = dst[:(len(codes)*width+7)/8]
	switch width {
	case 1:
		// Gather eight low bits into the top byte of a product.
		for len(codes) >= 8 {
			dst[0] = byte(binary.LittleEndian.Uint64(codes) * 0x0102040810204080 >> 56)
			codes = codes[8:]
			dst = dst[1:]
		}
	case 2:
		for len(codes) >= 8 {
			x := binary.LittleEndian.Uint64(codes)
			dst[0] = byte(uint32(x) * 0x01041040 >> 24)
			dst[1] = byte(uint32(x>>32) * 0x01041040 >> 24)
			codes = codes[8:]
			dst = dst[2:]
		}
	case 3:
		for len(codes) >= 16 && len(dst) >= 8 {
			x, y := binary.LittleEndian.Uint64(codes[:8]), binary.LittleEndian.Uint64(codes[8:])
			a, b := packGroup(x, 3), packGroup(y, 3)
			binary.LittleEndian.PutUint64(dst, a|b<<24)
			codes = codes[16:]
			dst = dst[6:]
		}
	case 4:
		for len(codes) >= 16 && len(dst) >= 8 {
			x, y := binary.LittleEndian.Uint64(codes[:8]), binary.LittleEndian.Uint64(codes[8:])
			a, b := packGroup(x, 4), packGroup(y, 4)
			binary.LittleEndian.PutUint64(dst, a|b<<32)
			codes = codes[16:]
			dst = dst[8:]
		}
	case 5:
		for len(codes) >= 16 && len(dst) >= 13 {
			x, y := binary.LittleEndian.Uint64(codes[:8]), binary.LittleEndian.Uint64(codes[8:])
			a, b := packGroup(x, 5), packGroup(y, 5)
			binary.LittleEndian.PutUint64(dst, a)
			binary.LittleEndian.PutUint64(dst[5:], b)
			codes = codes[16:]
			dst = dst[10:]
		}
	case 6:
		for len(codes) >= 16 && len(dst) >= 14 {
			x, y := binary.LittleEndian.Uint64(codes[:8]), binary.LittleEndian.Uint64(codes[8:])
			a, b := packGroup(x, 6), packGroup(y, 6)
			binary.LittleEndian.PutUint64(dst, a)
			binary.LittleEndian.PutUint64(dst[6:], b)
			codes = codes[16:]
			dst = dst[12:]
		}
	case 7:
		for len(codes) >= 16 && len(dst) >= 15 {
			x, y := binary.LittleEndian.Uint64(codes[:8]), binary.LittleEndian.Uint64(codes[8:])
			a, b := packGroup(x, 7), packGroup(y, 7)
			binary.LittleEndian.PutUint64(dst, a)
			binary.LittleEndian.PutUint64(dst[7:], b)
			codes = codes[16:]
			dst = dst[14:]
		}
	}
	var pending uint16
	var shift uint
	for _, code := range codes {
		pending |= uint16(code) << shift
		shift += uint(width)
		if shift >= 8 {
			dst[0] = byte(pending)
			dst = dst[1:]
			pending >>= 8
			shift -= 8
		}
	}
	if shift != 0 {
		dst[0] = byte(pending)
	}
}

func unpackCodes(codes, packed []byte, width, maxCode int) error {
	if maxCode == 255 {
		copy(codes, packed)
		return nil
	}
	var bad uint64
	if width == 8 {
		// A byte can exceed maxCode (128..254) only when its high bit
		// is set and the lower seven bits overflow into that same bit.
		add := uint64(255-maxCode) * 0x0101010101010101
		for len(codes) >= 8 {
			v := binary.LittleEndian.Uint64(packed)
			bad |= ((v & 0x7f7f7f7f7f7f7f7f) + add) & v
			binary.LittleEndian.PutUint64(codes, v)
			codes = codes[8:]
			packed = packed[8:]
		}
	} else {
		// All lanes are below 128, so adding (127-maxCode) sets just
		// the high bits of invalid lanes and cannot carry into a neighbor.
		add := uint64(127-maxCode) * 0x0101010101010101
		switch width {
		case 1:
			for len(codes) >= 8 {
				binary.LittleEndian.PutUint64(codes, oneBitCodes[packed[0]])
				codes = codes[8:]
				packed = packed[1:]
			}
		case 2:
			for len(codes) >= 8 {
				x := uint64(twoBitCodes[packed[0]]) | uint64(twoBitCodes[packed[1]])<<32
				bad |= x + add
				binary.LittleEndian.PutUint64(codes, x)
				codes = codes[8:]
				packed = packed[2:]
			}
		case 3:
			for len(codes) >= 16 && len(packed) >= 8 {
				x := binary.LittleEndian.Uint64(packed)
				y := x >> 24
				a, b := unpackGroup(x, 3), unpackGroup(y, 3)
				bad |= (a + add) | (b + add)
				binary.LittleEndian.PutUint64(codes, a)
				binary.LittleEndian.PutUint64(codes[8:], b)
				codes = codes[16:]
				packed = packed[6:]
			}
		case 4:
			for len(codes) >= 16 && len(packed) >= 8 {
				x := binary.LittleEndian.Uint64(packed)
				y := x >> 32
				a, b := unpackGroup(x, 4), unpackGroup(y, 4)
				bad |= (a + add) | (b + add)
				binary.LittleEndian.PutUint64(codes, a)
				binary.LittleEndian.PutUint64(codes[8:], b)
				codes = codes[16:]
				packed = packed[8:]
			}
		case 5:
			for len(codes) >= 16 && len(packed) >= 13 {
				x := binary.LittleEndian.Uint64(packed)
				y := binary.LittleEndian.Uint64(packed[5:])
				a, b := unpackGroup(x, 5), unpackGroup(y, 5)
				bad |= (a + add) | (b + add)
				binary.LittleEndian.PutUint64(codes, a)
				binary.LittleEndian.PutUint64(codes[8:], b)
				codes = codes[16:]
				packed = packed[10:]
			}
		case 6:
			for len(codes) >= 16 && len(packed) >= 14 {
				x := binary.LittleEndian.Uint64(packed)
				y := binary.LittleEndian.Uint64(packed[6:])
				a, b := unpackGroup(x, 6), unpackGroup(y, 6)
				bad |= (a + add) | (b + add)
				binary.LittleEndian.PutUint64(codes, a)
				binary.LittleEndian.PutUint64(codes[8:], b)
				codes = codes[16:]
				packed = packed[12:]
			}
		case 7:
			for len(codes) >= 16 && len(packed) >= 15 {
				x := binary.LittleEndian.Uint64(packed)
				y := binary.LittleEndian.Uint64(packed[7:])
				a, b := unpackGroup(x, 7), unpackGroup(y, 7)
				bad |= (a + add) | (b + add)
				binary.LittleEndian.PutUint64(codes, a)
				binary.LittleEndian.PutUint64(codes[8:], b)
				codes = codes[16:]
				packed = packed[14:]
			}
		}
	}
	if bad&0x8080808080808080 != 0 {
		return errors.New("invalid dictionary reference")
	}
	var pending uint16
	var available uint
	w := uint(width)
	mask := byte(1<<w - 1)
	for i := range codes {
		if available < w {
			pending |= uint16(packed[0]) << available
			packed = packed[1:]
			available += 8
		}
		code := byte(pending) & mask
		if int(code) > maxCode {
			return errors.New("invalid dictionary reference")
		}
		codes[i] = code
		pending >>= w
		available -= w
	}
	if pending != 0 {
		return errors.New("nonzero dictionary padding")
	}
	return nil
}
