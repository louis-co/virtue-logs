package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"math/bits"
	"net/netip"
	"strconv"
)

// Typed columns keep one bit per physical row so an omitted field can
// never turn into a zero, a zero address or an empty identifier. The
// checksum covers the original sparse row skips, lengths and text.
const (
	typedUint   = 1
	typedIP     = 2
	typedHex    = 3
	typedUUID   = 4
	typedUpper  = 0x80
	typedMaxHex = 32
)

var errTyped = errors.New("invalid typed column")

// Only called on spans produced by the column builder. The first value
// selects a candidate, but every value must be exactly representable.
func (c *colBuilder) typedValues(rows int) []byte {
	if c.count < 32 || c.count > rows || rows > maxBlockRows || len(c.data) < 2 {
		return nil
	}
	_, skip := binary.Uvarint(c.data)
	length, k := binary.Uvarint(c.data[skip:])
	if length > 2*typedMaxHex {
		return nil
	}
	first := c.data[skip+k : skip+k+int(length)]
	var kind byte
	var octets int
	switch {
	case len(first) >= 7 && len(first) <= 15 && bytes.IndexByte(first, '.') >= 0:
		if _, ok := ipv4(first); !ok {
			return nil
		}
		kind, octets = typedIP, 4
	case c.count == rows:
		// Dense integers and IDs already have codecs with range pruning.
		return nil
	case len(first) == 36 && first[8] == '-':
		var check [16]byte
		if !canonicalHex(decodeUUIDRow(check[:], first)) {
			return nil
		}
		kind, octets = typedUUID, 16
	case len(first) >= minHexChars && len(first)%2 == 0 && hexCandidate(first):
		kind, octets = typedHex, len(first)/2
	default:
		if _, ok := decimal(first); !ok {
			return nil
		}
		kind = typedUint
	}
	return c.encodeTyped(rows, kind, octets)
}

func canonicalHex(flags byte) bool {
	return flags&hexLutInvalid == 0 && flags&hexLutMixed != hexLutMixed
}

func hexCandidate(first []byte) bool {
	var check [typedMaxHex]byte
	return canonicalHex(decodeHexRow(check[:len(first)/2], first))
}

func ipv4(v []byte) ([4]byte, bool) {
	ip, err := netip.ParseAddr(string(v))
	if err != nil || !ip.Is4() {
		return [4]byte{}, false
	}
	return ip.As4(), true
}

func (c *colBuilder) encodeTyped(rows int, kind byte, octets int) []byte {
	var nums [maxBlockRows]uint64
	lo, hi := uint64(math.MaxUint64), uint64(0)
	header := 6 + (rows+7)/8
	var mask [maxBlockRows / 8]byte
	var out []byte
	if kind != typedUint {
		out = make([]byte, header+c.count*octets)
	}
	data := c.data
	flags := byte(0)
	prev := -1
	for i := range c.count {
		skip, n := binary.Uvarint(data)
		size, m := binary.Uvarint(data[n:])
		data = data[n+m:]
		v := data[:size]
		data = data[size:]
		prev += 1 + int(skip)
		mask[prev>>3] |= 1 << uint(prev&7)
		if kind == typedUint {
			x, ok := decimal(v)
			if !ok {
				return nil
			}
			nums[i] = x
			lo, hi = min(lo, x), max(hi, x)
			continue
		}
		pos := header + i*octets
		dst := out[pos : pos+octets]
		switch kind {
		case typedHex:
			if len(v) != octets*2 {
				return nil
			}
			flags |= decodeHexRow(dst, v)
		case typedUUID:
			if len(v) != 36 {
				return nil
			}
			flags |= decodeUUIDRow(dst, v)
		case typedIP:
			ip, ok := ipv4(v)
			if !ok {
				return nil
			}
			copy(dst, ip[:])
		}
		if !canonicalHex(flags) {
			return nil
		}
	}
	if kind == typedUint {
		width := max(1, bits.Len64(hi-lo))
		out = make([]byte, header+8+(width*c.count+7)/8)
		binary.LittleEndian.PutUint64(out[header:], lo)
		tplPackBits(out[header+8:], nums[:c.count], lo, width)
		out[1] = byte(width)
	} else {
		out[1] = byte(octets)
		if flags&hexLutUpper != 0 {
			kind |= typedUpper
		}
	}
	if len(out)*4 > len(c.data)*3 {
		return nil
	}
	out[0] = kind
	binary.LittleEndian.PutUint32(out[2:6], crc32.Checksum(c.data, crcTable))
	copy(out[6:header], mask[:])
	return out
}

// Validate sizes and the presence mask before allocating. Each value
// expands to at most 64 bytes plus a bounded row skip and length.
func (c column) expandTyped(raw []byte, rows int) ([]byte, error) {
	if rows < 1 || rows > maxBlockRows || int(c.expanded) <= len(raw) || int(c.expanded) > rows*(2*typedMaxHex+3) {
		return nil, errTyped
	}
	header := 6 + (rows+7)/8
	if len(raw) < header {
		return nil, errTyped
	}
	mask := raw[6:header]
	if rows&7 != 0 && mask[len(mask)-1]>>uint(rows&7) != 0 {
		return nil, errTyped
	}
	count := 0
	for _, x := range mask {
		count += bits.OnesCount8(x)
	}
	if count == 0 || int(c.expanded) > count*(2*typedMaxHex+3) {
		return nil, errTyped
	}
	kind, width := raw[0]&^typedUpper, int(raw[1])
	upper := raw[0]&typedUpper != 0
	sum := binary.LittleEndian.Uint32(raw[2:6])
	payload := raw[header:]
	var lo, bitmask uint64
	switch kind {
	case typedUint:
		if upper || width < 1 || width > 64 || len(payload) != 8+(width*count+7)/8 {
			return nil, errTyped
		}
		lo = binary.LittleEndian.Uint64(payload)
		payload = payload[8:]
		bitmask = uint64(1)<<uint(width) - 1
		if n := (width * count) & 7; n != 0 && payload[len(payload)-1]>>uint(n) != 0 {
			return nil, errTyped
		}
	case typedIP:
		if upper || width != 4 || len(payload) != width*count {
			return nil, errTyped
		}
	case typedHex, typedUUID:
		if width < minHexBytes || width > typedMaxHex || kind == typedUUID && width != 16 || len(payload) != width*count {
			return nil, errTyped
		}
	default:
		return nil, errTyped
	}
	digits := &hexEncLower
	if upper {
		digits = &hexEncUpper
	}
	out := make([]byte, 0, int(c.expanded))
	var scratch [2 * typedMaxHex]byte
	pos, prev := 0, -1
	for i := range rows {
		if mask[i>>3]&(1<<uint(i&7)) == 0 {
			continue
		}
		s := scratch[:0]
		switch kind {
		case typedUint:
			v := lo + tplReadBitpackAt(payload, pos, width, bitmask)
			if v < lo {
				return nil, errTyped
			}
			s = strconv.AppendUint(s, v, 10)
		case typedIP:
			s = netip.AddrFrom4([4]byte(payload[pos*4:])).AppendTo(s)
		default:
			for j, x := range payload[pos*width : (pos+1)*width] {
				if kind == typedUUID && (j == 4 || j == 6 || j == 8 || j == 10) {
					s = append(s, '-')
				}
				s = append(s, digits[x][0], digits[x][1])
			}
		}
		delta := uint64(i - prev - 1)
		if len(out)+uvarintLen(delta)+1+len(s) > int(c.expanded) {
			return nil, errTyped
		}
		out = binary.AppendUvarint(out, delta)
		out = append(out, byte(len(s)))
		out = append(out, s...)
		prev = i
		pos++
	}
	if len(out) != int(c.expanded) || crc32.Checksum(out, crcTable) != sum {
		return nil, errTyped
	}
	return out, nil
}
