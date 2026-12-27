package store

import (
	"encoding/binary"
	"errors"
	"math/bits"
)

// A dictionary column starts with length-prefixed UTF-8 values. Zero is the
// implicit absent code. This keeps sparse rows distinct and allows the reader
// to compare a predicate once per value. Codes use the minimum whole number
// of bits needed to include the highest code.
const maxDictionaryBytes = 16 << 10

func decodeDictionary(raw []byte, c column, rows int) (*columnData, error) {
	n := int(c.DictItems)
	tableBytes := int(c.DictBytes)
	width := bits.Len8(c.DictItems)
	if n == 0 || tableBytes < 2*n || tableBytes > maxDictionaryBytes || rows < 0 || tableBytes+(width*rows+7)/8 != len(raw) {
		return nil, errors.New("invalid dictionary dimensions")
	}
	table := raw[:tableBytes]
	text := string(table)
	dict := make([]string, n+1)
	pos := 0
	for i := 1; i <= n; i++ {
		if pos >= tableBytes {
			return nil, errors.New("invalid dictionary item")
		}
		b := table[pos]
		var l int
		if b < 0x80 {
			if b == 0 || int(b) > tableBytes-pos-1 {
				return nil, errors.New("invalid dictionary item")
			}
			l = int(b)
			pos++
		} else {
			u, m := binary.Uvarint(table[pos:])
			if m <= 0 || u == 0 || u > uint64(tableBytes-pos-m) {
				return nil, errors.New("invalid dictionary item")
			}
			l = int(u)
			pos += m
		}
		dict[i] = text[pos : pos+l]
		pos += l
	}
	if pos != tableBytes {
		return nil, errors.New("unexpected dictionary data")
	}
	packed := raw[tableBytes:]
	codes := make([]byte, rows)
	if err := unpackCodes(codes, packed, width, n); err != nil {
		return nil, err
	}
	v := Vector{dict: dict, codes: codes}
	return &columnData{values: v, size: int64(tableBytes + 16*len(dict) + len(codes))}, nil
}
