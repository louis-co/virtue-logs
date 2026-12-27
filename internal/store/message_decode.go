package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math/bits"
	"slices"
	"strings"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

var errMessage = errors.New("invalid structured message column")

func (b *block) validMessageRefs() bool {
	if len(b.Columns) > maxMessageColumns || b.messageRefs == 0 || b.messageRefs>>len(b.Columns) != 0 {
		return false
	}
	for m := b.messageRefs; m != 0; m &= m - 1 {
		c := b.Columns[bits.TrailingZeros64(m)]
		if !messageSource(c.Name) || c.codec == indexMessage || c.codec == indexStream {
			return false
		}
	}
	return true
}

type messageTable struct {
	patterns []messagePattern
	codes    []byte
	sum      uint32
	size     int
}

// Decode only after bounding every allocation. The dependency mask is
// checked against both the block's physical columns and its pattern table.
func parseMessages(raw []byte, rows, size int, refs uint64) (*messageTable, error) {
	if rows < 1 || rows > maxBlockRows || size < 3*rows || size > maxColumnSize || len(raw) >= size || refs == 0 {
		return nil, errMessage
	}
	r := indexCursor{b: raw}
	sum := r.crc()
	n := int(r.byte())
	if n < 1 || n > maxMessagePatterns {
		return nil, errMessage
	}
	d := &messageTable{patterns: make([]messagePattern, n), codes: make([]byte, rows), sum: sum, size: size}
	var actual uint64
	for i := range d.patterns {
		p := &d.patterns[i]
		k := int(r.byte())
		if k > maxMessageArgs {
			return nil, errMessage
		}
		p.args = make([]messageArg, k)
		left := maxMessageBytes - k
		for j := range p.args {
			a := &p.args[j]
			a.before = r.take(int(r.u(uint64(left))))
			left -= len(a.before)
			a.col = r.byte()
			if r.bad || a.col >= maxMessageColumns {
				return nil, errMessage
			}
			actual |= 1 << a.col
		}
		p.tail = r.take(int(r.u(uint64(left))))
		if r.bad || k == 0 && len(p.tail) == 0 {
			return nil, errMessage
		}
	}
	width := bits.Len(uint(n) - 1)
	if actual != refs || len(r.b) != (width*rows+7)/8 {
		return nil, errMessage
	}
	if width > 0 && tplUnpackByteCodes(d.codes, r.b, width, rows, n) != nil {
		return nil, errMessage
	}
	return d, nil
}

// Recreate canonical sparse values, byte for byte, including arbitrary
// string contents and decimal padding. Verify the checksum over the full
// expansion in addition to the checksums over the individual inputs.
func (d *messageTable) expand(value func(int, byte) string) (*columnData, error) {
	out := make([]byte, 0, d.size)
	var vals [maxMessageArgs]string
	for i, code := range d.codes {
		p := &d.patterns[code]
		n := len(p.tail)
		for j, a := range p.args {
			x := value(i, a.col)
			if x == "" || len(x) > maxMessageBytes {
				return nil, errMessage
			}
			vals[j] = x
			n += len(a.before) + len(x)
		}
		if n > maxMessageBytes || 1+uvarintLen(uint64(n))+n > d.size-len(out) {
			return nil, errMessage
		}
		out = binary.AppendUvarint(append(out, 0), uint64(n))
		for j, a := range p.args {
			out = append(out, a.before...)
			out = append(out, vals[j]...)
		}
		out = append(out, p.tail...)
	}
	if len(out) != d.size || crc32.Checksum(out, crcTable) != d.sum {
		return nil, errMessage
	}
	return decodeValues(out, len(d.codes))
}

func (b *block) restoreMessages(rows []logdata.Row, o ScanOptions, d *messageTable, restoreStream bool) error {
	col, err := d.expand(func(i int, j byte) string { return rows[i].Fields[b.Columns[j].Name] })
	if err != nil {
		return err
	}
	for i, r := range rows {
		r.Fields["_msg"] = col.values.At(i)
	}
	// Hidden inputs can also be needed for a derived stream. In that
	// case restoreIdentities will remove them after using them.
	for m := b.messageRefs; m != 0; m &= m - 1 {
		name := b.Columns[bits.TrailingZeros64(m)].Name
		if o.needs(name) || restoreStream && slices.Contains(b.labels, name) {
			continue
		}
		for _, r := range rows {
			delete(r.Fields, name)
		}
	}
	return nil
}

// A digit-invariant test can use the existing shape optimization whenever
// every interpolated value is a nonempty run of ASCII decimal digits.
func decimalVector(v Vector) bool {
	if v.numbers != nil || v.wide != nil {
		return true
	}
	if len(v.dict) == 0 {
		return false
	}
	dict := v.dict
	if dict[0] == "" {
		if bytes.IndexByte(v.codes, 0) >= 0 {
			return false
		}
		dict = dict[1:]
	}
	for _, x := range dict {
		if x == "" {
			return false
		}
		for i := 0; i < len(x); i++ {
			if !digit(x[i]) {
				return false
			}
		}
	}
	return true
}

func (d *messageTable) shapes() *columnData {
	dict := make([]string, len(d.patterns))
	cost := int64(len(d.codes) + len(dict)*16)
	for i, p := range d.patterns {
		var s strings.Builder
		for _, a := range p.args {
			s.Write(a.before)
			s.WriteByte('0')
		}
		s.Write(p.tail)
		cost += int64(s.Cap())
		dict[i] = s.String()
	}
	return &columnData{values: Vector{codes: d.codes, dict: dict}, size: cost}
}

func (b *ColumnBlock) readMessages(c column, raw []byte, shape bool) (*columnData, error) {
	block := b.block
	d, err := parseMessages(raw, block.Rows, int(c.expanded), block.messageRefs)
	if err != nil {
		return nil, err
	}
	var sources [maxMessageColumns]Vector
	for m := block.messageRefs; m != 0; m &= m - 1 {
		j := bits.TrailingZeros64(m)
		v, err := b.Column(block.Columns[j].Name)
		if err != nil {
			return nil, err
		}
		shape = shape && decimalVector(v)
		sources[j] = v
	}
	if shape {
		return d.shapes(), nil
	}
	return d.expand(func(i int, j byte) string { return sources[j].At(i) })
}
