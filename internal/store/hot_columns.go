package store

import (
	"slices"
	"strings"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// Published packed batches are immutable. Reuse their decoded vectors only
// within the same bounded cache as sealed data. Neither the key nor a
// cached vector retains the rest of a batch after it has been sealed.
func (b *ColumnBlock) packedColumn(name string) Vector {
	p := b.packed
	idx := slices.Index(p.Names, name)
	if idx < 0 {
		return Vector{}
	}
	var d *columnData
	if b.hotID != 0 {
		k := cacheKey{part: b.hotID, offset: int64(idx)}
		d, _ = b.db.cache.load(k, func() (*columnData, error) { return unpackField(p, uint32(idx)), nil })
	} else {
		d = unpackField(p, uint32(idx))
	}
	if b.stats != nil {
		b.stats.RawBytes += uint64(d.valueBytes)
		b.stats.ValuesRead += uint64(len(p.Rows))
	}
	return d.values
}

func packedValue(p *logdata.PackedRows, field uint32) []byte {
	if field == 0 {
		return nil
	}
	var from uint32
	if field > 1 {
		from = p.Fields[field-2].End
	}
	return p.Data[from:p.Fields[field-1].End]
}

// A cheap position probe handles records with stable field order. Store
// one-based field indices (zero = absent), then copy only the requested
// values once their exact size is known.
func unpackField(p *logdata.PackedRows, name uint32) *columnData {
	var refs [maxBlockRows]uint32
	var from, total uint32
	position := name
	present := 0
	for row, r := range p.Rows {
		j := from + position
		if j >= r.End || p.Fields[j].Name != name {
			j = from
			for j < r.End && p.Fields[j].Name != name {
				j++
			}
			if j == r.End {
				from = r.End
				continue
			}
			position = j - from
		}
		refs[row] = j + 1
		total += uint32(len(packedValue(p, j+1)))
		present++
		from = r.End
	}
	n := len(p.Rows)
	d := &columnData{valueBytes: total}
	if present == 0 {
		return d
	}
	if n >= 32 && present*4 >= n && d.tryPackedDictionary(p, refs[:n]) {
		return d
	}
	ends := make([]uint32, n+1)
	var data strings.Builder
	data.Grow(int(total))
	for i, ref := range refs[:n] {
		data.Write(packedValue(p, ref))
		ends[i+1] = uint32(data.Len())
	}
	d.values = Vector{text: &textVector{data: data.String(), ends: ends}}
	d.size = int64(data.Cap() + 4*len(ends) + 32)
	return d
}

func (d *columnData) tryPackedDictionary(p *logdata.PackedRows, refs []uint32) bool {
	var values [65]string
	index := make(map[string]byte, 8)
	codes := make([]byte, len(refs))
	limit := min(len(refs)/4, len(values)-1)
	size := 0
	for i, ref := range refs {
		if ref == 0 {
			continue
		}
		v := packedValue(p, ref)
		code := index[string(v)]
		if code == 0 {
			if len(index) >= limit || len(v) > maxDictionaryBytes-size {
				return false
			}
			code = byte(len(index) + 1)
			values[code] = string(v)
			index[values[code]] = code
			size += len(v)
		}
		codes[i] = code
	}
	if len(index) == 1 && size*len(refs) == int(d.valueBytes) {
		d.values = Vector{constant: values[1]}
		d.size = int64(size)
		return true
	}
	dict := slices.Clone(values[:len(index)+1])
	d.values = Vector{dict: dict, codes: codes}
	d.size = int64(size + 16*cap(dict) + len(codes))
	return true
}
