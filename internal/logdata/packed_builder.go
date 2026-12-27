package logdata

// PackedBuilder owns the growing output for a single request. Decoders
// validate fields and control their own name lookup strategy. Both reserve
// name zero for _msg and one for _stream.
type PackedBuilder struct {
	data PackedRows
}

func (p *PackedBuilder) Len() int { return len(p.data.Rows) }

// Take detaches every slice, including the backing array of the dictionary.
// The sink may keep the returned batch as long as needed.
func (p *PackedBuilder) Take() *PackedRows {
	out := p.data
	p.data = PackedRows{}
	return &out
}

func (p *PackedBuilder) reserveRows(n, dataBytes, fields int) {
	// A single unusually wide first record should not reserve multiple
	// megabytes of field offsets on behalf of the whole batch.
	n = min(1024, max(1, n))
	p.data = PackedRows{
		Names:  make([]string, 2, fields+2),
		Fields: make([]PackedField, 0, min(130<<10, n*(fields+2))),
		Rows:   make([]PackedRow, 0, n),
		Data:   make([]byte, 0, min(1<<20, int64(n)*int64(dataBytes+dataBytes/4+8))),
	}
	p.data.Names[0], p.data.Names[1] = "_msg", "_stream"
}
