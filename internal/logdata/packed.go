package logdata

// PackedRows owns one immutable normalized batch. Rows refer to contiguous
// spans of Fields, and fields to contiguous spans of Data. Both End values
// are exclusive. The first span begins at zero, each later span begins at
// the previous End. The only pointers into sender data are owned names.
// _msg and _stream are required. _time and _stream_id are derived on read.
type PackedRows struct {
	Names  []string
	Rows   []PackedRow
	Fields []PackedField
	Data   []byte
}

type PackedRow struct {
	Time int64
	End  uint32
	Size uint32 // same byte accounting as the expanded Row.Size
}

type PackedField struct {
	Name uint32 // index into Names
	End  uint32
}

// Expand materializes writable maps for protocols and consumers that
// require canonical row fields. Callers must supply normalized data.
func (p *PackedRows) Expand(t Tenant) []Row {
	rows := make([]Row, len(p.Rows))
	start, offset := uint32(0), uint32(0)
	data := string(p.Data)
	ids := make(map[string]string)

	for i, r := range p.Rows {
		fields := make(map[string]string, int(r.End-start)+2)
		for _, f := range p.Fields[start:r.End] {
			fields[p.Names[f.Name]] = data[offset:f.End]
			offset = f.End
		}
		labels := fields["_stream"]
		fields["_time"] = FormatTime(r.Time)
		id := ids[labels]
		if id == "" {
			id = StreamID(t, labels)
			if len(ids) < 256 {
				ids[labels] = id
			}
		}
		fields["_stream_id"] = id
		rows[i] = Row{Time: r.Time, Fields: fields}
		start = r.End
	}
	return rows
}
