package store

import (
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// WritePacked takes ownership of an immutable normalized batch. The compact
// form, like a []Row write, must not be reused by the caller. Keep the
// uncommon mixed-day and retention paths identical to ordinary writes.
func (db *DB) WritePacked(ctx context.Context, t logdata.Tenant, p *logdata.PackedRows) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if p == nil || len(p.Rows) == 0 {
		return nil
	}
	b, err := packedBatch(t, p)
	if err != nil {
		return err
	}
	lo, hi := db.IngestBounds()
	day := time.Unix(0, b.first).UTC().Truncate(dayLength)
	if b.first < lo || b.last > hi || !time.Unix(0, b.last).Before(day.Add(dayLength)) {
		return db.Write(ctx, t, p.Expand(t))
	}
	return db.prepareWrite(ctx, day.Format("20060102"), b, false)
}

var errInvalidPacked = errors.New("inconsistent packed log batch")

// Validate once before retaining the slices or representing them in the
// write log. Keep the per-row byte accounting independent of field order.
func packedBatch(t logdata.Tenant, p *logdata.PackedRows) (batch, error) {
	b := batch{tenant: t, packed: p}
	if len(p.Rows) > 4096 || len(p.Names) > 65535 || len(p.Data) > 6<<20 || len(p.Fields) > (6<<20)/5 {
		return batch{}, errInvalidPacked
	}
	names := make(map[string]bool, len(p.Names))
	message, stream := -1, -1
	for k, name := range p.Names {
		if name == "" || name == "_time" || name == "_stream_id" || len(name) > 128 || names[name] {
			return batch{}, errInvalidPacked
		}
		names[name] = true
		switch name {
		case "_msg":
			message = k
		case "_stream":
			stream = k
		}
	}
	if message < 0 || stream < 0 {
		return batch{}, errInvalidPacked
	}
	seen := make([]uint16, len(p.Names))
	var field, offset uint32
	for i, r := range p.Rows {
		if r.End > uint32(len(p.Fields)) || r.End < field || r.End-field > 2004 {
			return batch{}, errInvalidPacked
		}
		tag := uint16(i + 1)
		size := 8 + len("_time") + len("_stream_id") + 8 + logdata.StreamIDLen + logdata.FormatTimeLen(r.Time)
		for _, f := range p.Fields[field:r.End] {
			if f.Name >= uint32(len(p.Names)) || f.End > uint32(len(p.Data)) || f.End <= offset || seen[f.Name] == tag {
				return batch{}, errInvalidPacked
			}
			seen[f.Name] = tag
			size += len(p.Names[f.Name]) + 4 + int(f.End-offset)
			offset = f.End
		}
		if seen[message] != tag || seen[stream] != tag || size != int(r.Size) || size > 2<<20 {
			return batch{}, errInvalidPacked
		}
		b.size += size
		b.extend(i, r.Time)
		field = r.End
	}
	if int(field) != len(p.Fields) || int(offset) != len(p.Data) || b.size > 6<<20 {
		return batch{}, errInvalidPacked
	}
	return b, nil
}

func (b *batch) count() int {
	if b.packed != nil {
		return len(b.packed.Rows)
	}
	return len(b.rows)
}
func (b *batch) expanded() []logdata.Row {
	if b.packed != nil {
		return b.packed.Expand(b.tenant)
	}
	return b.rows
}
func (b *batch) hasTime(o ScanOptions) bool {
	if o.includes(b.first) || o.includes(b.last) {
		return true
	}
	if b.packed != nil {
		for _, r := range b.packed.Rows {
			if o.includes(r.Time) {
				return true
			}
		}
	} else {
		for _, r := range b.rows {
			if o.includes(r.Time) {
				return true
			}
		}
	}
	return false
}

// A compressed representation is unnecessary until sealing. Project a
// field from a hot batch using only its name index and the value spans.
func packedProjection(p *logdata.PackedRows, i int, t logdata.Tenant, o ScanOptions) logdata.Row {
	r := p.Rows[i]
	var from, offset uint32
	if i > 0 {
		from = p.Rows[i-1].End
		offset = p.Fields[from-1].End
	}
	width := int(r.End-from) + 2
	if o.Columns != nil {
		width = min(width, len(o.Columns))
	}
	fields := make(map[string]string, width)
	if o.needs("_time") {
		fields["_time"] = logdata.FormatTime(r.Time)
	}
	for _, f := range p.Fields[from:r.End] {
		k := p.Names[f.Name]
		if o.Columns == nil || slices.Contains(o.Columns, k) {
			fields[k] = string(p.Data[offset:f.End])
		}
		if k == "_stream" && o.needs("_stream_id") {
			fields["_stream_id"] = logdata.StreamID(t, string(p.Data[offset:f.End]))
		}
		offset = f.End
	}
	return logdata.Row{Time: r.Time, Fields: fields}
}

// Avoid converting each field to an allocated string for sealing. A
// constant column retains an owned copy of its first value only.
func (c *colBuilder) addBytes(i int, s []byte) {
	if c.last == 0 && i == 0 && len(s) <= 512 {
		c.constant = string(s)
	}
	if !c.varied && (c.last != i || c.constant != string(s)) {
		c.varied = true
	}
	c.data = binary.AppendUvarint(c.data, uint64(i-c.last))
	c.data = binary.AppendUvarint(c.data, uint64(len(s)))
	c.data = append(c.data, s...)
	c.last = i + 1
	c.count++
}
