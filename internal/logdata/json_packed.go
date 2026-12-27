package logdata

import (
	"fmt"
	"slices"
	"strconv"
	"time"
	"unicode/utf8"
)

// JSONPackOptions is the subset of normalization that can be applied directly
// to verified scalar spans. Alias lists and forced fields use the map decoder.
type JSONPackOptions struct {
	MsgField, TimeField, DefaultMsg string
	StreamFields                    []string
	Clock                           func() time.Time
	MaxFields                       int
	ContentLength                   int64 // capacity hint only
}

const (
	maxPackColumns = 4096
	maxPackLabels  = 32
)

type packedColumn struct {
	name               string
	parent             *packedColumn
	id                 uint32 // ordinary fields start at 2, assigned on first output
	seen               uint32
	start, kind, label uint8
}

const (
	columnValue = iota
	columnMessage
	columnTime
	columnDiscard
	columnReserved
)

type packLabel struct {
	name   string
	prefix []byte
}

// JSONPacker belongs to one request. Neither a hash nor a field position is
// sufficient evidence of a match. Every name is verified, including its full
// parent path, before any instructions from an earlier row are reused.
type JSONPacker struct {
	PackedBuilder
	opts       JSONPackOptions
	labels     []packLabel
	index      map[string]*packedColumn
	position   [scalarMembers]*packedColumn
	generation uint32
	scratch    []byte
}

// NewJSONPacker returns nil when options require general normalization.
func NewJSONPacker(o JSONPackOptions) *JSONPacker {
	if o.Clock == nil || o.DefaultMsg == "" || !utf8.ValidString(o.DefaultMsg) ||
		len(o.StreamFields) > maxPackLabels ||
		o.MsgField != "" && o.MsgField == o.TimeField ||
		o.MsgField == "_time" || o.TimeField == "_msg" ||
		o.MsgField == "_stream" || o.TimeField == "_stream" ||
		o.MsgField == "_stream_id" || o.TimeField == "_stream_id" {
		return nil
	}
	if o.TimeField == "" {
		o.TimeField = "_time"
	}
	if o.MaxFields <= 0 {
		o.MaxFields = 1000
	}
	keys := slices.Clone(o.StreamFields)
	slices.Sort(keys)
	p := &JSONPacker{opts: o}
	for _, k := range slices.Compact(keys) {
		// A stream over the final message also depends on alias/default rules.
		if k == "_msg" || k == "" || len(k) > 128 {
			return nil
		}
		p.labels = append(p.labels, packLabel{k, appendLabelName(nil, k)})
	}
	return p
}

// Take clears the positional keys when their dictionary is detached.
func (p *JSONPacker) Take() *PackedRows {
	p.index = nil
	clear(p.position[:])
	return p.PackedBuilder.Take()
}

func (p *JSONPacker) column(i int, parent *packedColumn, key []byte) *packedColumn {
	start := 0
	if parent != nil {
		start = len(parent.name) + 1
	}
	if start+len(key) > 128 {
		return nil
	}
	var tmp [128]byte
	if parent != nil {
		key = append(append(append(tmp[:0], parent.name...), '.'), key...)
	}
	c := p.index[string(key)]
	if c == nil {
		if len(p.index) >= maxPackColumns {
			return nil
		}
		c = &packedColumn{name: string(key), parent: parent, start: uint8(start)}
		switch c.name {
		case "_msg", p.opts.MsgField:
			c.kind = columnMessage
		case p.opts.TimeField:
			c.kind = columnTime
		case "_time":
			// A different selector owns the timestamp. The canonical
			// field will be generated from that value or receipt time.
			c.kind = columnDiscard
		case "_stream", "_stream_id":
			c.kind = columnReserved
		default:
			for j, k := range p.labels {
				if k.name == c.name {
					c.label = uint8(j + 1)
					break
				}
			}
		}
		p.index[c.name] = c
	}
	p.position[i] = c
	return c
}

func (p *JSONPacker) reserve(inputBytes, dataBytes, fields int) {
	// A content length can describe compressed data, or be absent altogether.
	// Bound initial reservations and let append handle changing event shapes.
	n := 64
	if p.opts.ContentLength > 0 {
		n = int(min(int64(1024), p.opts.ContentLength/int64(inputBytes)))
		n = min(1024, max(1, n+n/8))
	}
	p.reserveRows(n, dataBytes, fields)
}

// Append reports the exact normalized size and whether it handled the line.
// A false result leaves previous rows intact and does not consume a clock
// reading. The caller must try the authoritative decoder on the same bytes.
func (p *JSONPacker) Append(src []byte) (size int, handled bool, err error) {
	if len(src) > 2<<20 || !utf8.Valid(src) {
		return 0, false, nil
	}
	scan := scalarObject{src: src, columns: &p.position}
	if !scan.object(0) || scan.skip() != 0 || scan.pos != len(src) || scan.values > p.opts.MaxFields {
		return 0, false, nil
	}
	inputBytes := len(src)
	if scan.rewrite {
		src = p.normalizedValues(&scan)
		if src == nil {
			return 0, false, nil
		}
	}

	if p.index == nil {
		p.index = make(map[string]*packedColumn, scan.count)
	}
	p.generation++
	if p.generation == 0 {
		for _, col := range p.index {
			col.seen = 0
		}
		p.generation++
	}
	var paths [scalarDepth + 1]*packedColumn
	var labels [maxPackLabels]uint8
	var rawTime, msg []byte
	var nameBytes, valueBytes int
	for i := range scan.count {
		m := &scan.members[i]
		c := p.position[i]
		if !m.knownKey || c.parent != paths[m.depth] {
			c = p.column(i, paths[m.depth], src[m.k0:m.k1])
		}
		// Identical siblings necessarily share the same full path. Mark even
		// objects, nulls and empty strings, as duplicates of these can remove
		// earlier fields under the general decoder's last-key-wins rule.
		if c == nil || c.kind == columnReserved || c.seen == p.generation {
			return 0, false, nil
		}
		c.seen = p.generation
		if m.object {
			if c.kind != columnValue {
				return 0, false, nil
			}
			paths[m.depth+1] = c
			continue
		}
		if m.v0 >= m.v1 {
			continue
		}
		v := src[m.v0:m.v1]
		switch c.kind {
		case columnMessage:
			if msg != nil { // both a configured alias and _msg
				return 0, false, nil
			}
			msg = v
		case columnTime:
			rawTime = v
		case columnDiscard:
			continue
		default:
			nameBytes += len(c.name) + fieldOverhead
			valueBytes += len(v)
			if c.label != 0 {
				labels[c.label-1] = uint8(i + 1)
			}
		}
	}
	ts, err := ParseTime(string(rawTime), p.opts.Clock())
	if err != nil {
		return 0, true, err
	}
	var buf [256]byte
	stream := append(buf[:0], '{')
	for i, k := range p.labels {
		if labels[i] == 0 {
			continue
		}
		if len(stream) > 1 {
			stream = append(stream, ',')
		}
		m := &scan.members[labels[i]-1]
		stream = append(stream, k.prefix...)
		if m.kind == plainScalar {
			stream = appendPackedLabel(stream, src[m.v0:m.v1])
		} else {
			// Array syntax and decoded escapes can contain quotes, controls
			// or backslashes even when every byte is ASCII.
			stream = strconv.AppendQuote(stream, string(src[m.v0:m.v1]))
		}
	}
	stream = append(stream, '}')
	msgLen := len(msg)
	if msg == nil {
		msgLen = len(p.opts.DefaultMsg)
	}
	valueBytes += len(stream) + msgLen
	size = FieldStats{userBytes: nameBytes}.Size("", "", "", "") + valueBytes + FormatTimeLen(ts) + StreamIDLen
	if size > 2<<20 {
		return 0, true, fmt.Errorf("log entry exceeds 2 MiB")
	}

	// The entire row is verified. Only now may its names and bytes become
	// visible to the sink. Normalized spans keep exact numeric spellings.
	if p.data.Names == nil {
		p.reserve(inputBytes, valueBytes, scan.values)
	}
	// Estimate the next batch from the remaining input, not the original
	// request. Counting one LF per accepted line is a hint only, since the
	// request may have CRLF, skipped records or a compressed wire length.
	if p.opts.ContentLength > 0 {
		p.opts.ContentLength -= int64(inputBytes) + 1
	}
	data, fields := p.data.Data, p.data.Fields
	for i := range scan.count {
		m := &scan.members[i]
		if m.v0 >= m.v1 {
			continue
		}
		c := p.position[i]
		if c.kind != columnValue {
			continue
		}
		if c.id == 0 {
			c.id = uint32(len(p.data.Names))
			p.data.Names = append(p.data.Names, c.name)
		}
		data = append(data, src[m.v0:m.v1]...)
		fields = append(fields, PackedField{Name: c.id, End: uint32(len(data))})
	}
	if msg == nil {
		data = append(data, p.opts.DefaultMsg...)
	} else {
		data = append(data, msg...)
	}
	fields = append(fields, PackedField{Name: 0, End: uint32(len(data))})
	data = append(data, stream...)
	fields = append(fields, PackedField{Name: 1, End: uint32(len(data))})
	p.data.Data, p.data.Fields = data, fields
	p.data.Rows = append(p.data.Rows, PackedRow{Time: ts, End: uint32(len(fields)), Size: uint32(size)})
	return size, true, nil
}

// Unescaped JSON spans contain neither quote, backslash nor control bytes.
// Every remaining printable ASCII byte has the same spelling in a Go-quoted
// label. Use the standard formatter for DEL, Unicode and non-printing runes.
func appendPackedLabel(dst, raw []byte) []byte {
	for _, c := range raw {
		if c >= 0x7f {
			return strconv.AppendQuote(dst, string(raw))
		}
	}
	dst = append(dst, '"')
	dst = append(dst, raw...)
	return append(dst, '"')
}
