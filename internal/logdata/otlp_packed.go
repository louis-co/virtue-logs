package logdata

import (
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

// OTLPPacker receives assignments from the same OTLP mapper as ordinary
// rows. Each scope has a reusable template of resource and scope fields.
// Replacement is by complete key, including the configured prefix.
type OTLPPacker struct {
	PackedBuilder
	Clock            func() time.Time
	DefaultMsg       string
	MaxFields        int
	columns          map[string]*otlpColumn
	template, fields []otlpCell
	generation       uint64
}

type otlpColumn struct {
	name       string
	generation uint64
	id         uint32 // only valid within one output batch
	pos        int
	base       bool
	kind       uint8
}

const (
	otlpUserField = iota
	otlpMessage
	otlpDropped
	otlpStreamID
)

type otlpCell struct {
	col   *otlpColumn
	value string
}

func (p *OTLPPacker) Take() *PackedRows {
	for _, c := range p.columns {
		c.id = 0
	}
	return p.PackedBuilder.Take()
}

func (p *OTLPPacker) column(name string) *otlpColumn {
	c := p.columns[name]
	if c != nil {
		return c
	}
	if len(p.columns) >= 4096 || len(name) == 0 || len(name) > 128 || !utf8.ValidString(name) {
		return nil
	}
	c = &otlpColumn{name: strings.Clone(name)}
	switch name {
	case "_time", "_stream":
		c.kind = otlpDropped
	case "_stream_id":
		c.kind = otlpStreamID
	case "_msg":
		c.kind = otlpMessage
	}
	p.columns[c.name] = c
	return c
}

// Scope prepares the next scope. Failure leaves general mapping available.
func (p *OTLPPacker) Scope(base map[string]string) bool {
	for _, v := range p.template {
		v.col.base = false
	}
	p.template = p.template[:0]
	if len(base) > p.MaxFields+2 {
		return false
	}
	if p.columns == nil {
		p.columns = make(map[string]*otlpColumn, len(base)+8)
	}
	for k, v := range base {
		c := p.column(k)
		if c == nil {
			return false
		}
		c.base, c.pos = true, len(p.template)
		p.template = append(p.template, otlpCell{c, v})
	}
	return true
}

// Begin resets record-specific assignments, including overrides of base
// values. A prior record's fields are unreachable through Get.
func (p *OTLPPacker) Begin() {
	p.generation++
	p.fields = append(p.fields[:0], p.template...)
}

func (p *OTLPPacker) Set(key, value string) bool {
	c := p.column(key)
	if c == nil {
		return false
	}
	if c.base || c.generation == p.generation {
		p.fields[c.pos].value = value
		return true
	}
	c.generation, c.pos = p.generation, len(p.fields)
	p.fields = append(p.fields, otlpCell{c, value})
	return true
}

func (p *OTLPPacker) Get(key string) string {
	if c := p.columns[key]; c != nil && (c.base || c.generation == p.generation) {
		return p.fields[c.pos].value
	}
	return ""
}

// Materialize transfers the mapped fields to the ordinary normalizer. It
// doesn't replay the mapper, which could fire collision hooks twice.
func (p *OTLPPacker) Materialize() map[string]string {
	f := make(map[string]string, len(p.fields)+4)
	for _, v := range p.fields {
		f[v.col.name] = v.value
	}
	return f
}

// Append validates the complete record before consuming a clock reading or
// modifying the output. A false result requests ordinary normalization.
func (p *OTLPPacker) Append(ts int64, stream string, remaining int) (size int, handled bool, err error) {
	count, nameBytes, valueBytes := 0, 0, 0
	msg := p.DefaultMsg
	for _, cell := range p.fields {
		c, v := cell.col, cell.value
		if c.kind == otlpDropped {
			continue
		}
		count++
		if v == "" {
			continue
		}
		if !utf8.ValidString(v) {
			return 0, false, nil
		}
		switch c.kind {
		case otlpMessage:
			msg = v
		case otlpUserField:
			nameBytes += len(c.name) + fieldOverhead
			valueBytes += len(v)
		}
	}
	// The ordinary normalizer checks this before removing empty values
	// and replacing any supplied _stream_id.
	if count > p.MaxFields {
		return 0, false, nil
	}
	if ts == 0 {
		ts = p.Clock().UnixNano()
	}
	size = FieldStats{userBytes: nameBytes + valueBytes}.Size(msg, "", stream, "") + FormatTimeLen(ts) + StreamIDLen
	if size > 2<<20 {
		return 0, true, fmt.Errorf("log entry exceeds 2 MiB")
	}
	if p.data.Names == nil {
		p.reserveRows(remaining, valueBytes+len(msg)+len(stream), count)
	}
	data, spans := p.data.Data, p.data.Fields
	for _, cell := range p.fields {
		c, v := cell.col, cell.value
		if c.kind != otlpUserField || v == "" {
			continue
		}
		if c.id == 0 {
			c.id = uint32(len(p.data.Names))
			p.data.Names = append(p.data.Names, c.name)
		}
		data = append(data, v...)
		spans = append(spans, PackedField{Name: c.id, End: uint32(len(data))})
	}
	data = append(data, msg...)
	spans = append(spans, PackedField{Name: 0, End: uint32(len(data))})
	data = append(data, stream...)
	spans = append(spans, PackedField{Name: 1, End: uint32(len(data))})
	p.data.Data, p.data.Fields = data, spans
	p.data.Rows = append(p.data.Rows, PackedRow{Time: ts, End: uint32(len(spans)), Size: uint32(size)})
	return size, true, nil
}
