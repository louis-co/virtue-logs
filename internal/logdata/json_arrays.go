package logdata

import (
	"bytes"
	"encoding/json"
)

const (
	plainScalar uint8 = iota
	escapedString
	canonicalArray
	rewriteArray
	nestedArray
)

// scalarArray checks all elements and separators. Escaped strings must
// pass normalizeScalarArray before acceptance. A compact scalar array has
// the same spelling after a UseNumber round trip unless a string requires
// escaping or unescaping. Decode complex arrays in isolation so the rest
// of the row and batch can stay packed.
func (p *scalarObject) scalarArray() (uint8, bool) {
	opening := p.pos
	p.pos++ // opening bracket
	kind := canonicalArray
	for first := true; ; first = false {
		start := p.pos
		c := p.skip()
		if start != p.pos {
			kind = rewriteArray
		}
		if first && c == ']' {
			p.pos++
			return kind, true
		}
		switch c {
		case '"':
			p.pos++
			text := p.pos
			if !p.quoted() {
				if !p.escapedValue() {
					return 0, false
				}
				// Only the standard JSON decoder may accept escape syntax.
				kind = rewriteArray
			} else if kind == canonicalArray && bytes.IndexAny(p.src[text:p.pos-1], "<>&\u2028\u2029") >= 0 {
				kind = rewriteArray
			}
		case '[', '{':
			return p.decodeNestedArray(opening)
		case 't', 'f', 'n':
			if !p.literal(c) {
				return 0, false
			}
		default:
			if !p.number() {
				return 0, false
			}
		}
		start = p.pos
		end := p.skip()
		if p.pos != start {
			kind = rewriteArray
		}
		switch end {
		case ']':
			p.pos++
			return kind, true
		case ',':
			p.pos++
		default:
			return 0, false
		}
	}
}

// Decode from the opening bracket, including any scalar prefix. InputOffset
// leaves the enclosing object scanner responsible for the next separator.
// Use the same key ordering, duplicate resolution and number spelling as
// decodeJSON followed by Flatten.
func (p *scalarObject) decodeNestedArray(opening int) (uint8, bool) {
	dec := json.NewDecoder(bytes.NewReader(p.src[opening:]))
	dec.UseNumber()
	var values []any
	if err := dec.Decode(&values); err != nil {
		return 0, false
	}
	raw, err := json.Marshal(values)
	if err != nil {
		return 0, false
	}
	p.pos = opening + int(dec.InputOffset())
	p.nestedArrays = append(p.nestedArrays, raw)
	return nestedArray, true
}

// normalizedValues keeps original offsets valid for keys and unchanged
// values. Only this request's private scratch grows. The reader can reuse
// its input immediately and no output batch references the scratch.
func (p *JSONPacker) normalizedValues(scan *scalarObject) []byte {
	src := scan.src
	// Decoding a subarray alone omits enclosing object levels from the
	// standard decoder's depth check. Validate the full line once for
	// inputs large enough to approach its 10,000-level nesting limit.
	if len(scan.nestedArrays) > 0 && len(src) >= 20000 && !json.Valid(src) {
		return nil
	}
	arrays := scan.nestedArrays
	buf := append(p.scratch[:0], src...)
	for i := range scan.count {
		m := &scan.members[i]
		start := len(buf)
		switch m.kind {
		case escapedString:
			buf = appendDecodedString(buf, src[m.v0-1:m.v1+1])
			if buf == nil {
				return nil
			}
		case nestedArray:
			buf = append(buf, arrays[0]...)
			arrays = arrays[1:]
		case rewriteArray:
			raw, err := normalizeScalarArray(src[m.v0:m.v1])
			if err != nil {
				return nil
			}
			buf = append(buf, raw...)
		default:
			continue
		}
		m.v0, m.v1 = uint32(start), uint32(len(buf))
	}
	if cap(buf) <= 64<<10 {
		p.scratch = buf[:0]
	}
	return buf
}

func normalizeScalarArray(raw []byte) ([]byte, error) {
	// With no escapes in any element, compacting and applying JSON's
	// standard HTML escaping is sufficient. RawMessage does both without
	// allocating a slice of boxed numbers, strings and booleans.
	if bytes.IndexByte(raw, '\\') < 0 {
		return json.Marshal(json.RawMessage(raw))
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var values []any
	if err := dec.Decode(&values); err != nil {
		return nil, err
	}
	return json.Marshal(values)
}

// appendDecodedString handles the eight single-character JSON escapes.
// The scanner found the closing quote but did not validate text after the
// first backslash. Reject raw controls throughout. Let encoding/json handle
// Unicode escapes, including unpaired surrogate replacement.
func appendDecodedString(dst, quoted []byte) []byte {
	start := len(dst)
	raw := quoted[1 : len(quoted)-1]
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if c < 0x20 || c == '"' {
			return nil
		}
		if c == '\\' {
			i++
			if i == len(raw) {
				return nil
			}
			switch raw[i] {
			case '"', '\\', '/':
				c = raw[i]
			case 'b':
				c = '\b'
			case 'f':
				c = '\f'
			case 'n':
				c = '\n'
			case 'r':
				c = '\r'
			case 't':
				c = '\t'
			case 'u':
				var text string
				if err := json.Unmarshal(quoted, &text); err != nil {
					return nil
				}
				return append(dst[:start], text...)
			default:
				return nil
			}
		}
		dst = append(dst, c)
	}
	return dst
}
