package store

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"math/bits"
	"slices"
)

// Many emitters log a formatted line and also send its arguments as
// structured fields. Only use a same-row field when the bytes actually
// match. No lookup by stream, tenant, field name convention or time.
const (
	maxMessageColumns  = 64
	maxMessageArgs     = 12
	maxMessagePatterns = 192
	maxMessageBytes    = 2048
)

func messageSource(name string) bool {
	return name != "_msg" && name != "_stream" && name != "_time" && name != "_stream_id"
}

type messageArg struct {
	before []byte
	first  []byte // only during encoding, nil once the field varies
	col    byte
}

type messagePattern struct {
	args []messageArg
	tail []byte
}

// The builder has already checked density. Each column advances at most
// once per row regardless of how many candidate patterns the row visits.
type messageCursor struct {
	data, value []byte
	next        int
}

func (c *messageCursor) at(i int) []byte {
	for c.next <= i {
		c.value = nextDense(&c.data)
		c.next++
	}
	return c.value
}

func (p messagePattern) matches(text []byte, inputs *[maxMessageColumns]messageCursor, row int) bool {
	for _, a := range p.args {
		if !bytes.HasPrefix(text, a.before) {
			return false
		}
		text = text[len(a.before):]
		x := inputs[a.col].at(row)
		if !bytes.HasPrefix(text, x) {
			return false
		}
		text = text[len(x):]
	}
	if !bytes.Equal(text, p.tail) {
		return false
	}
	for i := range p.args {
		a := &p.args[i]
		if a.first != nil && !bytes.Equal(a.first, inputs[a.col].value) {
			a.first = nil
		}
	}
	return true
}

// A value can happen to match a literal (e.g. a service name in a
// fixed URL). Fold slots which never vary back into the literal, so
// readers do not need to fetch an unrelated column. All slices refer
// to consecutive spans in the original sample.
func (p *messagePattern) foldConstants() uint64 {
	var refs uint64
	var prefix []byte
	args := p.args[:0]
	for _, a := range p.args {
		if prefix != nil {
			a.before = prefix[:len(prefix)+len(a.before)]
			prefix = nil
		}
		if a.first != nil {
			prefix = a.before[:len(a.before)+len(a.first)]
			continue
		}
		refs |= 1 << a.col
		args = append(args, a)
	}
	p.args = args
	if prefix != nil {
		p.tail = prefix[:len(prefix)+len(p.tail)]
	}
	return refs
}

// Infer a pattern on a miss. Prefer the longest value starting at the
// same position. A short numeric value inside another number is a poor
// predictor for the next row. All constant bytes remain literal.
func learnMessage(text []byte, inputs *[maxMessageColumns]messageCursor, fields uint64, row int) messagePattern {
	type span struct {
		start, end int
		col        byte
	}
	var storage [maxMessageColumns]span
	spans := storage[:0]
	for fields != 0 {
		j := bits.TrailingZeros64(fields)
		fields &= fields - 1
		x := inputs[j].at(row)
		if len(x) == 0 || len(x) > len(text) {
			continue
		}
		start := bytes.Index(text, x)
		if start < 0 {
			continue
		}
		end := start + len(x)
		if digit(x[0]) && start > 0 && digit(text[start-1]) || digit(x[len(x)-1]) && end < len(text) && digit(text[end]) {
			continue
		}
		spans = append(spans, span{start, end, byte(j)})
	}
	slices.SortFunc(spans, func(a, b span) int {
		if a.start != b.start {
			return a.start - b.start
		}
		if a.end != b.end {
			return b.end - a.end
		}
		return int(a.col) - int(b.col)
	})
	var p messagePattern
	pos := 0
	for _, s := range spans {
		if s.start < pos {
			continue
		}
		p.args = append(p.args, messageArg{before: text[pos:s.start], first: text[s.start:s.end], col: s.col})
		pos = s.end
		if len(p.args) == maxMessageArgs {
			break
		}
	}
	p.tail = text[pos:]
	return p
}

func digit(c byte) bool { return c-'0' < 10 }

// The prefix index is a bounded speedup, not a correctness condition.
// Patterns starting with a field go in the catch-all chain.
func messageBucket(v []byte) byte {
	if len(v) < 4 {
		return 0
	}
	return byte(1 + ((uint32(binary.LittleEndian.Uint32(v)) * 0x9e3779b9) >> 25))
}

func (c *colBuilder) messageValues(n int, names []string, cols map[string]*colBuilder) ([]byte, uint64) {
	if n < 256 || n > maxBlockRows || c.count != n || c.last != n || !c.varied || len(names) > maxMessageColumns || len(c.data) < 16*n {
		return nil, 0
	}
	var inputs [maxMessageColumns]messageCursor
	var fields uint64
	for i, k := range names {
		v := cols[k]
		if messageSource(k) && v.count == n && v.last == n && v.varied && len(v.data) > 0 {
			inputs[i].data = v.data
			fields |= 1 << i
		}
	}
	if fields == 0 {
		return nil, 0
	}
	var codes [maxBlockRows]byte
	var heads [129]byte
	var links [maxMessagePatterns]byte
	patterns := make([]messagePattern, 0, 16)
	var refs uint64
	data := c.data
	dynamicRows, attempts, learnBytes := 0, 0, 0
	for i := range n {
		msg := nextDense(&data)
		if len(msg) == 0 || len(msg) > maxMessageBytes {
			return nil, 0
		}
		// Abandon noisy input after a small sample. Cap total
		// matching work even if many patterns share a prefix.
		if i == 64 && (len(patterns) > 48 || dynamicRows < 16) {
			return nil, 0
		}
		id := byte(0)
		for bucket := messageBucket(msg); ; bucket = 0 {
			for id = heads[bucket]; id != 0; id = links[id-1] {
				attempts++
				if attempts > 32*n {
					return nil, 0
				}
				if patterns[id-1].matches(msg, &inputs, i) {
					break
				}
			}
			if id != 0 || bucket == 0 {
				break
			}
		}
		if id == 0 {
			learnBytes += len(msg) * bits.OnesCount64(fields)
			if len(patterns) >= min(n/4, maxMessagePatterns) || learnBytes > 4<<20 {
				return nil, 0
			}
			p := learnMessage(msg, &inputs, fields, i)
			prefix := p.tail
			if len(p.args) != 0 {
				prefix = p.args[0].before
			}
			bucket := messageBucket(prefix)
			patterns = append(patterns, p)
			id = byte(len(patterns))
			links[id-1] = heads[bucket]
			heads[bucket] = id
		}
		codes[i] = id - 1
		if len(patterns[id-1].args) > 0 {
			dynamicRows++
		}
	}
	for i := range patterns {
		refs |= patterns[i].foldConstants()
	}
	if refs == 0 || dynamicRows < n/2 {
		return nil, 0
	}
	out := binary.LittleEndian.AppendUint32(nil, crc32.Checksum(c.data, crcTable))
	out = append(out, byte(len(patterns)))
	for _, p := range patterns {
		out = append(out, byte(len(p.args)))
		for _, a := range p.args {
			out = binary.AppendUvarint(out, uint64(len(a.before)))
			out = append(out, a.before...)
			out = append(out, a.col)
		}
		out = binary.AppendUvarint(out, uint64(len(p.tail)))
		out = append(out, p.tail...)
	}
	width := bits.Len(uint(len(patterns) - 1))
	if width != 0 {
		var pos int
		out, pos = tplGrowZero(out, (width*n+7)/8)
		tplPackByteCodes(out[pos:], codes[:n], width)
	}
	if len(out) > len(c.data)/8 {
		return nil, 0
	}
	return out, refs
}
