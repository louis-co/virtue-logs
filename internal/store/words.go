package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"hash/maphash"
	"sync"
)

// A word column retains the separators, including empty words at the
// boundaries. Code 0 ends a value and 255 reads a literal. The other
// codes name entries in a block-local dictionary. Each code is stored
// in the lane of its predecessor so recurring phrases compress together.
// Every value starts and ends at zero, so the frequency of each code
// tells the decoder its lane size without a separate offsets table.
const (
	wordEnd       = 0
	wordLiteral   = 255
	wordSparse    = 0x80
	maxWordValue  = 4096
	maxWordCodes  = 32 * maxBlockRows
	maxWordColumn = 1 << 20
)

var (
	wordPool = sync.Pool{New: func() any { return new(wordBuilder) }}
	errWords = errors.New("invalid word column")
)

type wordBuilder struct {
	slots    [1024]byte
	seen     [64]uint64
	entries  [255]dictEntry
	codes    [maxWordCodes]byte
	literals [48 << 10]byte
}

// Probe only a bounded number of slots. An unrecognized word can always
// be stored verbatim. Give short words priority and reserve some slots
// for repetitions so one-off addresses or IDs cannot crowd out the vocabulary.
func (b *wordBuilder) lookup(src []byte, start, n int, count *byte) byte {
	val := src[start : start+n]
	h := maphash.Bytes(dictLongSeed, val)
	for i := 0; i < 8; i++ {
		slot := &b.slots[(h+uint64(i))&1023]
		id := *slot
		if id == 0 {
			if *count == 254 {
				break
			}
			if n > 12 || *count >= 208 {
				a := &b.seen[h>>6&63]
				mask := uint64(1) << (h & 63)
				if *a&mask == 0 {
					*a |= mask
					break
				}
			}
			*count++
			*slot = *count
			b.entries[*count] = dictEntry{off: uint32(start), n: uint32(n)}
			return *count
		}
		e := b.entries[id]
		if int(e.n) == n && bytes.Equal(src[e.off:e.off+e.n], val) {
			return id
		}
	}
	return wordLiteral
}

func wordSeparator(c *colBuilder, rows int) byte {
	if c.count < 256 || c.count > rows || rows > maxBlockRows || len(c.data) < c.count*14 || len(c.data) > maxWordColumn {
		return 0
	}
	data := c.data
	var space, slash int
	const samples = 24
	for range samples {
		_, a := binary.Uvarint(data)
		v, b := binary.Uvarint(data[a:])
		if v > maxWordValue {
			return 0
		}
		word := data[a+b : a+b+int(v)]
		space += bytes.Count(word, []byte(" "))
		slash += bytes.Count(word, []byte("/"))
		data = data[a+b+int(v):]
	}
	// Mixed separators tend to produce many distinct codes and literals.
	if space >= 2*samples && space >= 3*slash {
		return ' '
	}
	if slash >= 2*samples && slash >= 3*space {
		return '/'
	}
	return 0
}

func (c *colBuilder) wordValues(rows int) []byte {
	sep := wordSeparator(c, rows)
	if sep == 0 {
		return nil
	}
	b := wordPool.Get().(*wordBuilder)
	defer wordPool.Put(b)
	clear(b.slots[:])
	clear(b.seen[:])
	literals := b.literals[:0]
	var size [256]int
	var presence [(maxBlockRows + 7) / 8]byte
	var count byte
	var n, dictBytes, row int
	for data := c.data; len(data) > 0; {
		skip, a := binary.Uvarint(data)
		l, k := binary.Uvarint(data[a:])
		if l > maxWordValue {
			return nil
		}
		row += int(skip)
		presence[row>>3] |= 1 << (row & 7)
		row++
		data = data[a+k:]
		start := len(c.data) - len(data)
		value := data[:l]
		data = data[l:]
		for {
			if n >= len(b.codes)-1 {
				return nil
			}
			width := bytes.IndexByte(value, sep)
			if width < 0 {
				width = len(value)
			}
			before := count
			id := b.lookup(c.data, start, width, &count)
			if id == wordLiteral {
				literals = binary.AppendUvarint(literals, uint64(width))
				literals = append(literals, value[:width]...)
			} else if count != before {
				dictBytes += uvarintLen(uint64(width)) + width
			}
			b.codes[n] = id
			size[id]++
			n++
			if width == len(value) {
				break
			}
			value = value[width+1:]
			start += width + 1
		}
		b.codes[n] = wordEnd
		n++
		if len(literals) > len(c.data)*2/3 {
			return nil
		}
	}
	size[0] = c.count
	mask := presence[:0]
	if c.count != rows {
		mask = presence[:(rows+7)/8]
		sep |= wordSparse
	}
	capacity := 6 + uvarintLen(uint64(n)) + len(mask) + dictBytes + len(literals) + n
	if capacity > len(c.data)*7/10 {
		return nil
	}
	out := make([]byte, 0, capacity)
	out = append(out, sep, count)
	out = binary.LittleEndian.AppendUint32(out, crc32.Checksum(c.data, crcTable))
	out = binary.AppendUvarint(out, uint64(n))
	out = append(out, mask...)
	for _, e := range b.entries[1 : 1+int(count)] {
		out = binary.AppendUvarint(out, uint64(e.n))
		out = append(out, c.data[e.off:e.off+e.n]...)
	}
	out = append(out, literals...)
	begin := len(out)
	out = out[:begin+n]
	offset := begin
	for i, width := range size {
		size[i] = offset
		offset += width
	}
	var prev byte
	for _, id := range b.codes[:n] {
		out[size[prev]] = id
		size[prev]++
		prev = id
	}
	return out
}

// Split the bounded header, optional presence bits, sequential dictionary
// and literal strings, and the final predecessor lanes.
func splitWords(raw []byte, rows int) (mask, terms, codes []byte, ok bool) {
	if len(raw) < 7 || rows < 1 || rows > maxBlockRows || raw[1] == 0 || raw[1] == wordLiteral {
		return
	}
	if sep := raw[0] &^ wordSparse; sep != ' ' && sep != '/' {
		return
	}
	n, k := binary.Uvarint(raw[6:])
	if k <= 0 || n == 0 || n > maxWordCodes {
		return
	}
	off := 6 + k
	if raw[0]&wordSparse != 0 {
		end := off + (rows+7)/8
		if end > len(raw) {
			return
		}
		mask = raw[off:end]
		if rows&7 != 0 && mask[len(mask)-1]>>(rows&7) != 0 {
			return nil, nil, nil, false
		}
		off = end
	}
	if int(n) > len(raw)-off {
		return nil, nil, nil, false
	}
	end := len(raw) - int(n)
	return mask, raw[off:end], raw[end:], true
}

func nextWord(p []byte) (value, rest []byte, ok bool) {
	n, k := binary.Uvarint(p)
	if k <= 0 || n > maxWordValue || int(n) > len(p)-k {
		return
	}
	return p[k : k+int(n)], p[k+int(n):], true
}

func (c column) expandWords(raw []byte, rows int) ([]byte, error) {
	mask, p, codes, ok := splitWords(raw, rows)
	if !ok || c.expanded > maxWordColumn || len(raw) >= int(c.expanded) {
		return nil, errWords
	}
	sep := raw[0] &^ wordSparse
	var dict [255][]byte
	for i := 1; i <= int(raw[1]); i++ {
		dict[i], p, ok = nextWord(p)
		if !ok {
			return nil, errWords
		}
	}
	var cursor, limit [256]int
	for _, id := range codes {
		limit[id]++
	}
	if limit[0] == 0 || limit[0] > rows {
		return nil, errWords
	}
	offset := 0
	for i, size := range limit {
		cursor[i] = offset
		offset += size
		limit[i] = offset
	}
	out := make([]byte, 0, c.expanded)
	var line [maxWordValue]byte
	used, skip := 0, 0
	for row := range rows {
		if mask != nil && mask[row>>3]&(1<<(row&7)) == 0 {
			skip++
			continue
		}
		var prev byte
		buf := line[:0]
		for {
			pos := cursor[prev]
			if pos >= limit[prev] {
				return nil, errWords
			}
			id := codes[pos]
			cursor[prev]++
			used++
			if id == wordEnd {
				if prev == wordEnd {
					return nil, errWords
				}
				break
			}
			if prev != wordEnd {
				if len(buf) == len(line) {
					return nil, errWords
				}
				buf = append(buf, sep)
			}
			var word []byte
			if id == wordLiteral {
				word, p, ok = nextWord(p)
				if !ok {
					return nil, errWords
				}
			} else if id <= raw[1] {
				word = dict[id]
			} else {
				return nil, errWords
			}
			if len(word) > len(line)-len(buf) {
				return nil, errWords
			}
			buf = append(buf, word...)
			prev = id
		}
		if len(buf)+uvarintLen(uint64(skip))+uvarintLen(uint64(len(buf))) > cap(out)-len(out) {
			return nil, errWords
		}
		out = binary.AppendUvarint(out, uint64(skip))
		out = binary.AppendUvarint(out, uint64(len(buf)))
		out = append(out, buf...)
		skip = 0
	}
	if used != len(codes) || len(p) != 0 || len(out) != int(c.expanded) || crc32.Checksum(out, crcTable) != binary.LittleEndian.Uint32(raw[2:]) {
		return nil, errWords
	}
	return out, nil
}
