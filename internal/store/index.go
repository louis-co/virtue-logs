package store

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// OVL3 and later use two contiguous ranges before the compressed index. Data columns
// occupy [0, dataEnd), followed by the optional text filters in the same
// order. Both offsets are implicit. A reader must consume both ranges exactly.
// Small dictionary filters are inline, so an enum lookup needs no extra I/O.
const (
	indexPlain = iota
	indexConstant
	indexDictionary
	indexInteger
	indexDelta
	indexHex
	indexTemplate
	indexStream
	indexMessage
	indexMapped
	indexTyped
	indexWords
)

// Prevent a small, damaged index from requesting a huge slice of blocks or
// columns. Budget at least 128 bytes per column and 80 bytes per block, in
// addition to the bound on the decompressed index itself.
const (
	maxIndexBlocks  = maxIndexSize / 80
	maxIndexColumns = 3 * maxIndexSize / 128
)

var errIndex = errors.New("invalid part index")

func appendIndexString(b []byte, s string) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

func (w *partWriter) encodeIndex() ([]byte, error) {
	if len(w.blocks) == 0 || len(w.blocks) > maxIndexBlocks {
		return nil, errIndex
	}
	dst := binary.AppendUvarint(nil, uint64(w.pos))
	dst = binary.AppendUvarint(dst, uint64(len(w.blocks)))
	names := make(map[string]uint64)
	filters := bufio.NewWriterSize(w.f, 32<<10)
	offset, filterAt := int64(0), w.pos
	remaining := maxIndexColumns
	for _, b := range w.blocks {
		remaining -= len(b.Columns)
		if remaining < 0 || b.SourceBytes < 0 {
			return nil, errIndex
		}
		dst = binary.AppendUvarint(dst, uint64(b.Tenant.Account))
		dst = binary.AppendUvarint(dst, uint64(b.Tenant.Project))
		dst = binary.LittleEndian.AppendUint64(dst, uint64(b.First))
		dst = binary.AppendUvarint(dst, uint64(b.Last)-uint64(b.First))
		dst = binary.AppendUvarint(dst, uint64(b.Rows))
		dst = binary.AppendUvarint(dst, uint64(b.SourceBytes))
		dst = binary.AppendUvarint(dst, uint64(len(b.Columns)))
		for i := range b.Columns {
			c := &b.Columns[i]
			if len(dst) > maxIndexSize {
				return nil, errors.New("part index too large")
			}
			id := names[c.Name]
			dst = binary.AppendUvarint(dst, id)
			if id == 0 {
				names[c.Name] = uint64(len(names) + 1)
				dst = appendIndexString(dst, c.Name)
			}
			if c.Const != "" {
				dst = appendIndexString(append(dst, indexConstant), c.Const)
				continue
			}
			if c.codec == indexStream {
				dst = append(dst, indexStream, byte(len(b.labels)))
				dst = binary.AppendUvarint(dst, uint64(c.expanded))
				for _, k := range b.labels {
					dst = appendIndexString(dst, k)
				}
				continue
			}
			if c.Offset != offset {
				return nil, errors.New("non-contiguous column range")
			}
			offset += int64(c.Packed)
			switch {
			case c.DictItems != 0:
				if c.codec == indexMapped {
					dst = append(dst, indexMapped, c.sourceLabel, c.DictItems)
				} else {
					dst = append(dst, indexDictionary, c.DictItems)
				}
				dst = binary.AppendUvarint(dst, uint64(c.DictBytes))
				dst = binary.AppendUvarint(dst, uint64(len(c.Filter)))
				dst = append(dst, c.Filter...)
			case c.Integer != nil:
				tag := byte(indexInteger)
				if c.Integer.Delta {
					tag = indexDelta
				}
				dst = append(dst, tag)
				dst = binary.AppendUvarint(dst, c.Integer.Min)
				dst = binary.AppendUvarint(dst, c.Integer.Max-c.Integer.Min)
			default:
				dst = append(dst, c.codec)
				if c.codec != indexPlain {
					dst = binary.AppendUvarint(dst, uint64(c.expanded))
				}
				if c.codec == indexMessage {
					dst = binary.AppendUvarint(dst, b.messageRefs)
				}
				if c.codec == indexHex {
					if c.hex != nil {
						dst = append(dst, c.hex.size, c.hex.start)
						dst = binary.AppendUvarint(dst, c.hex.lo)
						dst = binary.AppendUvarint(dst, c.hex.hi-c.hex.lo)
					} else {
						dst = append(dst, 0)
					}
				}
				dst = binary.AppendUvarint(dst, uint64(len(c.Filter)))
				if len(c.Filter) > 0 {
					if len(c.Filter) > maxTokenFilterBytes {
						return nil, errIndex
					}
					c.filterAt, c.filterSize = filterAt, uint32(len(c.Filter))
					c.filterCRC = crc32.Checksum(c.Filter, crcTable)
					dst = binary.LittleEndian.AppendUint32(dst, c.filterCRC)
					if _, err := filters.Write(c.Filter); err != nil {
						return nil, err
					}
					filterAt += int64(len(c.Filter))
					c.Filter = nil
				}
			}
			dst = binary.AppendUvarint(dst, uint64(c.Packed))
			dst = binary.AppendUvarint(dst, uint64(c.Raw-c.Packed))
			dst = binary.LittleEndian.AppendUint32(dst, c.CRC)
		}
	}
	if offset != w.pos {
		return nil, errIndex
	}
	return dst, filters.Flush()
}

type indexCursor struct {
	b   []byte
	bad bool
}

// Once an operation fails all subsequent reads yield zero or nil. Every
// length is checked before converting to int or reserving memory.
func (r *indexCursor) take(n int) []byte {
	if r.bad || n < 0 || n > len(r.b) {
		r.bad = true
		return nil
	}
	s := r.b[:n:n]
	r.b = r.b[n:]
	return s
}

func (r *indexCursor) u(maximum uint64) uint64 {
	v, n := binary.Uvarint(r.b)
	if r.bad || n <= 0 || v > maximum {
		r.bad = true
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *indexCursor) byte() byte {
	if b := r.take(1); b != nil {
		return b[0]
	}
	return 0
}

func (r *indexCursor) crc() uint32 {
	if b := r.take(4); b != nil {
		return binary.LittleEndian.Uint32(b)
	}
	return 0
}

func decodeIndex(raw []byte, end int64) ([]block, error) {
	if end < 0 || len(raw) > maxIndexSize {
		return nil, errIndex
	}
	r := indexCursor{b: raw}
	dataEnd := int64(r.u(uint64(end)))
	filterAt := dataEnd
	count := int(r.u(maxIndexBlocks))
	// At minimum a complete block needs the header, stream and time.
	if r.bad || dataEnd == 0 || count == 0 || count > len(r.b)/24 {
		return nil, errIndex
	}
	blocks := make([]block, count)
	var names []string
	var offset int64
	remaining := maxIndexColumns
	for i := range blocks {
		b := &blocks[i]
		b.Tenant = logdata.Tenant{Account: uint32(r.u(math.MaxUint32)), Project: uint32(r.u(math.MaxUint32))}
		first := r.take(8)
		if first == nil {
			return nil, errIndex
		}
		b.First = int64(binary.LittleEndian.Uint64(first))
		b.Last = b.First + int64(r.u(math.MaxInt64-uint64(b.First)))
		b.Rows = int(r.u(maxBlockRows))
		b.SourceBytes = int64(r.u(math.MaxInt64))
		n := int(r.u(uint64(remaining)))
		remaining -= n
		if r.bad || b.Rows < 1 || n < 2 || n > len(r.b)/4 {
			return nil, errIndex
		}
		b.Columns = make([]column, n)
		for j := range b.Columns {
			c := &b.Columns[j]
			id := int(r.u(uint64(len(names))))
			if id == 0 {
				c.Name = string(r.take(int(r.u(maxIndexSize))))
				if r.bad || c.Name == "" {
					return nil, errIndex
				}
				names = append(names, c.Name)
			} else {
				c.Name = names[id-1]
			}
			tag := r.byte()
			switch tag {
			case indexStream:
				n := int(r.byte())
				if n == 0 || n > maxDerivedLabels || c.Name != "_stream" {
					return nil, errIndex
				}
				c.codec = indexStream
				c.expanded = uint32(r.u(maxColumnSize))
				b.labels = make([]string, n)
				for k := range b.labels {
					b.labels[k] = string(r.take(int(r.u(128))))
					if r.bad {
						return nil, errIndex
					}
				}
				continue
			case indexConstant:
				c.Const = string(r.take(int(r.u(512))))
				if r.bad || c.Const == "" || c.Name == "_time" {
					return nil, errIndex
				}
				continue
			case indexInteger, indexDelta:
				lo := r.u(math.MaxUint64)
				hi := lo + r.u(math.MaxUint64-lo)
				c.Integer = &integerIndex{Min: lo, Max: hi, Delta: tag == indexDelta}
			case indexDictionary, indexMapped:
				if tag == indexMapped {
					c.codec, c.sourceLabel = tag, r.byte()
				}
				c.DictItems = r.byte()
				c.DictBytes = uint32(r.u(maxDictionaryBytes))
				// Never pin the entire decompressed index for an enum filter.
				c.Filter = append([]byte(nil), r.take(int(r.u(4*255)))...)
				if c.DictItems == 0 || len(c.Filter) != max(8, int(c.DictItems)*4) {
					return nil, errIndex
				}
			case indexPlain, indexHex, indexTemplate, indexMessage, indexTyped, indexWords:
				c.codec = tag
				if tag != indexPlain {
					c.expanded = uint32(r.u(maxColumnSize))
				}
				if tag == indexMessage {
					b.messageRefs = r.u(math.MaxUint64)
				}
				if tag == indexHex {
					if size := r.byte(); size != 0 {
						start := r.byte()
						if size > 8 || int(size)+int(start) > maxHexBytes {
							return nil, errIndex
						}
						lo := r.u(segMask(int(size)))
						hi := lo + r.u(segMask(int(size))-lo)
						if hi <= lo {
							return nil, errIndex
						}
						c.hex = &hexRange{lo: lo, hi: hi, start: start, size: size}
					}
				}
				c.filterSize = uint32(r.u(maxTokenFilterBytes))
				if c.filterSize != 0 {
					if c.Name == "_time" || int64(c.filterSize) > end-filterAt {
						return nil, errIndex
					}
					c.filterAt = filterAt
					c.filterCRC = r.crc()
					filterAt += int64(c.filterSize)
				}
			default:
				return nil, fmt.Errorf("%w: column tag %d", errIndex, tag)
			}
			c.Offset = offset
			c.Packed = uint32(r.u(maxColumnSize))
			c.Raw = c.Packed + uint32(r.u(maxColumnSize-uint64(c.Packed)))
			c.CRC = r.crc()
			if r.bad || c.Packed == 0 || int64(c.Packed) > dataEnd-offset {
				return nil, errIndex
			}
			offset += int64(c.Packed)
		}
	}
	if r.bad || len(r.b) != 0 || offset != dataEnd || filterAt != end {
		return nil, errIndex
	}
	return blocks, nil
}
