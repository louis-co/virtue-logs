package store

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math/bits"
	"slices"
)

// Some attributes depend entirely on a stream label within one block.
// A mapping stores the ordinary dictionary table, one target code per
// source value and the checksum of the original row codes. Dependency
// edges always end at a dense, independently encoded physical label.
const maxDictionarySources = 4

var errMappedDictionary = errors.New("invalid dictionary mapping")

type dictionarySource struct {
	label      byte
	column     column
	raw, codes []byte
}

type dictionaryPlan struct {
	sources []dictionarySource
	labels  []string
}

func planDictionaries(cols map[string]*colBuilder, labels []string, rows int) dictionaryPlan {
	var p dictionaryPlan
	if rows < 256 || len(labels) == 0 {
		return p
	}
	p.labels = labels
	for i, k := range labels {
		c := cols[k]
		if k == "_msg" || c == nil || !c.varied || c.count != rows {
			continue
		}
		raw, filter, items, size := c.dictionary(rows)
		if raw == nil {
			continue
		}
		codes := make([]byte, rows)
		if unpackCodes(codes, raw[size:], bits.Len8(items), int(items)) != nil || slices.Contains(codes, byte(0)) {
			continue
		}
		src := dictionarySource{label: byte(i), column: column{Name: k, Filter: filter, DictItems: items, DictBytes: size}, raw: raw, codes: codes}
		p.sources = append(p.sources, src)
		if len(p.sources) == maxDictionarySources {
			break
		}
	}
	return p
}

// Preserve ordinary dictionary construction and its filter. The target
// can be sparse. Absence must be just as predictable as any other value.
func (p *dictionaryPlan) encode(c *colBuilder, rows int, out *column) []byte {
	for i := range p.sources {
		src := &p.sources[i]
		if out.Name == src.column.Name {
			out.DictItems, out.DictBytes, out.Filter = src.column.DictItems, src.column.DictBytes, src.column.Filter
			return src.raw
		}
	}
	var sources []dictionarySource
	if len(p.sources) != 0 && out.Name != "_stream" && !slices.Contains(p.labels, out.Name) {
		sources = p.sources
	}
	var raw []byte
	raw, out.Filter, out.DictItems, out.DictBytes = c.dictionaryWith(rows, sources, out)
	return raw
}

func (src *dictionarySource) project(dst []byte, codes []byte, items, width int) bool {
	n := int(src.column.DictItems)
	if n < items || (len(codes)-n)*width < 64*8 {
		return false
	}
	// +1 distinguishes a verified missing value (zero) from an unseen
	// source. No hashes, approximate sampling or assumptions about names.
	var table [256]uint16
	for i, parent := range src.codes {
		v := uint16(codes[i]) + 1
		if old := table[parent]; old != v {
			if old != 0 {
				return false
			}
			table[parent] = v
		}
	}
	for i := range n {
		if table[i+1] == 0 {
			return false
		}
		dst[i] = byte(table[i+1] - 1)
	}
	return true
}

func (b block) dictionarySource(c column) (column, error) {
	if int(c.sourceLabel) >= len(b.labels) || c.sourceLabel >= maxDerivedLabels || c.DictItems == 0 || c.Name == "_time" || c.Name == "_stream" || slices.Contains(b.labels, c.Name) {
		return column{}, errMappedDictionary
	}
	label := b.labels[c.sourceLabel]
	i, ok := b.columnIndex(label)
	if !ok || label == "_msg" {
		return column{}, errMappedDictionary
	}
	src := b.Columns[i]
	n := int(src.DictItems)
	if src.codec != indexPlain || src.DictItems < c.DictItems || src.Const != "" || src.Integer != nil ||
		int(c.Raw) != int(c.DictBytes)+4+(bits.Len8(c.DictItems)*n+7)/8 {
		return column{}, errMappedDictionary
	}
	return src, nil
}

func decodeMappedDictionary(raw []byte, c column, rows int, parent Vector) (*columnData, error) {
	if len(raw) < 4 || rows < 1 || rows > maxBlockRows || len(parent.codes) != rows || len(parent.dict) < 2 || len(parent.dict) > 256 {
		return nil, errMappedDictionary
	}
	data := raw[:len(raw)-4]
	sum := binary.LittleEndian.Uint32(raw[len(data):])
	d, err := decodeDictionary(data, c, len(parent.dict)-1)
	if err != nil {
		return nil, err
	}
	mapping := d.values.codes
	codes := make([]byte, rows)
	for i, k := range parent.codes {
		if k == 0 || int(k) > len(mapping) {
			return nil, errMappedDictionary
		}
		codes[i] = mapping[k-1]
	}
	if crc32.Checksum(codes, crcTable) != sum {
		return nil, errMappedDictionary
	}
	d.values.codes = codes
	d.size += int64(rows - len(mapping))
	return d, nil
}

// Row scans can encounter the target before its source and may project
// the source out entirely. Keep only the bounded set of input vectors,
// never publish a hidden field to a result row.
type rowDictionaries [maxDerivedLabels]*columnData

func (d *rowDictionaries) read(f io.ReaderAt, b block, c column, stats *ScanStats) (*columnData, error) {
	if c.codec == indexMapped {
		src, err := b.dictionarySource(c)
		if err != nil {
			return nil, err
		}
		parent, err := d.label(f, src, b.Rows, int(c.sourceLabel), stats)
		if err != nil {
			return nil, err
		}
		raw, err := readColumn(f, c, stats)
		if err != nil {
			return nil, err
		}
		return decodeMappedDictionary(raw, c, b.Rows, parent.values)
	}
	if i, ok := slices.BinarySearch(b.labels, c.Name); ok && i < len(d) {
		return d.label(f, c, b.Rows, i, stats)
	}
	return readDictionary(f, c, b.Rows, stats)
}

func (d *rowDictionaries) label(f io.ReaderAt, c column, rows, slot int, stats *ScanStats) (*columnData, error) {
	if d[slot] != nil {
		return d[slot], nil
	}
	v, err := readDictionary(f, c, rows, stats)
	if err == nil {
		d[slot] = v
	}
	return v, err
}

func readDictionary(f io.ReaderAt, c column, rows int, stats *ScanStats) (*columnData, error) {
	raw, err := readColumn(f, c, stats)
	if err != nil {
		return nil, err
	}
	return decodeDictionary(raw, c, rows)
}
