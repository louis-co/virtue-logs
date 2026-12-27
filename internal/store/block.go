package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"unicode"

	"github.com/klauspost/compress/zstd"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

const (
	maxBlockRows  = 4096
	maxBlockSize  = 8 << 20
	maxColumnSize = 16 << 20
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)
var compressor, _ = zstd.NewWriter(nil, zstd.WithEncoderConcurrency(4), zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithWindowSize(1<<20))
var decompressor, _ = zstd.NewReader(nil, zstd.WithDecoderConcurrency(4), zstd.WithDecoderMaxMemory(128<<20), zstd.WithDecodeAllCapLimit(true))

// Hint is a necessary condition extracted by the query planner. Hints are
// ANDed. A positive Bloom test never replaces verification by the predicate.
type Hint struct {
	Field, Value string
	Word         bool
}

// ColumnStats describes the physical bytes of a column actually visited.
type ColumnStats struct {
	Name, Kind, Part string
	// Stream is empty on mixed blocks and when labels weren't read.
	Stream                   string
	DictItems, DictBytes     int
	Rows, Bytes, FilterBytes int
}

// RetainedBytes estimates the record and all its text. Count each label
// independently because remote JSON decoding materializes distinct strings.
func (c ColumnStats) RetainedBytes() int64 {
	return 128 + int64(len(c.Name)) + int64(len(c.Part)) + int64(len(c.Kind)) + int64(len(c.Stream))
}

type ScanStats struct {
	details                              *detailBudget
	buildingMasks                        bool
	Partial                              bool
	Columns                              []ColumnStats
	ValuesRead, TimestampBytes, RawBytes uint64

	BlocksRead, BlocksSkipped, RowsRead, BytesRead uint64
}

// ScanOptions covers a half-open time interval. Zero bounds mean unbounded.
// A nil Columns slice reads complete rows. An empty slice reads only time.
type ScanOptions struct {
	AllowPartial bool
	Parallelism  int
	Details      bool

	Start, End int64
	Columns    []string
	Hints      []Hint
	Reverse    bool
	Stats      *ScanStats
}

func (o ScanOptions) includes(ts int64) bool {
	return (o.Start == 0 || ts >= o.Start) && (o.End == 0 || ts < o.End)
}
func (o ScanOptions) needs(key string) bool {
	return o.Columns == nil || slices.Contains(o.Columns, key) || (key == "_stream" && slices.Contains(o.Columns, "_stream_id"))
}

type column struct {
	hex                   *hexRange
	codec                 byte
	sourceLabel           byte   // ordinal in block.labels for mapped dictionaries
	expanded              uint32 // original sparse representation before hex or template encoding
	filterAt              int64
	filterSize, filterCRC uint32
	Integer               *integerIndex `json:"u,omitempty"`
	DictItems             uint8         `json:"d,omitempty"`
	DictBytes             uint32        `json:"z,omitempty"`
	Name                  string        `json:"n"`
	Offset                int64         `json:"o,omitempty"`
	Packed                uint32        `json:"p,omitempty"`
	Raw                   uint32        `json:"r,omitempty"`
	CRC                   uint32        `json:"c,omitempty"`
	Const                 string        `json:"v,omitempty"`
	Filter                []byte        `json:"b,omitempty"`
}
type block struct {
	labels      []string // exact dense inputs to a derived _stream
	messageRefs uint64   // physical columns referenced by _msg
	SourceBytes int64    `json:"s,omitempty"`
	Tenant      logdata.Tenant
	First, Last int64
	Rows        int
	Columns     []column
}

// Deterministic hashing for persisted, non-security-sensitive Bloom filters.
func bloomHash(v string, word bool) uint64 {
	var x uint64 = 14695981039346656037
	if word {
		x ^= 0x9e3779b97f4a7c15
	}
	for i := 0; i < len(v); i++ {
		x ^= uint64(v[i])
		x *= 1099511628211
	}
	return dictBloomFinish(x)
}
func bloomCheck(bits []byte, x uint64, add bool) bool {
	if len(bits) == 0 {
		return true
	}
	step := uint32(x>>32) | 1
	for i := uint32(0); i < 4; i++ {
		j := (uint32(x) + i*step) % uint32(8*len(bits))
		bit := byte(1) << (j % 8)
		if add {
			bits[j/8] |= bit
		} else if bits[j/8]&bit == 0 {
			return false
		}
	}
	return true
}

func tokens(v string, visit func(string)) {
	from := -1
	for i, r := range v {
		if r == '_' || unicode.IsLetter(r) || unicode.IsDigit(r) {
			if from < 0 {
				from = i
			}
		} else if from >= 0 {
			visit(v[from:i])
			from = -1
		}
	}
	if from >= 0 {
		visit(v[from:])
	}
}

// Examine names in place. Copying a complete column descriptor for
// every probe is expensive on wide schemas with many small blocks.
func (b *block) columnIndex(name string) (int, bool) {
	lo, hi := 0, len(b.Columns)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		switch strings.Compare(b.Columns[mid].Name, name) {
		case 0:
			return mid, true
		case -1:
			lo = mid + 1
		default:
			hi = mid
		}
	}
	return lo, false
}

func (b block) mightMatch(t logdata.Tenant, o ScanOptions) bool {
	if b.Tenant != t || o.Start != 0 && b.Last < o.Start || o.End != 0 && b.First >= o.End {
		return false
	}
	for _, h := range o.Hints {
		if h.Value == "" || h.Field == "_time" || h.Field == "_stream_id" {
			continue
		}
		idx, ok := b.columnIndex(h.Field)
		if !ok {
			return false
		}
		c := b.Columns[idx]
		if c.Integer != nil {
			v, ok := decimal([]byte(h.Value))
			if !ok || v < c.Integer.Min || v > c.Integer.Max {
				return false
			}
		} else if c.Const != "" {
			if !h.Word && c.Const != h.Value {
				return false
			}
			if h.Word && !strings.Contains(c.Const, h.Value) {
				return false
			}
		} else if c.hex != nil {
			if !c.hex.contains(h.Value) {
				return false
			}
		} else if !bloomCheck(c.Filter, bloomHash(h.Value, h.Word), false) {
			return false
		}
	}
	return true
}

type colBuilder struct {
	data     []byte
	last     int
	constant string
	varied   bool
	count    int
}

func (c *colBuilder) add(i int, s string) {
	if c.last == 0 {
		c.constant = s
	}
	if c.last != i || c.constant != s {
		c.varied = true
	}
	c.data = binary.AppendUvarint(c.data, uint64(i-c.last))
	c.data = binary.AppendUvarint(c.data, uint64(len(s)))
	c.data = append(c.data, s...)
	c.last = i + 1
	c.count++
}

func addFilterValue(bits []byte, value string) {
	bloomCheck(bits, bloomHash(value, false), true)
	tokens(value, func(word string) { bloomCheck(bits, bloomHash(word, true), true) })
}

// Offsets are relative to the start of this block. The writer places the
// finished buffers in row order even if compression finishes out of order.
func encodeBlock(w io.Writer, t logdata.Tenant, batches []batch, rows []rowOrder) (block, error) {
	n := len(rows)
	b := block{Tenant: t, Rows: n, First: rows[0].Time, Last: rows[n-1].Time}
	arena := arenaPool.Get().(*columnArena)
	defer arenaPool.Put(arena)
	return encodeColumns(w, b, transposeRows(batches, rows, arena))
}

func encodeColumns(w io.Writer, b block, cols map[string]*colBuilder) (block, error) {
	n := b.Rows
	buffer, _ := w.(*bytes.Buffer)
	b.Columns = make([]column, 0, len(cols))
	b.labels = verifiedLabels(cols, n)
	dicts := planDictionaries(cols, b.labels, n)
	var pos int64
	names := slices.Sorted(maps.Keys(cols))
	for _, name := range names {
		c := cols[name]
		out := column{Name: name}
		if name == "_stream" && len(b.labels) != 0 {
			out.codec = indexStream
			out.expanded = uint32(len(c.data))
		} else if !c.varied && c.last == n && len(c.constant) <= 512 {
			out.Const = c.constant
		} else {
			out.Offset = pos
			if len(c.data) > maxColumnSize {
				return block{}, errors.New("column exceeds maximum encoded size")
			}
			var words []byte
			raw := dicts.encode(c, n, &out)
			if raw == nil {
				raw, out.Integer = c.integers(n)
			}
			if raw == nil && name == "_msg" {
				raw, b.messageRefs = c.messageValues(n, names, cols)
				if raw != nil {
					out.codec, out.expanded = indexMessage, uint32(len(c.data))
				}
			}
			if raw == nil {
				raw = c.data
				if c.count > 0 {
					if v := c.encodeHex(n, &out.hex); v != nil {
						raw, out.codec, out.expanded = v, indexHex, uint32(len(c.data))
					} else if v := c.typedValues(n); v != nil {
						raw, out.codec, out.expanded = v, indexTyped, uint32(len(c.data))
					} else if v := c.templateValues(n); v != nil {
						raw, out.codec, out.expanded = v, indexTemplate, uint32(len(c.data))
					} else if words = c.wordValues(n); words != nil {
						raw, out.codec, out.expanded = words, indexWords, uint32(len(c.data))
					}
				}
			}
			out.Raw = uint32(len(raw))
			// Dictionary bytes form an uncompressed prefix, so diagnostics can
			// report their actual footprint and the decoder can size the codes.
			uuidID := out.codec == indexHex && raw[0]&hexFlagUUID != 0 || out.codec == indexTyped && raw[0]&^typedUpper == typedUUID
			binaryID := out.codec == indexHex && raw[0]&hexFlagRawAll != 0 || out.codec == indexTyped && (raw[0]&^typedUpper == typedHex || raw[0]&^typedUpper == typedUUID)
			if len(raw)-int(out.DictBytes) >= 64 && !binaryID {
				prefix := raw[:out.DictBytes:out.DictBytes]
				// Encode directly in the free tail. Write commits those
				// bytes only when they are smaller than the source.
				if buffer != nil && buffer.Available() > len(prefix) {
					prefix = append(buffer.AvailableBuffer(), prefix...)
				}
				if packed := compressor.EncodeAll(raw[out.DictBytes:], prefix); len(packed) < len(raw) {
					raw = packed
				}
			}
			// Never read a text index larger than the column it can skip.
			// In particular, a sequence in a template may take just a few
			// bytes to encode but contain thousands of different tokens.
			if out.DictItems == 0 && out.Integer == nil && out.hex == nil && c.count >= minTokenFilterRows && len(raw) >= 27 {
				if uuidID {
					out.Filter = c.uuidFilter(len(raw) / 3)
				} else if words != nil {
					out.Filter = wordFilter(words, n, len(raw)/3)
				} else {
					out.Filter = c.tokenFilterFor(len(raw) / 3)
				}
			}
			out.Packed = uint32(len(raw))
			out.CRC = crc32.Checksum(raw, crcTable)
			if _, err := w.Write(raw); err != nil {
				return block{}, err
			}
			pos += int64(len(raw))
		}
		b.Columns = append(b.Columns, out)
	}
	return b, nil
}

func readColumn(f io.ReaderAt, c column, stats *ScanStats) ([]byte, error) {
	if c.Packed == 0 || c.Packed > c.Raw || c.Raw > maxColumnSize {
		return nil, fmt.Errorf("invalid column size for %q", c.Name)
	}
	p := make([]byte, c.Packed)
	if _, err := f.ReadAt(p, c.Offset); err != nil {
		return nil, err
	}
	if stats != nil {
		stats.BytesRead += uint64(c.Packed)
	}
	if crc32.Checksum(p, crcTable) != c.CRC {
		return nil, fmt.Errorf("column checksum failed for %q", c.Name)
	}
	if c.Raw == c.Packed {
		return p, nil
	}
	if c.DictBytes >= c.Packed {
		return nil, errors.New("invalid dictionary header length")
	}
	dst := make([]byte, c.DictBytes, c.Raw)
	copy(dst, p[:c.DictBytes])
	raw, err := decompressor.DecodeAll(p[c.DictBytes:], dst)
	if err != nil || len(raw) != int(c.Raw) {
		return nil, fmt.Errorf("cannot decode column %q", c.Name)
	}
	return raw, nil
}

func decodeBlock(ctx context.Context, f io.ReaderAt, b block, o ScanOptions) ([]logdata.Row, error) {
	if b.Rows <= 0 || b.Rows > maxBlockRows {
		return nil, errors.New("invalid row count")
	}
	rows := make([]logdata.Row, b.Rows)
	width := min(len(b.Columns), 64)
	if o.Columns != nil {
		width = min(width, len(o.Columns)+1)
	}
	for i := range rows {
		rows[i].Fields = make(map[string]string, width)
	}
	detailStart := -1
	if o.Stats != nil {
		o.Stats.BlocksRead++
		o.Stats.RowsRead += uint64(b.Rows)
		if o.Details && o.needs("_stream") {
			detailStart = len(o.Stats.Columns)
		}
	}
	var identitySize uint32
	restore := len(b.labels) > 0 && o.needs("_stream")
	var messages *messageTable
	var dicts rowDictionaries
	var extra uint64
	if o.needs("_msg") || restore && slices.Contains(b.labels, "_msg") {
		extra = b.messageRefs
	}
	for j, c := range b.Columns {
		if c.Name != "_time" && !o.needs(c.Name) && !(restore && slices.Contains(b.labels, c.Name)) && extra&(1<<j) == 0 {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if o.Stats != nil {
			if c.Name == "_time" {
				o.Stats.TimestampBytes += uint64(c.Packed)
			}
			o.Stats.ValuesRead += uint64(b.Rows)
			o.Stats.RawBytes += uint64(c.Raw) + uint64(len(c.Const))*uint64(b.Rows)
			if o.Details {
				kind := "sparse"
				if c.Const != "" {
					kind = "const"
				} else if c.Name == "_time" {
					kind = "time"
				} else if c.codec == indexMapped {
					kind = "mapped"
				} else if c.DictItems != 0 {
					kind = "dict"
				} else if c.Integer != nil {
					kind = "uint"
				} else if c.codec == indexHex {
					kind = "hex"
				} else if c.codec == indexTyped {
					kind = "typed"
				} else if c.codec == indexWords {
					kind = "words"
				} else if c.codec == indexTemplate {
					kind = "template"
				} else if c.codec == indexMessage {
					kind = "message"
				} else if c.codec == indexStream {
					kind = "labels"
				}
				part := ""
				if file, ok := f.(interface{ Name() string }); ok {
					part = filepath.Base(file.Name())
				}
				info := ColumnStats{Name: c.Name, Kind: kind, Part: part, Rows: b.Rows, Bytes: int(c.Packed) + len(c.Const), FilterBytes: len(c.Filter) + int(c.filterSize), DictItems: int(c.DictItems), DictBytes: int(c.DictBytes)}
				if err := o.Stats.details.reserve(1, info.RetainedBytes()); err != nil {
					return nil, err
				}
				o.Stats.Columns = append(o.Stats.Columns, info)
			}
		}
		if c.codec == indexStream {
			identitySize = c.expanded
			continue
		}
		if c.Const != "" {
			for _, r := range rows {
				r.Fields[c.Name] = c.Const
			}
			continue
		}
		if c.DictItems != 0 {
			d, err := dicts.read(f, b, c, o.Stats)
			if err != nil {
				return nil, err
			}
			for i, code := range d.values.codes {
				if code != 0 {
					rows[i].Fields[c.Name] = d.values.dict[code]
				}
			}
			continue
		}
		raw, err := readColumn(f, c, o.Stats)
		if err != nil {
			return nil, err
		}
		if c.codec == indexMessage {
			messages, err = parseMessages(raw, b.Rows, int(c.expanded), b.messageRefs)
			if err != nil {
				return nil, err
			}
			continue
		}
		if c.Name == "_time" {
			ns := b.First
			for i := range rows {
				delta, n := binary.Uvarint(raw)
				if n <= 0 || delta > uint64(b.Last-ns) {
					return nil, errors.New("invalid timestamp delta")
				}
				ns += int64(delta)
				rows[i].Time = ns
				if o.needs("_time") {
					rows[i].Fields["_time"] = logdata.FormatTime(ns)
				}
				raw = raw[n:]
			}
			if len(raw) != 0 || ns != b.Last {
				return nil, errors.New("timestamp count mismatch")
			}
			continue
		}
		if c.codec == indexTyped {
			raw, err = c.expandTyped(raw, b.Rows)
			if err != nil {
				return nil, err
			}
		}
		if c.codec == indexWords {
			raw, err = c.expandWords(raw, b.Rows)
			if err != nil {
				return nil, err
			}
		}
		if c.codec == indexTemplate {
			raw, err = c.expandTemplate(raw, b.Rows)
			if err != nil {
				return nil, err
			}
		}
		if c.Integer != nil || c.codec == indexHex {
			var d *columnData
			if c.codec == indexHex {
				d, err = c.decodeHex(raw, b.Rows)
			} else {
				d, err = decodeIntegers(raw, c.Integer, b.Rows)
			}
			if err != nil {
				return nil, err
			}
			for i, value := range d.values.raw {
				rows[i].Fields[c.Name] = value
			}
			continue
		}

		// Convert once per column, then share backing strings across rows.
		data := string(raw)
		for i := 0; len(raw) > 0; {
			skip, n := binary.Uvarint(raw)
			if n <= 0 || skip >= uint64(len(rows)-i) {
				return nil, errors.New("invalid sparse row number")
			}
			i += int(skip)
			raw = raw[n:]
			size, n := binary.Uvarint(raw)
			if n <= 0 || size > uint64(len(raw)-n) {
				return nil, errors.New("invalid sparse column length")
			}
			raw = raw[n:]
			start := len(data) - len(raw)
			rows[i].Fields[c.Name] = data[start : start+int(size)]
			raw = raw[int(size):]
			i++
		}
	}
	if messages != nil {
		if err := b.restoreMessages(rows, o, messages, restore); err != nil {
			return nil, err
		}
	}
	if restore {
		if err := b.restoreIdentities(rows, o, identitySize); err != nil {
			return nil, err
		}
	}
	if detailStart >= 0 {
		stream := rows[0].Fields["_stream"]
		for _, r := range rows[1:] {
			if r.Fields["_stream"] != stream {
				stream = ""
				break
			}
		}
		if err := o.Stats.details.reserve(0, int64(len(stream))*int64(len(o.Stats.Columns)-detailStart)); err != nil {
			return nil, err
		}
		// A tiny label can be a substring of a much larger decoded column.
		stream = strings.Clone(stream)
		for i := detailStart; i < len(o.Stats.Columns); i++ {
			o.Stats.Columns[i].Stream = stream
		}
	}
	var lastStream, lastID string
	wantID := o.needs("_stream_id")
	valid := rows[:0]
	for _, r := range rows {
		if !o.includes(r.Time) {
			continue
		}
		if wantID {
			stream := r.Fields["_stream"]
			if stream != lastStream {
				lastID = logdata.StreamID(b.Tenant, stream)
				lastStream = stream
			}
			r.Fields["_stream_id"] = lastID
			if o.Columns != nil && !slices.Contains(o.Columns, "_stream") {
				delete(r.Fields, "_stream")
			}
		}
		valid = append(valid, r)
	}
	if o.Reverse {
		slices.Reverse(valid)
	}
	return valid, nil
}

// Verify index ordering and bounded offsets before any predicate can skip a block.
func (b block) validate(end int64) error {
	if b.Rows < 1 || b.Rows > maxBlockRows || b.First > b.Last {
		return errors.New("invalid indexed block")
	}
	timeFound, streamFound := false, false
	mappedCells := 0
	previous := ""
	for _, c := range b.Columns {
		if c.Name <= previous || c.Offset < 0 || c.Offset > end-int64(c.Packed) || (c.Const == "" && c.Packed == 0 && c.codec != indexStream) {
			return errors.New("invalid column index")
		}
		previous = c.Name
		if c.codec == indexStream {
			if c.Name != "_stream" || c.Packed != 0 || c.Raw != 0 || c.expanded == 0 || c.expanded > maxColumnSize {
				return errLabels
			}
			if err := b.checkLabels(); err != nil {
				return err
			}
			streamFound = true
			continue
		}
		if c.codec == indexMessage && (c.Name != "_msg" || !b.validMessageRefs()) {
			return errMessage
		}
		if c.codec == indexMapped {
			// A dictionary needs values in at least one quarter of
			// the rows. Bound the expansion by the block field limit.
			mappedCells += b.Rows
			if mappedCells > 4*131072 {
				return errMappedDictionary
			}
			if _, err := b.dictionarySource(c); err != nil {
				return err
			}
		}
		if c.codec != indexPlain && c.codec != indexMapped && ((c.codec != indexHex && c.codec != indexTemplate && c.codec != indexMessage && c.codec != indexTyped && c.codec != indexWords) || c.Const != "" || c.Name == "_time" || c.Integer != nil || c.DictItems != 0 || c.expanded <= c.Raw || c.expanded > maxColumnSize) {
			return errors.New("invalid specialized column")
		}
		if c.Integer != nil && (c.Name == "_time" || c.Const != "" || c.DictItems != 0 || c.Integer.Min >= c.Integer.Max || c.Raw > uint32(b.Rows*10)) {
			return errors.New("invalid packed integer column")
		}
		if c.DictItems != 0 || c.DictBytes != 0 {
			if c.DictItems == 0 || c.DictBytes < 2*uint32(c.DictItems) || c.DictBytes > maxDictionaryBytes || c.DictBytes >= c.Packed || c.Name == "_time" || c.Const != "" {
				return errors.New("invalid dictionary column")
			}
		}
		if c.Name == "_time" {
			timeFound = true
		}
		if c.Name == "_stream" {
			streamFound = true
		}
	}
	if !timeFound || !streamFound {
		return errors.New("missing required columns")
	}
	return nil
}
