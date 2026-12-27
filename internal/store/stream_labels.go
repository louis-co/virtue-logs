package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"maps"
	"slices"
	"strings"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// A block may omit the identity column only after proving every stored
// _stream equals the exact canonical spelling made from the same label
// fields. Attributes can legally shadow labels. A mismatch anywhere,
// sparse keys or unusual escaping keeps the authoritative stream column.
const maxDerivedLabels = 16

var errLabels = errors.New("invalid derived stream labels")

func validLabelKey(k string) bool {
	return k != "" && k != "_stream" && k != "_stream_id" && k != "_time" && len(k) <= 128 && strings.TrimSpace(k) == k && !strings.ContainsAny(k, ",={}\"\x5c\n\r")
}

func labelValue(v string) bool {
	if v == "" {
		return false
	}
	for i := 0; i < len(v); i++ {
		ch := v[i]
		if ch < 32 || ch >= 127 || ch == '"' || ch == '\\' {
			return false
		}
	}
	return true
}

// The column builder has already established density and proper lengths.
func nextDense(data *[]byte) []byte {
	b := (*data)[1:]
	n, k := binary.Uvarint(b)
	*data = b[k+int(n):]
	return b[k : k+int(n)]
}

func verifiedLabels(cols map[string]*colBuilder, rows int) []string {
	s := cols["_stream"]
	if s == nil || !s.varied || rows < 32 || s.count != rows || len(s.data) > maxColumnSize {
		return nil
	}
	data := s.data
	first := nextDense(&data)
	if len(first) > 4096 {
		return nil
	}
	kv, err := logdata.ParseStream(string(first))
	if err != nil || len(kv) < 1 || len(kv) > maxDerivedLabels {
		return nil
	}
	keys := slices.Sorted(maps.Keys(kv))
	var inputs, constants [maxDerivedLabels][]byte
	var prefixes [maxDerivedLabels]string
	for i, k := range keys {
		c := cols[k]
		if !validLabelKey(k) || c == nil || c.count != rows || c.last != rows {
			return nil
		}
		if !c.varied && c.constant != "" {
			constants[i] = []byte(c.constant)
		} else if len(c.data) > 0 {
			inputs[i] = c.data
		} else {
			return nil
		}
		prefixes[i] = k + "=\""
	}
	data = s.data
	for range rows {
		val := nextDense(&data)
		if len(val) < 2 || val[0] != '{' {
			return nil
		}
		val = val[1:]
		for i := range keys {
			prefix := prefixes[i]
			if len(val) <= len(prefix) || string(val[:len(prefix)]) != prefix {
				return nil
			}
			val = val[len(prefix):]
			v := constants[i]
			if v == nil {
				v = nextDense(&inputs[i])
			}
			if len(val) < len(v)+2 || !bytes.Equal(val[:len(v)], v) || val[len(v)] != '"' || !labelValue(string(v)) {
				return nil
			}
			val = val[len(v)+1:]
			if i+1 < len(keys) {
				if val[0] != ',' {
					return nil
				}
				val = val[1:]
			}
		}
		if len(val) != 1 || val[0] != '}' {
			return nil
		}
	}
	return keys
}

func (b block) checkLabels() error {
	if len(b.labels) < 1 || len(b.labels) > maxDerivedLabels {
		return errLabels
	}
	for i, k := range b.labels {
		if !validLabelKey(k) || i > 0 && b.labels[i-1] >= k {
			return errLabels
		}
		if _, ok := b.columnIndex(k); !ok {
			return errLabels
		}
	}
	return nil
}

// Assemble only the plain labels verified by the encoder. Enforce the
// canonical size budget before appending, even for a damaged index.
func appendIdentity(dst []byte, keys []string, values []string, left int) ([]byte, int, error) {
	total := 1
	for i, k := range keys {
		if !labelValue(values[i]) {
			return nil, 0, errLabels
		}
		total += len(k) + len(values[i]) + 4
	}
	used := total + 1 + uvarintLen(uint64(total))
	if used > left {
		return nil, 0, errLabels
	}
	dst = append(dst, '{')
	for i, k := range keys {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, k...)
		dst = append(dst, '=', '"')
		dst = append(dst, values[i]...)
		dst = append(dst, '"')
	}
	return append(dst, '}'), left - used, nil
}

func (b block) restoreIdentities(rows []logdata.Row, o ScanOptions, expected uint32) error {
	var values [maxDerivedLabels]string
	var buf []byte
	left := int(expected)
	for _, r := range rows {
		for i, k := range b.labels {
			values[i] = r.Fields[k]
			if !o.needs(k) {
				delete(r.Fields, k)
			}
		}
		var err error
		buf, left, err = appendIdentity(buf[:0], b.labels, values[:], left)
		if err != nil {
			return err
		}
		r.Fields["_stream"] = string(buf)
	}
	if left != 0 {
		return errLabels
	}
	return nil
}

func (b *ColumnBlock) identities(c column) (*columnData, error) {
	// All blocks have a physical time column, with one unique offset per
	// generation. Logical and physical data have distinct cache entries.
	ts, ok := b.find("_time")
	if !ok {
		return nil, errLabels
	}
	k := cacheKey{part: b.file.part.generation(), offset: ts.Offset, derived: true}
	return b.db.cache.load(k, func() (*columnData, error) {
		keys := b.block.labels
		inputs := make([]Vector, len(keys))
		// If each label has a compact dictionary, compute a mixed-radix
		// identity for each row. Only build strings for observed tuples.
		product := 1
		for i, name := range keys {
			v, err := b.Column(name)
			if err != nil {
				return nil, err
			}
			inputs[i] = v
			if _, constant := v.Constant(); !constant {
				if v.codes == nil || len(v.dict) < 2 || product > 255/(len(v.dict)-1) {
					product = 0
				} else {
					product *= len(v.dict) - 1
				}
			}
		}
		if product > 0 {
			return b.identityCodes(inputs, int(c.expanded), product)
		}
		ends := make([]uint32, b.block.Rows+1)
		text := make([]byte, 0, int(c.expanded))
		var values [maxDerivedLabels]string
		left := int(c.expanded)
		for row := range b.block.Rows {
			for j, v := range inputs {
				values[j] = v.At(row)
			}
			var err error
			text, left, err = appendIdentity(text, keys, values[:], left)
			if err != nil {
				return nil, err
			}
			ends[row+1] = uint32(len(text))
		}
		if left != 0 {
			return nil, errLabels
		}
		return &columnData{values: Vector{text: &textVector{data: string(text), ends: ends}}, size: int64(len(text) + 4*len(ends))}, nil
	})
}

func (b *ColumnBlock) identityCodes(inputs []Vector, left, product int) (*columnData, error) {
	var codebook [256]byte
	var values [maxDerivedLabels]string
	var dst []byte
	dict := make([]string, 1, product+1)
	codes := make([]byte, b.block.Rows)
	size := len(codes) + 16*cap(dict)
	for i := range codes {
		id := 0
		for j := range inputs {
			v := &inputs[j]
			if v.codes != nil {
				code := v.codes[i]
				if code == 0 {
					return nil, errLabels
				}
				id = id*(len(v.dict)-1) + int(code) - 1
			}
		}
		code := codebook[id]
		if code == 0 {
			for j, v := range inputs {
				values[j] = v.At(i)
			}
			var err error
			dst, left, err = appendIdentity(dst[:0], b.block.labels, values[:], left)
			if err != nil {
				return nil, err
			}
			code = byte(len(dict))
			dict = append(dict, string(dst))
			size += len(dst)
			codebook[id] = code
		} else {
			n := len(dict[code])
			left -= n + 1 + uvarintLen(uint64(n))
			if left < 0 {
				return nil, errLabels
			}
		}
		codes[i] = code
	}
	if left != 0 {
		return nil, errLabels
	}
	return &columnData{values: Vector{dict: dict, codes: codes}, size: int64(size)}, nil
}

// Ordinary fields cannot be trusted as labels until a block has passed
// verifiedLabels. A name outside that exact set is always absent.
func (b *ColumnBlock) labelPredicates(tests, buf []ColumnTest) ([]ColumnTest, bool) {
	var expanded []ColumnTest
	for i, t := range tests {
		if t.Field != "_stream" || len(t.Labels) == 0 {
			if expanded != nil {
				expanded = append(expanded, t)
			}
			continue
		}
		if expanded == nil {
			expanded = buf
			expanded = append(expanded, tests[:i]...)
		}
		for _, term := range t.Labels {
			if _, ok := slices.BinarySearch(b.block.labels, term.Field); ok {
				expanded = append(expanded, term)
			} else if !term.Accept("") {
				return nil, false
			}
		}
	}
	if expanded == nil {
		return tests, true
	}
	return expanded, true
}
