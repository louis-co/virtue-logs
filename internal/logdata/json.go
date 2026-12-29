package logdata

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/maphash"
	"io"
	"math"
	"math/bits"
	"strconv"
	"unicode/utf8"
)

// StringCache belongs to one ingestion batch. It never retains a slice of a
// sender's mutable input or more than 256 KiB of text, including stream IDs.
// Its methods also work with a nil receiver when caching is disabled.
type StringCache struct {
	seed         maphash.Seed
	maxLen, used int
	values       [256]string
	streams      [128]struct {
		tenant     Tenant
		labels, id string
	}
}

const (
	maxCachedBytes = 256 << 10
	scalarMembers  = 128
	scalarDepth    = 8
)

func NewStringCache(maxLen int) *StringCache {
	return &StringCache{seed: maphash.MakeSeed(), maxLen: maxLen}
}

func (c *StringCache) intern(src []byte) string {
	if c == nil || len(src) > c.maxLen || len(src) <= 1 {
		return string(src)
	}
	// strconv keeps a shared decimal spelling for integers below 100.
	// Exclude zero-padded strings so a value such as "07" stays intact.
	if len(src) == 2 && src[0] >= '1' && src[0] <= '9' && src[1] >= '0' && src[1] <= '9' {
		return strconv.Itoa(int(src[0]-'0')*10 + int(src[1]-'0'))
	}
	// Keep the first slots for field names. A high-cardinality trace ID
	// should never evict a common field name on every row of a batch.
	values := c.values[scalarMembers:]
	slot := &values[maphash.Bytes(c.seed, src)%uint64(len(values))]
	if *slot == string(src) {
		return *slot
	}
	used := c.used + len(src) - len(*slot)
	if used > maxCachedBytes {
		return string(src)
	}
	c.used = used
	*slot = string(src)
	return *slot
}

// Shippers frequently serialize their fields in a stable order. Compare the
// entire path at this position before reusing it, even when the parent alone
// changed. Only an exact match can avoid building a fresh dotted string.
func (c *StringCache) name(i int, prefix string, key []byte) string {
	n := len(key)
	if prefix != "" {
		n += len(prefix) + 1
	}
	if n > 4096 {
		return ""
	}
	var slot *string
	if c != nil && n <= c.maxLen && n > 1 {
		slot = &c.values[i]
		if old := *slot; len(old) == n && old[n-len(key):] == string(key) &&
			(prefix == "" || old[len(prefix)] == '.' && old[:len(prefix)] == prefix) {
			return old
		}
	}
	var s string
	if prefix == "" {
		s = string(key)
	} else {
		s = prefix + "." + string(key)
	}
	if slot != nil {
		if used := c.used + n - len(*slot); used <= maxCachedBytes {
			c.used = used
			*slot = s
		}
	}
	return s
}

// FlattenJSON decodes exactly one object. A dotted key collision is an error:
// silently picking one of the values would vary with Go map iteration order.
func FlattenJSON(src []byte, preserve map[string]bool) (map[string]string, error) {
	return (*StringCache)(nil).FlattenJSON(src, preserve)
}

func (c *StringCache) FlattenJSON(src []byte, preserve map[string]bool) (map[string]string, error) {
	return c.flattenJSON(src, preserve, nil)
}

// FlattenMeasured reports sizes when available from the same scan. A zero
// MaxNameLen means no measurements are available (including empty objects).
func (c *StringCache) FlattenMeasured(src []byte, preserve map[string]bool) (map[string]string, FieldStats, error) {
	var stats FieldStats
	fields, err := c.flattenJSON(src, preserve, &stats)
	return fields, stats, err
}

func (c *StringCache) flattenJSON(src []byte, preserve map[string]bool, stats *FieldStats) (map[string]string, error) {
	if !utf8.Valid(src) {
		return nil, fmt.Errorf("log object contains invalid UTF-8")
	}
	if len(preserve) == 0 && uint64(len(src)) <= math.MaxUint32 && !likelyArray(src) {
		p := scalarObject{src: src}
		if p.object(0) && p.skip() == 0 && p.pos == len(src) {
			if dst := p.flatten(c, stats); dst != nil {
				return dst, nil
			}
			if stats != nil {
				*stats = FieldStats{} // Discard a partial measurement before fallback.
			}
		}
	}
	return decodeJSON(src, preserve)
}

// Avoid scanning all preceding fields twice for objects that contain arrays.
// This is only a hint. A bracket inside a quoted value is harmless because
// either path validates the entire object with identical semantics.
func likelyArray(src []byte) bool {
	i := bytes.IndexByte(src, '[')
	if i < 0 {
		return false
	}
	for i > 0 {
		i--
		switch src[i] {
		case ' ', '\t', '\n', '\r':
			continue
		case ':':
			return true
		default:
			return false
		}
	}
	return true
}

// decodeJSON is authoritative for malformed input, escaped keys, arrays,
// preserved subobjects, duplicate keys and deep or unusually wide records.
func decodeJSON(src []byte, preserve map[string]bool) (map[string]string, error) {
	dec := json.NewDecoder(bytes.NewReader(src))
	dec.UseNumber()
	var obj map[string]any
	if err := dec.Decode(&obj); err != nil {
		return nil, err
	}
	if obj == nil {
		return nil, fmt.Errorf("expected a log object")
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, fmt.Errorf("trailing data after JSON object")
	}
	dst := make(map[string]string, len(obj)+3)
	if err := Flatten(dst, "", obj, preserve); err != nil {
		return nil, err
	}
	return dst, nil
}

// A small, bounded scan collects raw spans before allocating the result map.
// Failure means use decodeJSON, never skip a field or accept a partial record.
type scalarObject struct {
	src                []byte
	pos, count, values int
	nested             bool
	rewrite            bool
	nestedArrays       [][]byte // canonical values in document order
	// In packed mode, previously validated keys are hints for locating the
	// closing quote. The caller checks every full path, including object and
	// null entries, for duplicates before publishing any scalar spans.
	columns *[scalarMembers]*packedColumn
	members [scalarMembers]struct {
		k0, k1, v0, v1   uint32
		depth, kind      uint8
		object, knownKey bool
	}
}

func (p *scalarObject) skip() byte {
	for p.pos < len(p.src) {
		c := p.src[p.pos]
		switch c {
		case ' ', '\n', '\t', '\r':
			p.pos++
		default:
			return c
		}
	}
	return 0
}

// quoted starts immediately after the opening quote. Escaped keys require
// the general decoder since duplicate detection compares source spans.
// Words are little-endian, so the lowest set lane is first in the
// string. A borrow can also mark a following lane, never one before
// the earliest control byte, quote or backslash.
func (p *scalarObject) quoted() bool {
	i := p.pos
	const low = uint64(0x0101010101010101)
	const high = low * 0x80
	for ; i+8 <= len(p.src); i += 8 {
		w := binary.LittleEndian.Uint64(p.src[i:])
		q, b := w^('"'*low), w^('\\'*low)
		m := ((w-0x20*low)&^w | (q-low)&^q | (b-low)&^b) & high
		if m != 0 {
			i += bits.TrailingZeros64(m) >> 3
			p.pos = i
			if p.src[i] == '"' {
				p.pos++
				return true
			}
			return false
		}
	}
	for ; i < len(p.src); i++ {
		switch c := p.src[i]; {
		case c == '"':
			p.pos = i + 1
			return true
		case c == '\\' || c < 0x20:
			p.pos = i
			return false
		}
	}
	return false
}

// Find the end of an escaped value. The caller must validate and decode
// the token before publishing it. encoding/json handles Unicode escapes.
func (p *scalarObject) escapedValue() bool {
	if p.pos >= len(p.src) || p.src[p.pos] != '\\' {
		return false
	}
	for i := p.pos; i < len(p.src); i++ {
		switch p.src[i] {
		case '\\':
			i++
		case '"':
			p.pos = i + 1
			return true
		}
	}
	return false
}

func (p *scalarObject) digits() bool {
	start := p.pos
	for p.pos < len(p.src) && p.src[p.pos] >= '0' && p.src[p.pos] <= '9' {
		p.pos++
	}
	return p.pos > start
}

func (p *scalarObject) take(c byte) bool {
	if p.pos < len(p.src) && p.src[p.pos] == c {
		p.pos++
		return true
	}
	return false
}

func (p *scalarObject) literal(c byte) bool {
	token := "true"
	if c == 'f' {
		token = "false"
	} else if c == 'n' {
		token = "null"
	}
	if !bytes.HasPrefix(p.src[p.pos:], []byte(token)) {
		return false
	}
	p.pos += len(token)
	return true
}

// Validate the JSON number grammar without ever rounding through float64.
func (p *scalarObject) number() bool {
	p.take('-')
	if !p.take('0') && !p.digits() {
		return false
	}
	if p.take('.') && !p.digits() {
		return false
	}
	if p.take('e') || p.take('E') {
		if !p.take('+') {
			p.take('-')
		}
		return p.digits()
	}
	return true
}

// Hash full keys so numbered siblings and long, shared prefixes do not
// repeatedly compare against every previous key in the same object.
var siblingSeed = maphash.MakeSeed()

func (p *scalarObject) object(depth int) bool {
	if depth >= scalarDepth || p.skip() != '{' {
		return false
	}
	p.pos++
	if p.skip() == '}' {
		p.pos++
		return true
	}
	// Track siblings even for nulls and objects. The generic decoder's last
	// duplicate wins, which can remove a whole earlier subtree.
	var seen [scalarMembers]uint8
	for {
		if p.count == len(p.members) || p.skip() != '"' {
			return false
		}
		p.pos++
		m := &p.members[p.count]
		p.count++
		m.depth, m.k0 = uint8(depth), uint32(p.pos)
		if p.columns != nil {
			if c := p.columns[p.count-1]; c != nil {
				key := c.name[c.start:]
				end := p.pos + len(key)
				// Only exact unescaped key bytes from an earlier valid scan
				// can skip the quote search. Verify the terminator too.
				if end < len(p.src) && p.src[end] == '"' && string(p.src[p.pos:end]) == key {
					m.knownKey = true
					p.pos = end + 1
				}
			}
		}
		if !m.knownKey && !p.quoted() {
			return false
		}
		m.k1 = uint32(p.pos - 1)
		key := p.src[m.k0:m.k1]
		if len(key) == 0 || len(key) > 4096 || p.skip() != ':' {
			return false
		}
		if p.columns == nil {
			slot := int(maphash.Bytes(siblingSeed, key) % uint64(len(seen)))
			for seen[slot] != 0 {
				prev := &p.members[seen[slot]-1]
				if bytes.Equal(key, p.src[prev.k0:prev.k1]) {
					return false
				}
				slot = (slot + 1) % len(seen)
			}
			seen[slot] = uint8(p.count)
		}
		p.pos++
		c := p.skip()
		m.v0 = uint32(p.pos)
		switch c {
		case '{':
			p.nested = true
			m.object = true
			if !p.object(depth + 1) {
				return false
			}
		case '[':
			if p.columns == nil {
				return false
			}
			kind, ok := p.scalarArray()
			if !ok {
				return false
			}
			m.kind, m.v1 = kind, uint32(p.pos)
			if kind == rewriteArray || kind == nestedArray {
				p.rewrite = true
			}
		case '"':
			p.pos++
			m.v0++
			if !p.quoted() {
				if !p.escapedValue() {
					return false
				}
				m.kind = escapedString
				p.rewrite = true
			}
			m.v1 = uint32(p.pos - 1)
		case 't', 'f', 'n':
			if !p.literal(c) {
				return false
			}
			if c != 'n' {
				m.v1 = uint32(p.pos)
			}
		default:
			if !p.number() {
				return false
			}
			m.v1 = uint32(p.pos)
		}
		if m.v1 > m.v0 {
			p.values++
		}
		switch p.skip() {
		case '}':
			p.pos++
			return true
		case ',':
			p.pos++
		default:
			return false
		}
	}
}

func (p *scalarObject) flatten(c *StringCache, stats *FieldStats) map[string]string {
	dst := make(map[string]string, p.values+3)
	// object checked exact sibling duplicates. Distinct paths can flatten
	// to one name only when an object and a literal dot both occur.
	ambiguous := p.nested && bytes.IndexByte(p.src, '.') >= 0
	// Members are in document order. Siblings at the same depth reuse
	// their parent's path until the next object at that depth replaces it.
	var paths [scalarDepth + 1]string
	for i := range p.count {
		m := &p.members[i]
		name := c.name(i, paths[m.depth], p.src[m.k0:m.k1])
		if name == "" {
			return nil
		}
		if m.object {
			paths[m.depth+1] = name
		} else if m.v1 > m.v0 {
			if ambiguous && dst[name] != "" {
				return nil
			}
			var s string
			if m.kind == escapedString {
				var decoded string
				if err := json.Unmarshal(p.src[m.v0-1:m.v1+1], &decoded); err != nil {
					return nil
				}
				s = decoded
			} else {
				s = c.intern(p.src[m.v0:m.v1])
			}
			if stats != nil {
				stats.Add(name, s)
			}
			dst[name] = s
		}
	}
	return dst
}

func Flatten(dst map[string]string, prefix string, value any, preserve map[string]bool) error {
	return flatten(dst, prefix, value, preserve, 0)
}
func flatten(dst map[string]string, k string, v any, preserve map[string]bool, depth int) error {
	if depth > 64 || len(k) > 4096 {
		return fmt.Errorf("nested log field exceeds depth or path length limit")
	}
	var s string
	switch x := v.(type) {
	case nil:
		return nil
	case string:
		s = x
	case bool:
		s = strconv.FormatBool(x)
	case json.Number:
		s = string(x)
	case float64:
		s = strconv.FormatFloat(x, 'g', -1, 64)
	case map[string]any:
		if k == "" || !preserve[k] {
			for key, item := range x {
				path := key
				if k != "" {
					path = k + "." + key
				}
				if err := flatten(dst, path, item, preserve, depth+1); err != nil {
					return err
				}
			}
			return nil
		}
		encoded, err := json.Marshal(x)
		if err != nil {
			return err
		}
		s = string(encoded)
	default:
		encoded, err := json.Marshal(x)
		if err != nil {
			return err
		}
		s = string(encoded)
	}
	if s == "" || k == "" {
		return nil
	}
	if _, ok := dst[k]; ok {
		return fmt.Errorf("ambiguous flattened field %q", k)
	}
	dst[k] = s
	return nil
}
