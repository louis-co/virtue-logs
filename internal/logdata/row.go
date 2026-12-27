// Package logdata contains the data types shared by collectors, storage and queries.
package logdata

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash/maphash"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
)

type Tenant struct {
	Account uint32 `json:"account_id"`
	Project uint32 `json:"project_id"`
}

func (t Tenant) String() string { return fmt.Sprintf("%d:%d", t.Account, t.Project) }

func ParseTenant(account, project string) (Tenant, error) {
	var t Tenant
	for i, s := range []string{account, project} {
		if s == "" {
			continue
		}
		n, err := strconv.ParseUint(s, 10, 32)
		if err != nil {
			return Tenant{}, fmt.Errorf("invalid %s, expected unsigned 32-bit integer", []string{"AccountID", "ProjectID"}[i])
		}
		if i == 0 {
			t.Account = uint32(n)
		} else {
			t.Project = uint32(n)
		}
	}
	return t, nil
}

func TenantFromHeader(h http.Header) (Tenant, error) {
	if len(h.Values("AccountID")) > 1 || len(h.Values("ProjectID")) > 1 {
		return Tenant{}, fmt.Errorf("duplicate tenant headers")
	}
	return ParseTenant(h.Get("AccountID"), h.Get("ProjectID"))
}

func (t Tenant) SetHeaders(h http.Header) {
	h.Set("AccountID", strconv.FormatUint(uint64(t.Account), 10))
	h.Set("ProjectID", strconv.FormatUint(uint64(t.Project), 10))
}

// Row is immutable after ingestion. Query stages that change values must work
// with private copies. Time is Unix nanoseconds for comparison without parsing.
type Row struct {
	Time   int64             `json:"t"`
	Fields map[string]string `json:"f"`
}

const (
	rowHeaderSize = 8
	fieldOverhead = 4
	// StreamIDLen is the size in bytes of the hexadecimal wire identifier.
	StreamIDLen = 48
)

func (r Row) Size() int {
	n := rowHeaderSize
	for k, v := range r.Fields {
		n += len(k) + len(v) + fieldOverhead
	}
	return n
}

// FieldStats lets ingestion account for a row as its fields are populated.
// The four reserved fields are always replaced in the last normalization
// step. Count their final values only, regardless of what the sender supplied.
type FieldStats struct {
	MaxNameLen int // Longest name seen, including subsequently removed fields.
	userBytes  int
}

func userFieldBytes(k, v string) int {
	switch k {
	case "_msg", "_time", "_stream", "_stream_id":
		return 0
	}
	return len(k) + len(v) + fieldOverhead
}

func (s *FieldStats) Add(k, v string) {
	s.MaxNameLen = max(s.MaxNameLen, len(k))
	s.userBytes += userFieldBytes(k, v)
}

func (s *FieldStats) Remove(k, v string) {
	s.userBytes -= userFieldBytes(k, v)
}

func (s FieldStats) Size(msg, stamp, labels, id string) int {
	const base = rowHeaderSize + 4*fieldOverhead + len("_msg") + len("_time") + len("_stream") + len("_stream_id")
	return base + s.userBytes + len(msg) + len(stamp) + len(labels) + len(id)
}

func FormatTime(ns int64) string {
	return time.Unix(0, ns).UTC().Format(time.RFC3339Nano)
}

// FormatTimeLen counts RFC3339Nano bytes without formatting the timestamp.
// A Unix nanosecond always has a four-digit UTC year. For negative times,
// the signed remainder and the positive fraction have identical trailing
// zero counts, since they differ by exactly one billion.
func FormatTimeLen(ns int64) int {
	frac := ns % 1_000_000_000
	if frac == 0 {
		return 20
	}
	n := 30
	for frac%10 == 0 {
		frac /= 10
		n--
	}
	return n
}

// Stream sorts and quotes label values so sender object order never affects
// grouping. Include only nonempty labels, consistent with sparse field storage.
func Stream(fields map[string]string, keys []string) string {
	if len(keys) == 0 {
		return "{}"
	}
	var buf [256]byte
	return string(appendStream(buf[:0], fields, keys))
}

func appendStream(dst []byte, fields map[string]string, keys []string) []byte {
	if !slices.IsSorted(keys) {
		var local [16]string
		keys = append(local[:0], keys...)
		slices.Sort(keys)
	}
	dst = append(dst, '{')
	for i, k := range keys {
		v := fields[k]
		if v == "" || k == "" || (i > 0 && k == keys[i-1]) {
			continue
		}
		if len(dst) > 1 {
			dst = append(dst, ',')
		}
		dst = appendLabelName(dst, k)
		dst = strconv.AppendQuote(dst, v)
	}
	return append(dst, '}')
}

func appendLabelName(dst []byte, k string) []byte {
	if strings.ContainsAny(k, ",={}\"\\\n\r") || strings.TrimSpace(k) != k {
		dst = strconv.AppendQuote(dst, k)
	} else {
		dst = append(dst, k...)
	}
	return append(dst, '=')
}

// StreamIdentity reuses a stream only after checking both the tenant and the
// full canonical labels. A hash collision is just a cache miss.
func (c *StringCache) StreamIdentity(t Tenant, fields map[string]string, keys []string) (string, string) {
	if c == nil || c.maxLen < StreamIDLen {
		s := Stream(fields, keys)
		return s, StreamID(t, s)
	}
	var buf [256]byte
	raw := appendStream(buf[:0], fields, keys)
	if len(raw) > c.maxLen {
		s := string(raw)
		return s, StreamID(t, s)
	}
	// Limited probing avoids repeatedly hashing a stream ID when several
	// active streams share a slot. High-cardinality input has fixed work.
	first := int(maphash.Bytes(c.seed, raw) % uint64(len(c.streams)))
	slot := &c.streams[first]
	for i := range 8 {
		candidate := &c.streams[(first+i)%len(c.streams)]
		if candidate.labels == "" {
			slot = candidate
			break
		}
		if candidate.tenant == t && candidate.labels == string(raw) {
			return candidate.labels, candidate.id
		}
	}
	s := string(raw)
	id := StreamID(t, s)
	used := c.used - len(slot.labels) - len(slot.id) + len(s) + len(id)
	if used <= maxCachedBytes {
		c.used = used
		slot.tenant, slot.labels, slot.id = t, s, id
	}
	return s, id
}

// StreamID uses a tenant prefix followed by a stable opaque 128-bit identifier.
// Only its representation is a wire contract. Do not reuse IDs across databases.
func StreamID(t Tenant, labels string) string {
	var buf [24]byte
	binary.BigEndian.PutUint32(buf[0:4], t.Account)
	binary.BigEndian.PutUint32(buf[4:8], t.Project)
	sum := sha256.Sum256([]byte(labels))
	copy(buf[8:], sum[:16])
	var out [StreamIDLen]byte
	hex.Encode(out[:], buf[:])
	return string(out[:])
}

func ParseStream(s string) (map[string]string, error) {
	s = strings.TrimSpace(s)
	if len(s) < 2 || s[0] != '{' || s[len(s)-1] != '}' {
		return nil, fmt.Errorf("invalid stream label set")
	}
	m := make(map[string]string)
	s = strings.TrimSpace(s[1 : len(s)-1])
	for s != "" {
		var k string
		if s[0] == '"' {
			q, err := strconv.QuotedPrefix(s)
			if err != nil {
				return nil, err
			}
			k, err = strconv.Unquote(q)
			if err != nil {
				return nil, err
			}
			s = strings.TrimSpace(s[len(q):])
			if !strings.HasPrefix(s, "=") {
				return nil, fmt.Errorf("expected '=' in stream")
			}
			s = s[1:]
		} else {
			i := strings.IndexByte(s, '=')
			if i < 1 || strings.ContainsAny(s[:i], ",{}") {
				return nil, fmt.Errorf("invalid stream key")
			}
			k = strings.TrimSpace(s[:i])
			s = s[i+1:]
		}
		if k == "" {
			return nil, fmt.Errorf("empty stream key")
		}
		if _, ok := m[k]; ok {
			return nil, fmt.Errorf("duplicate stream key %q", k)
		}
		s = strings.TrimSpace(s)
		if len(s) == 0 || s[0] != '"' {
			return nil, fmt.Errorf("expected quoted stream value")
		}
		q, err := strconv.QuotedPrefix(s)
		if err != nil {
			return nil, err
		}
		v, err := strconv.Unquote(q)
		if err != nil {
			return nil, err
		}
		m[k] = v
		s = strings.TrimSpace(s[len(q):])
		if s != "" {
			if s[0] != ',' {
				return nil, fmt.Errorf("expected ',' in stream")
			}
			s = strings.TrimSpace(s[1:])
			if s == "" {
				return nil, fmt.Errorf("missing stream label")
			}
		}
	}
	return m, nil
}

func Matches(patterns []string, key string) bool {
	for _, p := range patterns {
		if p == key || (strings.HasSuffix(p, "*") && strings.HasPrefix(key, p[:len(p)-1])) {
			return true
		}
	}
	return false
}
