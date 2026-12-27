package ingest

import (
	"encoding/binary"
	"errors"
	"maps"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// Native v1 is a concatenation of records, with no packet preamble or
// record count. The on-wire format was determined from synthetic requests
// produced by a released sender. See docs/sources/native.md.
const (
	nativeMaxRowBytes = 2 << 20
	nativeMaxFields   = 2000
)

type nativeCursor []byte

var errNativeTransform = errors.New("exact native write requires a nonempty _msg, nonempty UTF-8 values and no derived event fields")

func (c *nativeCursor) number() (uint64, error) {
	value, n := binary.Uvarint(*c)
	if n <= 0 {
		return 0, errors.New("invalid unsigned length")
	}
	*c = (*c)[n:]
	return value, nil
}

func (c *nativeCursor) blob(limit uint64) ([]byte, error) {
	n, err := c.number()
	if err != nil || n > limit || n > uint64(len(*c)) {
		return nil, errors.New("invalid length-prefixed data")
	}
	data := (*c)[:n]
	*c = (*c)[n:]
	return data, nil
}

func (c *nativeCursor) fields(labels, exact bool) (map[string]string, error) {
	n, err := c.number()
	if err != nil || n > nativeMaxFields || n > uint64(len(*c))/2 {
		return nil, errors.New("invalid native field count")
	}
	fields := make(map[string]string, n)
	start := len(*c)
	for range n {
		name, err := c.blob(128)
		if err != nil || !utf8.Valid(name) || (labels && len(name) == 0) {
			return nil, errors.New("invalid native field name")
		}
		value, err := c.blob(nativeMaxRowBytes)
		if err != nil || start-len(*c) > nativeMaxRowBytes {
			return nil, errors.New("invalid native field value or oversized row")
		}
		key := string(name)
		if key == "" {
			key = "_msg"
		}
		if _, ok := fields[key]; ok {
			return nil, errors.New("duplicate native field")
		}
		if exact {
			// Empty values disappear during normalization. Derived event
			// fields are rebuilt from the binary timestamp and label block.
			if len(value) == 0 || !utf8.Valid(value) || !labels && nativeDerivedField(key) {
				return nil, errNativeTransform
			}
			fields[key] = string(value)
		} else {
			fields[key] = strings.ToValidUTF8(string(value), "\ufffd")
		}
	}
	if exact && !labels && fields["_msg"] == "" {
		return nil, errNativeTransform
	}
	return fields, nil
}

func (c *nativeCursor) next() (logdata.Tenant, Record, error) {
	return c.decode(false)
}

func (c *nativeCursor) decode(exact bool) (logdata.Tenant, Record, error) {
	var t logdata.Tenant
	if len(*c) < 8 {
		return t, Record{}, errors.New("missing tenant")
	}
	t.Account = binary.BigEndian.Uint32((*c)[:4])
	t.Project = binary.BigEndian.Uint32((*c)[4:8])
	*c = (*c)[8:]
	raw, err := c.blob(nativeMaxRowBytes)
	if err != nil {
		return t, Record{}, errors.New("missing stream label block")
	}
	tags := nativeCursor(raw)
	labels, err := tags.fields(true, exact)
	if err == errNativeTransform {
		return t, Record{}, err
	}
	if err != nil || len(tags) > 0 {
		return t, Record{}, errors.New("invalid stream label block")
	}
	if len(*c) < 8 {
		return t, Record{}, errors.New("missing timestamp")
	}
	ns := int64(binary.BigEndian.Uint64((*c)[:8]))
	*c = (*c)[8:]
	fields, err := c.fields(false, exact)
	if err != nil {
		return t, Record{}, err
	}
	return t, Record{
		Fields: fields, Timestamp: ns, StreamLabels: labels,
		StreamFields: slices.Collect(maps.Keys(labels)),
	}, nil
}

func appendNativeString(dst []byte, s string) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(s)))
	return append(dst, s...)
}

func nativeDerivedField(k string) bool {
	return k == "_time" || k == "_stream" || k == "_stream_id"
}

func nativeKeys(fields map[string]string, labels bool) ([]string, error) {
	keys := make([]string, 0, len(fields))
	for k, v := range fields {
		if !labels && nativeDerivedField(k) {
			continue
		}
		if len(k) == 0 || len(k) > 128 || !utf8.ValidString(k) || len(v) > nativeMaxRowBytes {
			return nil, errors.New("invalid native field name or size")
		}
		keys = append(keys, k)
	}
	if len(keys) > nativeMaxFields {
		return nil, errors.New("too many native fields")
	}
	slices.Sort(keys)
	return keys, nil
}

func appendNativeFields(dst []byte, keys []string, fields map[string]string, labels bool) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(keys)))
	for _, k := range keys {
		if k == "_msg" && !labels {
			dst = append(dst, 0)
		} else {
			dst = appendNativeString(dst, k)
		}
		dst = appendNativeString(dst, fields[k])
	}
	return dst
}

// AppendNativeV1 appends one uncompressed record. Callers concatenate whole
// records and compress the resulting block once, before the HTTP POST.
func AppendNativeV1(dst []byte, t logdata.Tenant, row logdata.Row) ([]byte, error) {
	if row.Size() > nativeMaxRowBytes {
		return dst, errors.New("native log entry exceeds 2 MiB")
	}
	var labels map[string]string
	if s := row.Fields["_stream"]; s != "" && s != "{}" {
		var err error
		labels, err = logdata.ParseStream(s)
		if err != nil {
			return dst, errors.New("invalid native stream labels")
		}
	}
	labelKeys, err := nativeKeys(labels, true)
	if err != nil {
		return dst, err
	}
	fieldKeys, err := nativeKeys(row.Fields, false)
	if err != nil {
		return dst, err
	}
	tags := appendNativeFields(nil, labelKeys, labels, true)
	dst = binary.BigEndian.AppendUint32(dst, t.Account)
	dst = binary.BigEndian.AppendUint32(dst, t.Project)
	dst = binary.AppendUvarint(dst, uint64(len(tags)))
	dst = append(dst, tags...)
	dst = binary.BigEndian.AppendUint64(dst, uint64(row.Time))
	return appendNativeFields(dst, fieldKeys, row.Fields, false), nil
}
