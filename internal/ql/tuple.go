package ql

import (
	"encoding/binary"
	"hash/maphash"
	"math"
	"strings"
)

// Tuple borrows the current row for a lookup. Repeated field names need
// neither a slice of values nor an expanded string.
type Tuple struct {
	Count int
	Value func(int) string
}

func FieldTuple(fields map[string]string, keys []string) Tuple {
	return Tuple{Count: len(keys), Value: func(i int) string { return fields[keys[i]] }}
}

// Size includes the length prefixes that separate arbitrary binary values.
// An unrepresentable string cannot match any stored key or fit a reservation.
func (t Tuple) Size() int64 {
	if t.Count == 1 {
		return int64(len(t.Value(0)))
	}
	var size int64
	var buf [binary.MaxVarintLen64]byte
	for i := range t.Count {
		n := int64(len(t.Value(i)))
		prefix := int64(binary.PutUvarint(buf[:], uint64(n)))
		if n > math.MaxInt-size-prefix {
			return math.MaxInt64
		}
		size += n + prefix
	}
	return size
}

func (t Tuple) Hash(seed maphash.Seed) uint64 {
	if t.Count == 1 {
		return maphash.String(seed, t.Value(0))
	}
	var h maphash.Hash
	h.SetSeed(seed)
	var buf [binary.MaxVarintLen64]byte
	for i := range t.Count {
		v := t.Value(i)
		h.Write(binary.AppendUvarint(buf[:0], uint64(len(v))))
		h.WriteString(v)
	}
	return h.Sum64()
}

func (t Tuple) equal(key string) bool {
	if t.Count == 1 {
		return key == t.Value(0)
	}
	for i := range t.Count {
		v := t.Value(i)
		n, p := binary.Uvarint([]byte(key[:min(len(key), binary.MaxVarintLen64)]))
		if p <= 0 || n != uint64(len(v)) || !strings.HasPrefix(key[p:], v) {
			return false
		}
		key = key[p+len(v):]
	}
	return key == ""
}

func (t Tuple) encode(size int64) string {
	if t.Count == 1 {
		return strings.Clone(t.Value(0))
	}
	var b strings.Builder
	b.Grow(int(size))
	var buf [binary.MaxVarintLen64]byte
	for i := range t.Count {
		v := t.Value(i)
		b.Write(binary.AppendUvarint(buf[:0], uint64(len(v))))
		b.WriteString(v)
	}
	return b.String()
}

var tupleSeed = maphash.MakeSeed()

// TupleIndex stores keys for one fixed field list. The hash only finds
// candidates. A lookup checks the full key without reserving more space.
type TupleIndex[T any] struct {
	buckets map[uint64]*TupleEntry[T]
	largest int64
}

// TupleEntry holds the owned key and its associated state.
type TupleEntry[T any] struct {
	Key   string
	Value T
	next  *TupleEntry[T]
}

func (x *TupleIndex[T]) Lookup(t Tuple, size int64) *TupleEntry[T] {
	if x.buckets == nil || size > x.largest {
		return nil
	}
	for e := x.buckets[t.Hash(tupleSeed)]; e != nil; e = e.next {
		if int64(len(e.Key)) == size && t.equal(e.Key) {
			return e
		}
	}
	return nil
}

// Insert owns the encoded key. Call only after reserving its size.
func (x *TupleIndex[T]) Insert(t Tuple, size int64) *TupleEntry[T] {
	key := t.encode(size)
	h := maphash.String(tupleSeed, key)
	if x.buckets == nil {
		x.buckets = make(map[uint64]*TupleEntry[T])
	}
	x.largest = max(x.largest, size)
	e := &TupleEntry[T]{Key: key, next: x.buckets[h]}
	x.buckets[h] = e
	return e
}
