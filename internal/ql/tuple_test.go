package ql

import (
	"hash/maphash"
	"strings"
	"testing"
)

func TestTupleLookup(t *testing.T) {
	// Include prefix boundaries, embedded NULs and a missing cell.
	fields := map[string]string{"a": strings.Repeat("a", 127), "b": strings.Repeat("b", 128), "c": "\x00"}
	key := FieldTuple(fields, []string{"a", "b", "c", "missing"})
	want := "\x7f" + fields["a"] + "\x80\x01" + fields["b"] + "\x01\x00\x00"
	size := key.Size()
	if size != int64(len(want)) || key.Hash(tupleSeed) != maphash.String(tupleSeed, want) {
		t.Fatal("streamed key differs from its length-prefixed encoding")
	}
	var index TupleIndex[int]
	entry := index.Insert(key, size)
	if entry.Key != want {
		t.Fatal("wrong encoding")
	}
	// Force a same-size collision ahead of the real entry.
	hash := key.Hash(tupleSeed)
	index.buckets[hash] = &TupleEntry[int]{Key: want[:len(want)-2] + "x\x00", next: entry}
	if index.Lookup(key, size) != entry {
		t.Fatal("collision hid the matching tuple")
	}
	fields["c"] = "y"
	if entry.Key != want || index.Lookup(key, key.Size()) != nil {
		t.Fatal("retained a borrowed input")
	}
}

func TestTupleProbeSkipsOversizedValues(t *testing.T) {
	var index TupleIndex[int]
	key := FieldTuple(map[string]string{"a": "x"}, []string{"a", "a"})
	index.Insert(key, key.Size())
	large := Tuple{Count: 2, Value: func(int) string { t.Fatal("read a value after ruling out a match by size"); return "" }}
	if index.Lookup(large, 1<<20) != nil {
		t.Fatal("unexpected match")
	}
}
