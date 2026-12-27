package membudget

import (
	"testing"
	"testing/fstest"
)

func TestCgroupMemory(t *testing.T) {
	files := fstest.MapFS{
		"memory.max":                     {Data: []byte("max\n")},
		"a/memory.max":                   {Data: []byte("200000000\n")},
		"a/b/memory.max":                 {Data: []byte("max\n")},
		"a/c/memory.max":                 {Data: []byte("100000000\n")},
		"memory/memory.limit_in_bytes":   {Data: []byte("9223372036854771712")},
		"memory/d/memory.limit_in_bytes": {Data: []byte("369012")},
	}
	for membership, want := range map[string]int64{
		"0::/a/b\n": 200000000, "0::/a/c\n": 100000000, "10:memory,io:/d\n9:cpu:/a": 369012, "2:memory:/elsewhere": 0, "0::/": 0, "unreadable": 0,
	} {
		if x := cgroupMemory(files, membership); x != want {
			t.Errorf("%q: got %d want %d", membership, x, want)
		}
	}
}
