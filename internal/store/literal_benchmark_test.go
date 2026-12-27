package store

import (
	"fmt"
	"testing"
)

func BenchmarkCachedExactLookup(b *testing.B) {
	for _, n := range []int{1024, 4096} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			var c colBuilder
			for i := range n {
				c.add(i, fmt.Sprintf("%016x%016x", uint64(i)*0x9e3779b97f4a7c15, i))
			}
			d, err := decodeValues(c.data, n)
			requireOK(b, err)
			d.reserveMasks()
			block := ColumnBlock{ctx: b.Context(), loaded: &loadedColumns{n: 1, name: [2]string{"trace"}, v: [2]Vector{d.values}}}
			// Rotate many missing values to account for filter collisions
			// and include hits in the same stream of lookups.
			tests := make([]ColumnTest, 1024)
			for i := range tests {
				key := fmt.Sprintf("%016x%016x", uint64(i)*0x9e3779b97f4a7c15, i+n)
				if i%16 == 0 {
					key = d.values.At(i)
				}
				tests[i] = ColumnTest{Field: "trace", StringExact: true, Literal: key, Accept: func(s string) bool { return s == key }}
			}
			b.ReportAllocs()
			index := 0
			for b.Loop() {
				got, err := block.CountMatches(Selection{end: n}, tests[index:index+1])
				if err != nil || (got == 1) != (index%16 == 0) || got > 1 {
					b.Fatal(index, got, err)
				}
				index = (index + 1) & 1023
			}
		})
	}
}
