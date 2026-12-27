package store

import (
	"slices"
	"strconv"
	"sync"
	"testing"
)

func TestCountCodesClipsAndReusesMasks(t *testing.T) {
	for _, n := range []int{255, 256, 257, 1025, 4095, 4096} {
		for _, distinct := range []int{3, 16, 17, 40, 64, 65} {
			v := storedDictionary(t, n, func(i int) string {
				if i%11 == 0 {
					return ""
				}
				return strconv.Itoa(i % distinct)
			})
			var counts [256]uint16
			check := func(s Selection) {
				t.Helper()
				if !v.CountCodes(s, &counts) {
					if n >= 256 && v.Codes() != nil && distinct < maxMaskedCodes && s.indices == nil && s.Len() >= max(64, 8*len(v.Dictionary())) {
						t.Fatal("didn't use masks", n, distinct, s.Len())
					}
					return
				}
				var want [256]uint16
				for i := range s.Len() {
					want[v.Codes()[s.At(i)]]++
				}
				k := len(v.Dictionary())
				if !slices.Equal(want[:k], counts[:k]) {
					t.Fatalf("%d rows, %d keys, %d..%d: got %v want %v", n, distinct, s.start, s.end, counts[:k], want[:k])
				}
			}
			for _, start := range []int{0, 1, 31, 63, 64, 65, 127, 128, 129, n - 129, n - 64} {
				for _, width := range []int{0, 1, 63, 64, 65, 127, 128, 129, 193, 255, n - start - 1, n - start} {
					check(Selection{start: start, end: min(n, start+width)})
				}
			}
			s := Selection{end: n}
			filtered := s.Filter(func(i int) bool { return i%3 != 0 })
			if v.CountCodes(filtered, &counts) {
				t.Fatal("non-contiguous rows counted as contiguous")
			}
		}
	}
}

func TestCountCodesConcurrentReaders(t *testing.T) {
	v := encodedValues(t, 4096, func(i int) string { return []string{"a", "", "b", "a"}[i%4] })
	var wg sync.WaitGroup
	for j := range 8 {
		wg.Go(func() {
			var counts [256]uint16
			for i := range 128 {
				s := Selection{start: i + j, end: i + j + 2048}
				if !v.CountCodes(s, &counts) || counts[0] != 512 || counts[1] != 1024 || counts[2] != 512 {
					t.Error("wrong clipped counts", counts[:3])
					return
				}
			}
		})
	}
	wg.Wait()
}
