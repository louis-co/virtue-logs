package store

import (
	"cmp"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func orderFixture(n, size int, shape string) []batch {
	rng := rand.New(rand.NewPCG(4, 9))
	order := rng.Perm(n)
	out := make([]batch, n)
	for s, id := range order {
		b := &out[s]
		if s%2 != 0 {
			b.packed = new(logdata.PackedRows)
		}
		for i := range size {
			ts := int64(id*size+i) * 1000000
			switch shape {
			case "sorted":
				ts = int64(s*size+i) * 1000000
			case "touch":
				ts = int64(id*(size-1) + i)
			case "overlap":
				ts = int64(id + i*n)
			case "reverse":
				ts = int64((id+1)*size - i)
			case "ties":
				ts = int64((id*size + i) / 7)
			case "random":
				ts = int64(rng.Uint64())
			case "extrema":
				ts = []int64{math.MinInt64, 0, math.MaxInt64, 0, -1}[id%5]
			}
			if b.packed == nil {
				b.rows = append(b.rows, logdata.Row{Time: ts})
			} else {
				b.packed.Rows = append(b.packed.Rows, logdata.PackedRow{Time: ts})
			}
			b.extend(i, ts)
		}
	}
	return out
}

func TestOrderRowsBatchPermutations(t *testing.T) {
	for _, shape := range []string{"sorted", "permuted", "touch", "overlap", "reverse", "ties", "random", "extrema"} {
		for _, n := range []int{2, 5, 32, 256, 257} {
			batches := orderFixture(n, 300, shape)
			batches = slices.Insert(batches, 1, batch{})
			want := []rowOrder{}
			for i, b := range batches {
				for j, r := range b.rows {
					want = append(want, rowOrder{r.Time, uint32(i), uint32(j)})
				}
				if b.packed != nil {
					for j, r := range b.packed.Rows {
						want = append(want, rowOrder{r.Time, uint32(i), uint32(j)})
					}
				}
			}
			slices.SortStableFunc(want, func(a, b rowOrder) int { return cmp.Compare(a.Time, b.Time) })
			for pass := range 2 {
				if !slices.Equal(orderRows(batches), want) {
					t.Fatalf("%s, %d batches, pass %d", shape, n, pass)
				}
				for i := range batches {
					batches[i].first, batches[i].last = int64(n-i), int64(n-i)
				}
			}
		}
	}
}

func BenchmarkOrderBySource(b *testing.B) {
	for _, shape := range []string{"permuted", "sorted", "overlap", "random"} {
		b.Run(shape, func(b *testing.B) {
			batches := orderFixture(24, 1000, shape)
			b.ReportAllocs()
			for b.Loop() {
				if len(orderRows(batches)) != 24000 {
					b.Fatal("row count")
				}
			}
		})
	}
}
