package aggregate

import (
	"math"
	"math/rand/v2"
	"testing"
)

func TestExactIntegerBlock(t *testing.T) {
	const n = 4096
	limit := float64(1<<53 - int64(n)*65535)
	for _, sum := range []float64{0, math.Copysign(0, -1), 42, -99, limit, -limit} {
		if !exactIntegerBlock(sum, n) {
			t.Fatalf("exact value rejected: %g", sum)
		}
	}
	for _, sum := range []float64{limit + 1, -limit - 1, 1 << 53, math.SmallestNonzeroFloat64, -3.125, 1e30, math.Inf(1), math.Inf(-1), math.NaN()} {
		if exactIntegerBlock(sum, n) {
			t.Fatalf("inexact value accepted: %g", sum)
		}
	}
}

func TestDictionaryIntegerSumsPreserveRounding(t *testing.T) {
	rng := rand.New(rand.NewPCG(91, 113))
	for _, n := range []int{1, 3, 17, 255, 4095, 4096} {
		for _, k := range []int{1, 2, 7, 16, 256} {
			codes := make([]byte, n)
			numbers := make([]uint16, n)
			var c columnGroups
			for i := range n {
				codes[i] = byte(rng.IntN(k))
				numbers[i] = uint16(rng.Uint32())
				c.record(codes[i])
			}
			for _, code := range c.order[:c.seen] {
				c.byCode[code] = &group{states: make([]accumulator, 2)}
			}
			limit := float64(1<<53 - int64(n)*65535)
			for _, sum := range []float64{0, math.Copysign(0, -1), -1, 100, limit, -limit, limit + 1, 1e30, -1e30, 0.2, math.Inf(1), math.NaN()} {
				var want [256]float64
				for j, code := range c.order[:c.seen] {
					if j == c.seen-1 {
						want[code] = sum
					} else {
						want[code] = float64(rng.IntN(1 << 28))
					}
					c.byCode[code].states[1].sum = want[code]
				}
				accepted := c.sumCodes(1, codes, numbers)
				if accepted != exactIntegerBlock(sum, n) {
					t.Fatal("unexpected optimization decision", sum, n, k)
				}
				if accepted {
					for i, code := range codes {
						want[code] += float64(numbers[i])
					}
				}
				for _, code := range c.order[:c.seen] {
					a := c.byCode[code].states[1]
					if math.Float64bits(a.sum) != math.Float64bits(want[code]) || a.n != 0 {
						t.Fatalf("n=%d k=%d start=%g code=%d: got %g, want %g", n, k, sum, code, a.sum, want[code])
					}
				}
			}
		}
	}
}
