package ql

import (
	"math"
	"math/big"
	"testing"
	"time"
)

func checkBucket(t *testing.T, ns, step, offset int64) {
	t.Helper()
	want, rem := ns, int64(0)
	if step > 0 {
		n := big.NewInt(ns)
		r := new(big.Int).Add(n, big.NewInt(offset))
		r.Mod(r, big.NewInt(step))
		rem = r.Int64()
		n.Sub(n, r)
		want = math.MinInt64
		if n.IsInt64() {
			want = n.Int64()
		}
	}
	got := Bucket(ns, time.Duration(step), time.Duration(offset))
	r := BucketRemainder(ns, time.Duration(step), time.Duration(offset))
	if got != want || r != rem {
		t.Fatalf("Bucket(%d, %d, %d) start %d, remainder %d, expected %d, %d", ns, step, offset, got, r, want, rem)
	}
}

func TestBucketExtremeSignedRanges(t *testing.T) {
	values := []int64{math.MinInt64, math.MinInt64 + 1, -1<<62 - 1, -1 << 62, -100, -1, 0, 1, 2, 10, 99, 1 << 62, 1<<62 + 1, math.MaxInt64 - 1, math.MaxInt64}
	for _, ns := range values {
		for _, step := range values {
			for _, offset := range values {
				checkBucket(t, ns, step, offset)
			}
		}
	}
}

func FuzzBucket(f *testing.F) {
	f.Add(int64(math.MaxInt64-1), int64(math.MaxInt64), int64(math.MaxInt64-1))
	f.Add(int64(math.MinInt64), int64(math.MaxInt64), int64(math.MinInt64))
	f.Add(int64(-1), int64(10), int64(-4))
	f.Fuzz(checkBucket)
}
