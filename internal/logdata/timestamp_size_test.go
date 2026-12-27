package logdata

import (
	"math"
	"math/rand/v2"
	"strings"
	"testing"
)

func TestFormatTimeLen(t *testing.T) {
	check := func(ns int64) {
		stamp := FormatTime(ns)
		if got := FormatTimeLen(ns); got != len(stamp) {
			t.Fatalf("FormatTimeLen(%d)=%d, expected %d for %s", ns, got, len(stamp), stamp)
		}
	}
	check(math.MinInt64)
	check(math.MaxInt64)
	for _, epoch := range []int64{-9e18, -1e9, 0, 1e9, 9e18} {
		check(epoch)
		for unit := int64(1); unit <= 1e9; unit *= 10 {
			check(epoch - unit)
			check(epoch + unit)
		}
	}
	rng := rand.New(rand.NewPCG(20261225, 42))
	for range 50_000 {
		check(int64(rng.Uint64()))
	}
}

func TestStreamIDLen(t *testing.T) {
	for _, tenant := range []Tenant{{}, {12, 4}, {math.MaxUint32, math.MaxUint32}} {
		for _, labels := range []string{"{}", `{service="edge",region="Zürich"}`, strings.Repeat("x", 8192)} {
			if got := len(StreamID(tenant, labels)); got != StreamIDLen {
				t.Fatalf("stream ID size %d, expected %d", got, StreamIDLen)
			}
		}
	}
}
