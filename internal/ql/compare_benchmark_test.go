package ql

import (
	"fmt"
	"strconv"
	"testing"
	"time"
)

func compareFixtures() []struct {
	name   string
	sample func(i int) string
} {
	return []struct {
		name   string
		sample func(int) string
	}{
		{"URL", func(i int) string {
			return fmt.Sprintf("https://www.google.invalid/page/%03d?hit=%07d", i*137%1000, i)
		}},
		{"Host", func(i int) string {
			return fmt.Sprintf("edge-prod-v2-node%05d", i*137%10000)
		}},
		{"Trace", func(i int) string {
			x := uint64(i+1) * 0x9e3779b97f4a7c15
			return fmt.Sprintf("%016x%016x", x, x*3)
		}},
		{"UUID", func(i int) string {
			x := uint64(i+1) * 0x9e3779b97f4a7c15
			return fmt.Sprintf("%08x-%04x-45b1-934f-%012x", uint32(x), uint16(x>>32), x&0xffffffffffff)
		}},
		{"Timestamp", func(i int) string {
			return time.Unix(1800000000, int64(i)*37).UTC().Format(time.RFC3339Nano)
		}},
		{"Date", func(i int) string {
			return time.Unix(1800000000+86400*int64(i), 0).UTC().Format(time.DateOnly)
		}},
		{"IPv4", func(i int) string {
			return fmt.Sprintf("10.0.%d.%d", i/256, i%256)
		}},
		{"IPv6", func(i int) string {
			return fmt.Sprintf("2001:db8:8::%x", i+1)
		}},
		{"Integer", func(i int) string {
			return strconv.Itoa(i * 137 % 10000)
		}},
		{"NanoID", func(i int) string {
			return strconv.FormatInt(1800000000000000000+int64(i), 10)
		}},
		{"Uint64", func(i int) string {
			return strconv.FormatUint(18446744073709551615-uint64(i), 10)
		}},
		{"Signed", func(i int) string {
			return strconv.Itoa(i - 1024)
		}},
		{"Float", func(i int) string {
			return fmt.Sprintf("%d.%03d", i/10, i%1000)
		}},
		{"Units", func(i int) string {
			return fmt.Sprintf("%dms%dus", i, i%5)
		}},
	}
}

// One operation feeds a field of 2,048 prebuilt values through a minimum
// accumulator. Keep fixture generation outside the timer.
func BenchmarkCompareExtrema(b *testing.B) {
	for _, tc := range compareFixtures() {
		b.Run(tc.name, func(b *testing.B) {
			const n = 2048
			in := make([]string, n)
			for i := range in {
				in[i] = tc.sample(i)
			}
			b.ReportAllocs()
			for b.Loop() {
				best := in[0]
				for _, v := range in[1:] {
					if Compare(v, best) < 0 {
						best = v
					}
				}
				if best == "" {
					b.Fatal("unexpected empty value")
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/(float64(b.N)*(n-1)), "ns/compare")
		})
	}
}
