package logdata

import (
	"fmt"
	"math"
	"strings"
	"testing"
	"unsafe"
)

func TestStringCacheMaxLen(t *testing.T) {
	const table = int64(unsafe.Sizeof(StringCache{}))
	const streamThreshold = 256*StreamIDLen + 128*2*StreamIDLen
	for _, tc := range []struct {
		text int64
		want int
	}{
		{-table, 0}, {511, 0}, {512, 2}, {streamThreshold - 1, StreamIDLen - 1},
		{streamThreshold, StreamIDLen}, {streamThreshold + 384, StreamIDLen + 1},
		{maxCachedBytes - 1, (maxCachedBytes - 1 - 128*StreamIDLen) / 384}, {maxCachedBytes, math.MaxInt},
	} {
		if got := StringCacheMaxLen(table+tc.text, math.MaxInt); got != tc.want {
			t.Fatalf("text budget %d: length %d, want %d", tc.text, got, tc.want)
		}
	}
	if got := StringCacheMaxLen(math.MaxInt64, 17); got != 17 {
		t.Fatal("increased explicit string length", got)
	}

	// Exercise the actual cache under churn, including the discontinuity
	// when canonical stream labels and their IDs become eligible.
	for _, text := range []int64{512, streamThreshold - 1, streamThreshold, 65536, maxCachedBytes} {
		n := StringCacheMaxLen(table+text, 1024)
		c := NewStringCache(n)
		for i := range 1024 {
			value := fmt.Sprintf("%0*d", n, i)
			c.name(i%scalarMembers, "", []byte(value))
			c.intern([]byte(value))
			if n >= StreamIDLen {
				labels := map[string]string{"s": strings.Repeat("v", n-10) + fmt.Sprintf("%04d", i)}
				c.StreamIdentity(Tenant{}, labels, []string{"s"})
			}
			if int64(c.used) > text {
				t.Fatalf("max length %d: retained %d bytes, budget %d", n, c.used, text)
			}
		}
		assertCacheSize(t, c)
	}
}
