package logdata

import (
	"bytes"
	"fmt"
	"testing"
)

// Match the original scalar scanner's position on every exit. The
// escaped-value path resumes at the first backslash.
func checkQuoteScan(t *testing.T, src []byte, start int) {
	end, ok := start, false
	for i := start; i < len(src); i++ {
		c := src[i]
		if c == '"' {
			end, ok = i+1, true
			break
		}
		if c == '\\' || c < 32 {
			end = i
			break
		}
	}
	p := scalarObject{pos: start, src: src}
	if got := p.quoted(); got != ok || p.pos != end {
		t.Fatalf("scan(%x, %d) = %t, %d; want %t, %d", src, start, got, p.pos, ok, end)
	}
}

func TestQuoteScan(t *testing.T) {
	for start := range 8 {
		for length := range 33 {
			s := bytes.Repeat([]byte{'a'}, start+length)
			checkQuoteScan(t, s, start)
			for x := range 256 {
				s = append(s, byte(x), ' ', 0x21, 0x23, ']', '"', 0, 0xff, 0)
				checkQuoteScan(t, s, start)
				s = s[:start+length]
			}
		}
	}
}

func FuzzQuoteScan(f *testing.F) {
	for _, s := range []string{"", "ordinary value", "valid \" end", "é漢🦔", "12345678\\\"", "utf8 \xff\x1f \x00\""} {
		f.Add([]byte(s), uint8(0))
	}
	f.Fuzz(func(t *testing.T, s []byte, offset uint8) {
		checkQuoteScan(t, s, min(int(offset), len(s)))
	})
}

func BenchmarkQuoteScan(b *testing.B) {
	for _, n := range []int{2, 8, 15, 36, 128, 1024} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			p := scalarObject{src: append(bytes.Repeat([]byte("x"), n), '"', ',', '"', 's', 'e', 'r', 'v', 'i', 'c', 'e', '"')}
			b.SetBytes(int64(n))
			for b.Loop() {
				p.pos = 0
				if !p.quoted() || p.pos != n+1 {
					b.Fatal("invalid end")
				}
			}
		})
	}
}
