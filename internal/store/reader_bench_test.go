package store

import (
	"os"
	"path/filepath"
	"testing"
)

// BenchmarkPartReads includes opening and closing the file for each scan.
// Both backends copy into the same caller-owned buffer. No decoded cache or
// decompression hides the cost of sparse reads or of preparing the mapping.
func BenchmarkPartReads(b *testing.B) {
	const size = 8 << 20
	p := &part{path: filepath.Join(b.TempDir(), "part.ovl"), size: size}
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i * 37)
	}
	requireOK(b, os.WriteFile(p.path, data, 0600))
	for _, work := range []struct {
		name                  string
		count, length, stride int
		stream                bool
	}{
		{"point", 1, 256, 0, false},
		{"sparse", 8, 1024, 384 << 10, false},
		{"narrow", 128, 256, 8192, false},
		{"wide", 512, 512, 4096, false},
		{"dense", 1024, 8192, 8192, false},
		{"merge", 1024, 8192, 8192, true},
	} {
		b.Run(work.name, func(b *testing.B) {
			modes := []string{"default", "pread", "no-mincore"}
			if work.stream {
				modes = []string{"default", "no-hints"}
			}
			for _, mode := range modes {
				b.Run(mode, func(b *testing.B) {
					cfg := DefaultReadOptions()
					cfg.DisableMmap = mode == "pread"
					cfg.DisableFadvise = mode == "no-hints"
					cfg.DisableMincore = mode == "no-mincore"
					reads, err := newPartReads(&cfg)
					requireOK(b, err)
					buf := make([]byte, work.length)
					b.SetBytes(int64(work.length * work.count))
					b.ReportAllocs()
					for b.Loop() {
						f := lazyPart{part: p, ctx: b.Context(), reads: reads, stream: work.stream}
						for i := 0; i < work.count; i++ {
							if n, err := f.ReadAt(buf, int64(i*work.stride)); err != nil || n != len(buf) {
								b.Fatal(n, err)
							}
						}
						f.close()
					}
				})
			}
		})
	}
}
