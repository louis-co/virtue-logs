package store

import (
	"bytes"
	"hash/crc32"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"testing"
)

// Synthetic physical layout. A dense block of moderately small columns
// and several out-of-line filters makes alternating reads expensive.
func denseCopyFixture(t testing.TB, dir string, n int) *part {
	t.Helper()
	f, err := os.CreateTemp(dir, "columns-")
	requireOK(t, err)
	p := &part{path: f.Name()}
	rng := rand.New(rand.NewPCG(12, 41))
	chunk := func(n int) []byte {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(rng.Uint32())
		}
		return b
	}
	for j := range n {
		b := block{Rows: maxBlockRows}
		for k := range 20 {
			data := chunk(8000 + rng.IntN(1024))
			c := column{Name: "col" + strconv.Itoa(100+k), Raw: uint32(len(data)), Packed: uint32(len(data)), Offset: p.size, CRC: crc32.Checksum(data, crcTable)}
			_, err = f.Write(data)
			requireOK(t, err)
			p.size += int64(len(data))
			b.Columns = append(b.Columns, c)
		}
		b.Columns = append(b.Columns, column{Name: "constant", Const: strconv.Itoa(j)})
		p.blocks = append(p.blocks, b)
	}
	p.dataEnd = p.size
	for _, b := range p.blocks {
		for k := 0; k < 20; k += 3 {
			data := chunk(1025)
			c := &b.Columns[k]
			c.filterAt = p.size
			c.filterSize = uint32(len(data))
			c.filterCRC = crc32.Checksum(data, crcTable)
			_, err = f.Write(data)
			requireOK(t, err)
			p.size += int64(len(data))
		}
	}
	requireOK(t, f.Close())
	return p
}

func TestDenseCopyContiguous(t *testing.T) {
	dir := t.TempDir()
	p := denseCopyFixture(t, dir, 28)
	q := denseCopyFixture(t, dir, 2)
	reads, err := newPartReads(nil)
	requireOK(t, err)
	w, err := createPart(dir)
	requireOK(t, err)
	defer w.abort()
	requireOK(t, w.copyParts(t.Context(), reads, []*part{p, q}))
	out, err := os.ReadFile(w.f.Name())
	requireOK(t, err)
	var index int
	var offset int64
	for _, src := range []*part{p, q} {
		raw, err := os.ReadFile(src.path)
		requireOK(t, err)
		if !bytes.Equal(raw[:src.dataEnd], out[offset:offset+src.dataEnd]) {
			t.Fatal("column content changed")
		}
		for _, b := range src.blocks {
			for j, c := range b.Columns {
				dst := w.blocks[index].Columns[j]
				if c.Packed > 0 && dst.Offset != offset+c.Offset || c.Packed == 0 && dst.Offset != c.Offset {
					t.Fatal("wrong offset", index, j)
				}
				if c.filterSize != 0 && (c.Filter != nil || !bytes.Equal(dst.Filter, raw[c.filterAt:c.filterAt+int64(c.filterSize)])) {
					t.Fatal("filter missing or source mutated", index, j)
				}
			}
			index++
		}
		offset += src.dataEnd
	}
	if w.pos != offset || int64(len(out)) != offset {
		t.Fatal(w.pos, len(out), offset)
	}
}

func TestDenseCopyRejectsBadLayout(t *testing.T) {
	dir := t.TempDir()
	reads, err := newPartReads(nil)
	requireOK(t, err)
	for _, kind := range []string{"filter checksum", "column range", "column checksum"} {
		t.Run(kind, func(t *testing.T) {
			p := denseCopyFixture(t, dir, 3)
			c := &p.blocks[2].Columns[18]
			switch kind {
			case "filter checksum":
				c.filterCRC ^= 1
			case "column range":
				c.Offset++
			case "column checksum":
				c.CRC ^= 1
			}
			w, err := createPart(dir)
			requireOK(t, err)
			defer w.abort()
			if err := w.copyParts(t.Context(), reads, []*part{p}); err == nil || !strings.Contains(err.Error(), kind) {
				t.Fatalf("expected %s: %v", kind, err)
			}
		})
	}
}

func BenchmarkDenseCopy(b *testing.B) {
	dir := b.TempDir()
	p := denseCopyFixture(b, dir, 40)
	reads, err := newPartReads(nil)
	requireOK(b, err)
	b.SetBytes(p.size)
	b.ReportAllocs()
	for b.Loop() {
		w, err := createPart(dir)
		requireOK(b, err)
		err = w.copyParts(b.Context(), reads, []*part{p})
		w.abort()
		requireOK(b, err)
	}
}
