package store

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func wordTestValue(i int, delimiter string) string {
	return strings.Join([]string{"", "engine", "", "succeeded", fmt.Sprintf("W%c%c", 'a'+i%117/26, 'a'+i%117%26), "target", "行き先." + strconv.Itoa(i*19%181), "⛵", "cost=0", "for", "route", "A_B", ""}, delimiter)
}

func wordTestColumn(rows int, sparse bool) *colBuilder {
	c := new(colBuilder)
	for i := range rows {
		if sparse && (i%7 == 0 || i < 187 || i >= rows-10) {
			continue
		}
		if i%113 == 0 {
			c.add(i, "")
		} else {
			c.add(i, wordTestValue(i, " "))
		}
	}
	return c
}

func TestWordEncodings(t *testing.T) {
	for _, sparse := range []bool{false, true} {
		const rows = 3581
		c := wordTestColumn(rows, sparse)
		raw := c.wordValues(rows)
		if len(raw) == 0 || (raw[0]&wordSparse != 0) != sparse || len(raw)*2 > len(c.data) || raw[1] != 254 {
			t.Fatalf("encoded length %d of %d", len(raw), len(c.data))
		}
		col := column{expanded: uint32(len(c.data))}
		data, err := col.expandWords(raw, rows)
		requireOK(t, err)
		if !bytes.Equal(data, c.data) {
			t.Fatal("missed bytes on round trip")
		}
		got := wordFilter(raw, rows, maxTokenFilterBytes)
		if len(got) == 0 || !bytes.Equal(got, c.tokenFilter()) {
			t.Fatal("dictionary and literal tokenization differed from full scan")
		}
		if wordFilter(raw, rows, len(got)-1) != nil {
			t.Fatal("filter exceeded its budget")
		}
		for _, pos := range []int{0, 1, 2, 6, 7, 12, len(raw) / 3, len(raw) / 2, len(raw) - 13, len(raw) - 1} {
			if _, err := col.expandWords(raw[:pos], rows); err == nil {
				t.Fatalf("accepted truncation at %d", pos)
			}
			corrupt := slices.Clone(raw)
			corrupt[pos] ^= 0x40
			if b, err := col.expandWords(corrupt, rows); err == nil && !bytes.Equal(b, c.data) {
				t.Fatalf("undetected corruption at %d", pos)
			}
		}
		if _, err := col.expandWords(append(slices.Clone(raw), 0), rows); err == nil {
			t.Fatal("trailing bytes")
		}
		for _, n := range []int{0, len(c.data) - 1, len(c.data) + 1, maxWordColumn + 1} {
			if _, err := (column{expanded: uint32(n)}).expandWords(raw, rows); err == nil {
				t.Fatal("invalid expansion size", n)
			}
		}
	}
}

func TestWordsDeclineUnprofitableOrUnbounded(t *testing.T) {
	for _, sample := range []string{"foo", "a.b.c.d.e.example.net", strings.Repeat(" x", maxWordValue), " ", strings.Repeat(" ", maxWordValue)} {
		var c colBuilder
		for i := range 512 {
			c.add(i, sample)
		}
		if c.wordValues(512) != nil {
			t.Fatalf("unexpected choice for %d-byte sample", len(sample))
		}
	}
	c := wordTestColumn(4095, false)
	c.add(4095, strings.Repeat(" ", maxWordValue+1))
	if c.wordValues(4096) != nil {
		t.Fatal("oversized value")
	}
}

func TestWordPart(t *testing.T) {
	const n = 1987
	rows := make([]logdata.Row, n)
	for i := range rows {
		r := testRow(tenantA, testTime.UnixNano()+int64(i), wordTestValue(i, " "))
		if i%3 != 0 {
			r.Fields["resource"] = wordTestValue(i+2, "/")
		}
		rows[i] = r
	}
	dir, opts := t.TempDir(), stagedOptions("sync")
	db := openTest(t, dir, opts)
	requireOK(t, db.Write(t.Context(), tenantA, rows))
	awaitStaging(t, db)
	for _, onDisk := range []bool{false, true} {
		p := db.days["20261225"]
		var a *part
		if onDisk {
			a = p.parts[0]
		} else {
			a = p.staged[0]
		}
		for _, name := range []string{"_msg", "resource"} {
			c := indexColumn(t, a.blocks[0], name)
			if c.codec != indexWords || c.Packed >= c.expanded {
				t.Fatalf("%s codec=%d", name, c.codec)
			}
			cols := []string{name}
			got := readTest(t, db, tenantA, ScanOptions{Columns: cols, Hints: []Hint{{Field: name, Value: "行き先", Word: true}}})
			if len(got) != n {
				t.Fatalf("filtered %d real rows", n-len(got))
			}
			for i, r := range got {
				checkProjection(t, r, rows[i], cols)
			}
			requireOK(t, db.ScanBlocks(t.Context(), tenantA, ScanOptions{}, func(view *ColumnBlock) error {
				sel, err := view.SelectTime(0, 0)
				if err != nil {
					return err
				}
				sel = sel.Filter(func(i int) bool { return i%19 == 0 })
				got, err := view.Rows(sel, cols, false)
				if err != nil {
					return err
				}
				for i, r := range got {
					checkProjection(t, r, rows[sel.At(i)], cols)
				}
				return nil
			}))
		}
		if !onDisk {
			requireOK(t, db.Close())
			db = openTest(t, dir, opts)
			continue
		}
		file, err := os.ReadFile(a.path)
		requireOK(t, err)
		reader := bytes.NewReader(file)
		total, err := VerifyPart(t.Context(), reader, a.size, "20261225")
		requireOK(t, err)
		if total != n {
			t.Fatal(total)
		}
		footer := file[len(file)-footerSize:]
		size := int(binary.LittleEndian.Uint32(footer))
		copy(footer[12:], "OVL6")
		packed := file[len(file)-footerSize-size : len(file)-footerSize]
		binary.LittleEndian.PutUint32(footer[8:], indexChecksum(packed, footer[:8], "OVL6"))
		if _, err := readPartIndex(reader, a.size, "old"); err == nil {
			t.Fatal("word tag accepted in OVL6")
		}
	}
}

func FuzzWordDecoder(f *testing.F) {
	for _, sparse := range []bool{false, true} {
		// Hand-encoded so the decoder is tested independently of the writer.
		var c colBuilder
		keys := []byte{' ', 1, 0, 0, 0, 0, 9}
		step := 1
		if sparse {
			step = 2
			keys[0] |= wordSparse
			keys = append(keys, 0b10101)
		}
		for i := range 3 {
			c.add(i*step, "loaded loaded")
		}
		binary.LittleEndian.PutUint32(keys[2:], crc32.Checksum(c.data, crcTable))
		keys = append(keys, 6)
		keys = append(keys, "loaded"...)
		keys = append(keys, 1, 1, 1, 1, 0, 1, 0, 1, 0)
		col := column{expanded: uint32(len(c.data))}
		if got, err := col.expandWords(keys, step*2+1); err != nil || !bytes.Equal(got, c.data) {
			f.Fatal("failed to decode independent sample", err)
		}
		f.Add(keys, uint16(step*2+1), col.expanded)
	}
	f.Add([]byte{32, 1, 0, 0, 0, 0, 2, 3, 'a', 'b', 'c', 1, 0}, uint16(1), uint32(20))
	f.Fuzz(func(t *testing.T, buf []byte, rows uint16, expanded uint32) {
		if len(buf) > maxWordColumn {
			return
		}
		c := column{expanded: expanded}
		if got, err := c.expandWords(buf, int(rows)); err == nil && len(got) != int(expanded) {
			t.Fatal("output length", len(got))
		}
	})
}

func FuzzWordRoundtrip(f *testing.F) {
	f.Add("a test 你好 /", byte(0))
	f.Add("/slashes//and/more/", byte(1))
	f.Add("\x00\xc0 \xff\u0001", byte(17))
	f.Fuzz(func(t *testing.T, part string, key byte) {
		if len(part) > 1024 {
			return
		}
		delim := " "
		if key&1 != 0 {
			delim = "/"
		}
		var c colBuilder
		const rows = 512
		for i := range rows {
			if key&2 != 0 && i%5 == 0 {
				continue
			}
			v := "test" + delim + "init" + delim + part + delim + "value" + delim + strconv.Itoa((i+int(key))%29) + delim + "property" + delim + "store"
			c.add(i, v)
		}
		raw := c.wordValues(rows)
		if raw == nil {
			return
		}
		col := column{expanded: uint32(len(c.data))}
		got, err := col.expandWords(raw, rows)
		requireOK(t, err)
		if !bytes.Equal(got, c.data) {
			t.Fatal("lost bytes")
		}
		if full, index := c.tokenFilter(), wordFilter(raw, rows, maxTokenFilterBytes); full != nil && !bytes.Equal(full, index) {
			t.Fatal("different token filter")
		}
	})
}

func BenchmarkWords(b *testing.B) {
	for _, sparse := range []bool{false, true} {
		c := wordTestColumn(maxBlockRows, sparse)
		raw := c.wordValues(maxBlockRows)
		col := column{expanded: uint32(len(c.data))}
		b.Run(fmt.Sprintf("encode/sparse=%v", sparse), func(b *testing.B) {
			b.SetBytes(int64(len(c.data)))
			for b.Loop() {
				c.wordValues(maxBlockRows)
			}
		})
		b.Run(fmt.Sprintf("expand/sparse=%v", sparse), func(b *testing.B) {
			b.SetBytes(int64(len(c.data)))
			for b.Loop() {
				_, err := col.expandWords(raw, maxBlockRows)
				requireOK(b, err)
			}
		})
	}
}
