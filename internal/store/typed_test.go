package store

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func sparseUUID(i int) string {
	return fmt.Sprintf("%08x-abc1-42af-990d-%012x", uint32(i)*1327217885, uint64(i)*41119)
}

func typedTestColumn(n int, kind byte, dense bool) colBuilder {
	var c colBuilder
	for i := range n {
		if !dense && (i%5 == 2 || i >= 129 && i <= 261 || i == n-1) {
			continue
		}
		var v string
		switch kind &^ typedUpper {
		case typedUint:
			v = strconv.Itoa(i * 31)
		case typedIP:
			v = fmt.Sprintf("%d.%d.%d.%d", i&255, i>>8, 255-i%196, (91*i)%131)
		case typedUUID:
			v = sparseUUID(i)
		case typedHex:
			v = fmt.Sprintf("%016x", uint64(i)*15179883399411)
		}
		if kind&typedUpper != 0 {
			v = strings.ToUpper(v)
		}
		c.add(i, v)
	}
	return c
}

func TestTypedColumns(t *testing.T) {
	for _, n := range []int{61, 64, 65, 129, 415, 4095, 4096} {
		for _, kind := range []byte{typedUint, typedIP, typedHex, typedUUID, typedHex | typedUpper, typedUUID | typedUpper} {
			c := typedTestColumn(n, kind, false)
			enc := c.typedValues(n)
			if len(enc) == 0 || enc[0] != kind {
				t.Fatalf("kind %d, rows %d", kind, n)
			}
			col := column{expanded: uint32(len(c.data))}
			got, err := col.expandTyped(enc, n)
			requireOK(t, err)
			if !bytes.Equal(got, c.data) {
				t.Fatalf("kind %d, rows %d not lossless", kind, n)
			}
			for _, i := range []int{0, 1, 2, 6, 6 + (n+7)/8, len(enc) - 1} {
				bad := slices.Clone(enc)
				bad[i] ^= 1
				if _, err := col.expandTyped(bad, n); err == nil {
					t.Fatalf("corruption in %d, %d rows, byte %d", kind, n, i)
				}
			}
			if _, err = col.expandTyped(enc[:len(enc)-1], n); err == nil {
				t.Fatal("truncation")
			}
			if _, err = col.expandTyped(append(enc, 1), n); err == nil {
				t.Fatal("trailing byte")
			}
		}
	}
	for width := 1; width <= 64; width++ {
		span := uint64(1)<<uint(width) - 1
		var c colBuilder
		for i := range 1100 {
			if i%5 == 2 {
				continue
			}
			v := uint64(i) * 0x9e3779b97f4a7c15 & span
			if i == 1 {
				v = span
			}
			c.add(i, strconv.FormatUint(v, 10))
		}
		enc := c.typedValues(1100)
		if len(enc) == 0 || int(enc[1]) != width {
			t.Fatal(width)
		}
		got, err := (column{expanded: uint32(len(c.data))}).expandTyped(enc, 1100)
		requireOK(t, err)
		if !bytes.Equal(got, c.data) {
			t.Fatal(width)
		}
		if width == 64 {
			binary.LittleEndian.PutUint64(enc[6+(1100+7)/8:], math.MaxUint64)
			if _, err = (column{expanded: uint32(len(c.data))}).expandTyped(enc, 1100); err == nil {
				t.Fatal("overflow")
			}
		}
	}
}

func TestTypedFallback(t *testing.T) {
	for _, tc := range []struct {
		kind byte
		bad  string
	}{
		{typedIP, "127.0.0.001"}, {typedIP, "127.0.0.1:1234"}, {typedIP, "::1"}, {typedIP, "::ffff:127.0.0.1"},
		{typedUint, "003"}, {typedUint, "-0"}, {typedUint, "18446744073709551616"}, {typedUint, "12ms"},
		{typedHex, "00000000abcdxdef"}, {typedHex, "00000000ABCDABCD"}, {typedHex, "0000abcd"},
		{typedUUID, "01234567.1111-2222-3333-444444444444"}, {typedUUID, strings.ToUpper(sparseUUID(19))},
	} {
		c := typedTestColumn(1024, tc.kind, false)
		c.add(1024, tc.bad)
		if c.typedValues(1030) != nil {
			t.Errorf("encoded %q", tc.bad)
		}
	}
}

func TestTypedProjectionAndFilters(t *testing.T) {
	const n = 3251
	rows := make([]logdata.Row, n)
	for i := range rows {
		r := testRow(tenantA, testTime.UnixNano()+int64(i), fmt.Sprintf("event %d", i))
		r.Fields["ip"] = fmt.Sprintf("10.%d.0.%d", i>>8, i&255)
		r.Fields["dense"] = sparseUUID(i)
		if i%3 != 1 {
			r.Fields["bytes"] = strconv.Itoa(i * 7)
			r.Fields["trace"] = strings.ToUpper(sparseUUID(i))
			r.Fields["span"] = fmt.Sprintf("%016x", uint64(i)*98123519)
		}
		rows[i] = r
	}
	dir := t.TempDir()
	opts := stagedOptions("sync")
	db := openTest(t, dir, opts)
	requireOK(t, db.Write(t.Context(), tenantA, rows))
	awaitStaging(t, db)
	for _, sealed := range []bool{false, true} {
		p := db.days["20261225"]
		var a *part
		if sealed {
			a = p.parts[0]
		} else {
			a = p.staged[0]
		}
		b := a.blocks[0]
		for _, k := range []string{"ip", "bytes", "trace", "span"} {
			c := indexColumn(t, b, k)
			if c.codec != indexTyped || c.Raw >= c.expanded {
				t.Fatalf("%s used codec %d", k, c.codec)
			}
		}
		for _, cols := range [][]string{nil, {"ip"}, {"bytes"}, {"trace", "span"}, {}} {
			got := readTest(t, db, tenantA, ScanOptions{Columns: cols})
			if len(got) != n {
				t.Fatal(len(got))
			}
			for i, r := range got {
				checkProjection(t, r, rows[i], cols)
			}
			requireOK(t, db.ScanBlocks(t.Context(), tenantA, ScanOptions{}, func(view *ColumnBlock) error {
				s, err := view.SelectTime(0, 0)
				if err != nil {
					return err
				}
				s = s.Filter(func(i int) bool { return i%41 == 0 })
				got, err := view.Rows(s, cols, false)
				if err != nil {
					return err
				}
				for j, r := range got {
					checkProjection(t, r, rows[s.At(j)], cols)
				}
				return nil
			}))
		}
		for _, k := range []string{"dense", "trace"} {
			v := rows[104].Fields[k]
			for j, term := range append([]string{v}, strings.Split(v, "-")...) {
				o := ScanOptions{Hints: []Hint{{Field: k, Value: term, Word: j != 0}}, Columns: []string{k}}
				if len(readTest(t, db, tenantA, o)) != n {
					t.Fatalf("skipped real match %q", term)
				}
			}
		}
		if !sealed {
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
		c := indexColumn(t, b, "trace")
		filter, err := c.readFilter(reader, nil)
		requireOK(t, err)
		if filter[0]>>4 != uuidFilterVersion {
			t.Fatal("wrong filter")
		}
		bad := slices.Clone(file)
		bad[c.Offset] ^= 1
		if _, err := VerifyPart(t.Context(), bytes.NewReader(bad), a.size, "20261225"); err == nil {
			t.Fatal("bad column accepted")
		}
		footer := file[len(file)-footerSize:]
		size := int(binary.LittleEndian.Uint32(footer))
		copy(footer[12:], "OVL5")
		packed := file[len(file)-footerSize-size : len(file)-footerSize]
		binary.LittleEndian.PutUint32(footer[8:], indexChecksum(packed, footer[:8], "OVL5"))
		if _, err := readPartIndex(reader, a.size, "old"); err == nil {
			t.Fatal("typed tag accepted in OVL5")
		}
	}
}

func TestUUIDFilter(t *testing.T) {
	for _, kind := range []byte{typedUUID, typedUUID | typedUpper} {
		c := typedTestColumn(4096, kind, false)
		filter := c.uuidFilter(64 << 10)
		if len(filter) == 0 || c.uuidFilter(len(filter)-1) != nil {
			t.Fatal("budget")
		}
		for data := c.data; len(data) > 0; {
			_, m := binary.Uvarint(data)
			v := string(data[m+1 : m+37])
			data = data[m+37:]
			if !mayHaveTokens(filter, Hint{Value: v}) {
				t.Fatal(v)
			}
			for _, w := range strings.Split(v, "-") {
				if !mayHaveTokens(filter, Hint{Value: w, Word: true}) {
					t.Fatal(w)
				}
			}
		}
		pruned := 0
		for i := 10000; i < 11000; i++ {
			if !mayHaveTokens(filter, Hint{Value: sparseUUID(i)}) {
				pruned++
			}
		}
		if pruned < 900 {
			t.Fatal("ineffective filter", pruned)
		}
	}
}

func FuzzTypedColumns(f *testing.F) {
	for _, kind := range []byte{typedUUID, typedHex | typedUpper, typedUint, typedIP} {
		c := typedTestColumn(65, kind, false)
		f.Add(c.typedValues(65), uint16(65), uint32(len(c.data)))
	}
	f.Add([]byte{}, uint16(65535), uint32(0))
	f.Fuzz(func(t *testing.T, raw []byte, n uint16, size uint32) {
		if len(raw) > 256<<10 {
			return
		}
		c := column{expanded: size}
		got, err := c.expandTyped(raw, int(n))
		if err != nil {
			return
		}
		if len(got) != int(size) {
			t.Fatal("expanded size")
		}
		if _, err = decodeValues(got, int(n)); err != nil {
			t.Fatal(err)
		}
	})
}
