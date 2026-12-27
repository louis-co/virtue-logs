package store

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"slices"
	"strconv"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func mappedEvents(n int) []logdata.Row {
	rows := make([]logdata.Row, n)
	for i := range rows {
		a, h := i%23, i%47
		account, zone := fmt.Sprintf("account-%03d", a%8), fmt.Sprintf("cell-λ%02d", h%9)
		r := testRow(tenantA, testTime.UnixNano()+int64(i), fmt.Sprintf("received account=%s sequence=%d", account, 12000+i))
		f := r.Fields
		f["host"], f["app"] = fmt.Sprintf("api-%02d", h), fmt.Sprintf("svc-%02d", a)
		f["_stream"] = fmt.Sprintf("{app=%q,host=%q}", f["app"], f["host"])
		f["_stream_id"] = logdata.StreamID(tenantA, f["_stream"])
		f["account"], f["zone"] = account, zone
		f["seq"] = strconv.Itoa(12000 + i)
		if a%3 != 0 {
			f["optional"] = fmt.Sprintf("cluster\n%03d", a%4)
		}
		f["drift"] = zone
		if i == n-1 {
			f["drift"] = "exception"
		}
		f["independent"] = strconv.Itoa(i % 11)
		rows[i] = r
	}
	return rows
}

func TestMappedDictionaryReads(t *testing.T) {
	dir := t.TempDir()
	opts := stagedOptions("sync")
	rows := mappedEvents(3001)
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
		if len(b.labels) != 2 {
			t.Fatal(b.labels)
		}
		for k, label := range map[string]string{"account": "app", "optional": "app", "zone": "host"} {
			c := indexColumn(t, b, k)
			if c.codec != indexMapped || c.Packed >= 150 || c.DictItems == 0 {
				t.Fatalf("mapping expected for %s: %+v", k, c)
			}
			src, err := b.dictionarySource(c)
			requireOK(t, err)
			if src.Name != label || src.codec != indexPlain {
				t.Fatal(k, src.Name)
			}
		}
		for _, k := range []string{"app", "host", "drift", "independent", "seq"} {
			if indexColumn(t, b, k).codec == indexMapped {
				t.Fatal("invalid mapping", k)
			}
		}
		if indexColumn(t, b, "_msg").codec != indexMessage {
			t.Fatal("expected structured message over mapped field")
		}
		for _, cols := range [][]string{nil, {"account"}, {"zone", "optional"}, {"_msg"}, {"_stream"}, {"_stream_id", "optional"}, {"account", "app", "zone", "host"}, {"_msg", "zone", "_stream"}, {}} {
			got := readTest(t, db, tenantA, ScanOptions{Columns: cols})
			if len(got) != len(rows) {
				t.Fatal(len(got))
			}
			for i, r := range got {
				checkProjection(t, r, rows[i], cols)
			}
			requireOK(t, db.ScanBlocks(t.Context(), tenantA, ScanOptions{}, func(view *ColumnBlock) error {
				all, e := view.SelectTime(0, 0)
				if e != nil {
					return e
				}
				s := all.Filter(func(i int) bool { return i%107 == 0 })
				got, e := view.Rows(s, cols, true)
				if e != nil {
					return e
				}
				if len(got) != s.Len() {
					t.Fatal(len(got), s.Len())
				}
				for i, r := range got {
					checkProjection(t, r, rows[s.At(s.Len()-i-1)], cols)
				}
				return nil
			}))
		}
		requireOK(t, db.ScanBlocks(t.Context(), tenantA, ScanOptions{}, func(view *ColumnBlock) error {
			s, err := view.SelectTime(0, 0)
			if err != nil {
				return err
			}
			test := []ColumnTest{{Field: "optional", Accept: func(v string) bool { return v == "" }}, {Field: "zone", Accept: func(v string) bool { return v == "cell-λ05" }}}
			got, err := view.Match(s, test)
			if err != nil {
				return err
			}
			hits := 0
			for i, r := range rows {
				if test[0].Accept(r.Fields["optional"]) && test[1].Accept(r.Fields["zone"]) {
					if hits >= got.Len() || got.At(hits) != i {
						t.Fatal(i, hits)
					}
					hits++
				}
			}
			if hits == 0 || hits != got.Len() {
				t.Fatal(hits, got.Len())
			}
			return nil
		}))
		if !sealed {
			requireOK(t, db.Close())
			db = openTest(t, dir, opts)
			continue
		}
		raw, err := os.ReadFile(a.path)
		requireOK(t, err)
		count, err := VerifyPart(t.Context(), bytes.NewReader(raw), a.size, "20261225")
		requireOK(t, err)
		if count != int64(len(rows)) {
			t.Fatal(count)
		}
		// Recompute the legacy index checksum as well as changing
		// the footer, to exercise format gating independent of the CRC.
		for _, format := range []string{"OVL3", "OVL4"} {
			file := slices.Clone(raw)
			f := file[len(file)-footerSize:]
			copy(f[12:], format)
			size := int(binary.LittleEndian.Uint32(f))
			packed := file[len(file)-footerSize-size : len(file)-footerSize]
			binary.LittleEndian.PutUint32(f[8:], crc32.Checksum(packed, crcTable))
			if _, err := readPartIndex(bytes.NewReader(file), int64(len(file)), format); err == nil {
				t.Fatal("new dictionary passed old format", format)
			}
		}
	}
}

func TestMappedDictionaryValidation(t *testing.T) {
	w, err := createPart(t.TempDir())
	requireOK(t, err)
	defer w.abort()
	requireOK(t, w.append(tenantA, mappedEvents(2003)))
	a, err := w.finish()
	requireOK(t, err)
	b := a.blocks[0]
	raw, err := os.ReadFile(a.path)
	requireOK(t, err)
	c := indexColumn(t, b, "zone")
	src, err := b.dictionarySource(c)
	requireOK(t, err)
	parent, err := readDictionary(bytes.NewReader(raw), src, b.Rows, nil)
	requireOK(t, err)
	data, err := readColumn(bytes.NewReader(raw), c, nil)
	requireOK(t, err)
	_, err = decodeMappedDictionary(data, c, b.Rows, parent.values)
	requireOK(t, err)
	for _, pos := range []int{0, int(c.DictBytes), len(data) - 1} {
		bad := slices.Clone(data)
		bad[pos] ^= 1
		if _, err := decodeMappedDictionary(bad, c, b.Rows, parent.values); err == nil {
			t.Fatal("accepted corrupt dictionary", pos)
		}
	}
	for _, badCode := range []byte{0, 255, parent.values.codes[1]} {
		v := parent.values
		v.codes = slices.Clone(v.codes)
		v.codes[0] = badCode
		if _, err := decodeMappedDictionary(data, c, b.Rows, v); err == nil {
			t.Fatal("accepted wrong source", badCode)
		}
	}
	for _, k := range []string{"zone", "host"} {
		file := slices.Clone(raw)
		file[indexColumn(t, b, k).Offset] ^= 1
		if _, err := decodeBlock(t.Context(), bytes.NewReader(file), b, ScanOptions{Columns: []string{"zone"}}); err == nil {
			t.Errorf("ignored corrupt %s", k)
		}
	}
	for _, edit := range []func(*column){
		func(x *column) { x.sourceLabel = 255 }, func(x *column) { x.Raw++ }, func(x *column) { x.Name = "app" }, func(x *column) { x.DictItems = 0 },
	} {
		bad := c
		edit(&bad)
		if _, err := b.dictionarySource(bad); err == nil {
			t.Fatal("bad mapping accepted", bad)
		}
	}
	b.Columns = slices.Clone(b.Columns)
	for i := range b.Columns {
		if b.Columns[i].Name == src.Name {
			b.Columns[i].codec = indexMapped
		}
	}
	if _, err := b.dictionarySource(c); err == nil {
		t.Fatal("accepted dependency chain")
	}
}

func FuzzMappedDictionary(f *testing.F) {
	parent := []byte{1, 2, 1, 1, 2}
	raw := binary.LittleEndian.AppendUint32([]byte{1, 'x', 1, 'y', 9}, crc32.Checksum(parent, crcTable))
	f.Add(raw, parent, uint8(2), uint16(4), uint8(2))
	f.Add([]byte{}, []byte{}, uint8(255), uint16(0), uint8(0))
	f.Fuzz(func(t *testing.T, raw, parent []byte, items uint8, table uint16, size uint8) {
		if len(raw) > 32<<10 || len(parent) > maxBlockRows+1 {
			return
		}
		src := Vector{dict: make([]string, int(size)+1), codes: parent}
		c := column{DictItems: items, DictBytes: uint32(table)}
		d, err := decodeMappedDictionary(raw, c, len(parent), src)
		if err != nil {
			return
		}
		if len(d.values.codes) != len(parent) || len(d.values.dict) != int(items)+1 {
			t.Fatal("dimensions")
		}
		for i := range parent {
			_ = d.values.At(i)
		}
		if crc32.Checksum(d.values.codes, crcTable) != binary.LittleEndian.Uint32(raw[len(raw)-4:]) {
			t.Fatal("bad row checksum accepted")
		}
	})
}
