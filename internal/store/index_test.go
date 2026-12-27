package store

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"maps"
	"math"
	"math/rand/v2"
	"os"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func indexedEvents(n int) []logdata.Row {
	rng := rand.New(rand.NewPCG(19, 73))
	rows := make([]logdata.Row, n)
	for i := range rows {
		r := testRow(tenantA, testTime.UnixNano()+int64(i), fmt.Sprintf("GET /cart/%09d response 200", i))
		r.Fields["request_id"] = fmt.Sprintf("%016x%016x", rng.Uint64(), 65500+i)
		r.Fields["session"] = fmt.Sprintf("%016X%016X", rng.Uint64(), rng.Uint64())
		r.Fields["level"] = []string{"warn", "error", "info"}[i%3]
		r.Fields["sequence"] = fmt.Sprint(i + 10)
		if i%29 == 1 {
			r.Fields["optional"] = fmt.Sprintf("item.%d", i)
		}
		rows[i] = r
	}
	return rows
}

func indexColumn(t *testing.T, b block, name string) column {
	t.Helper()
	for _, c := range b.Columns {
		if c.Name == name {
			return c
		}
	}
	t.Fatalf("missing %s", name)
	return column{}
}

func TestPartIndexRoundTrip(t *testing.T) {
	dir := t.TempDir()
	opts := testOptions()
	opts.CacheBytes, opts.CacheMisses = 8<<20, 1
	db := openTest(t, dir, opts)
	rows := indexedEvents(2 * maxBlockRows)
	requireOK(t, db.Write(t.Context(), tenantA, rows))
	requireOK(t, db.Flush())
	requireOK(t, db.Close())
	db = openTest(t, dir, opts)
	part := db.days["20261225"].parts[0]
	if !part.current || len(part.blocks) != 2 {
		t.Fatal("format or block count", len(part.blocks))
	}
	for _, b := range part.blocks {
		msg := indexColumn(t, b, "_msg")
		req := indexColumn(t, b, "request_id")
		session := indexColumn(t, b, "session")
		if msg.codec != indexTemplate || req.codec != indexHex || req.hex == nil || req.filterSize != 0 || session.codec != indexHex || session.filterSize == 0 || len(session.Filter) != 0 {
			t.Fatal("unexpected column codecs or filters", msg.codec, req.codec, req.hex, session.codec, session.filterSize)
		}
	}
	raw, err := os.ReadFile(part.path)
	requireOK(t, err)
	count, err := VerifyPart(t.Context(), bytes.NewReader(raw), int64(len(raw)), "20261225")
	requireOK(t, err)
	if count != int64(len(rows)) {
		t.Fatal(count)
	}
	got := readTest(t, db, tenantA, ScanOptions{})
	if len(got) != len(rows) {
		t.Fatal(len(got))
	}
	for i, r := range rows {
		if got[i].Time != r.Time || !maps.Equal(got[i].Fields, r.Fields) {
			t.Fatalf("row %d changed", i)
		}
	}
	for _, name := range []string{"request_id", "session", "_msg", "optional", "sequence", "level"} {
		var n int
		err := db.ScanBlocks(t.Context(), tenantA, ScanOptions{}, func(b *ColumnBlock) error {
			v, e := b.Column(name)
			if e != nil {
				return e
			}
			for i := range b.block.Rows {
				if v.At(i) != rows[n].Fields[name] {
					t.Fatalf("field %s row %d mismatch", name, n)
				}
				n++
			}
			return nil
		})
		requireOK(t, err)
		if n != len(rows) {
			t.Fatal(n)
		}
	}
	for _, name := range []string{"request_id", "session"} {
		for _, word := range []bool{false, true} {
			for _, i := range []int{0, 35, 36, 4095, 4096, 8191} {
				val := rows[i].Fields[name]
				opts := ScanOptions{Hints: []Hint{{Field: name, Value: val, Word: word}}, Stats: &ScanStats{}}
				found := false
				err := db.ScanBlocks(t.Context(), tenantA, opts, func(b *ColumnBlock) error {
					v, e := b.Column(name)
					if e != nil {
						return e
					}
					for k := range b.block.Rows {
						if v.At(k) == val {
							found = true
						}
					}
					return nil
				})
				requireOK(t, err)
				if !found {
					t.Fatalf("missed %s on row %d, word=%t", name, i, word)
				}
				if name == "request_id" && opts.Stats.BlocksRead != 1 {
					t.Fatal("range did not prune", opts.Stats)
				}
			}
		}
	}
}

func TestPartFilterDamageIsNeverPruningEvidence(t *testing.T) {
	db := openTest(t, t.TempDir(), testOptions())
	rows := indexedEvents(maxBlockRows)
	requireOK(t, db.Write(t.Context(), tenantA, rows))
	requireOK(t, db.Flush())
	p := db.days["20261225"]
	part := p.parts[0]
	c := indexColumn(t, part.blocks[0], "session")
	if c.filterSize == 0 {
		t.Fatal("missing text filter")
	}
	raw, err := os.ReadFile(part.path)
	requireOK(t, err)
	raw[c.filterAt+1] ^= 0xff
	requireOK(t, os.WriteFile(part.path, raw, 0600))
	check := func(e error) {
		t.Helper()
		if e == nil || !strings.Contains(e.Error(), "filter checksum") {
			t.Fatalf("wanted filter error, got %v", e)
		}
	}
	// A metadata-only scan must not need the broken filter.
	err = db.ScanBlocks(t.Context(), tenantA, ScanOptions{}, func(*ColumnBlock) error { return nil })
	requireOK(t, err)
	o := ScanOptions{Hints: []Hint{{Field: "session", Value: rows[0].Fields["session"]}}}
	check(db.ScanBlocks(t.Context(), tenantA, o, func(*ColumnBlock) error { return nil }))
	check(db.Scan(t.Context(), tenantA, o, func([]logdata.Row) error { return nil }))
	_, err = VerifyPart(t.Context(), bytes.NewReader(raw), part.size, "20261225")
	check(err)
	_, err = db.rewrite(t.Context(), p, p.parts, nil, nil, true)
	check(err)
	if len(p.parts) != 1 || p.parts[0] != part {
		t.Fatal("corrupt part replaced")
	}
}

func TestOpenLegacyIndexVersions(t *testing.T) {
	// A hand-built canonical time column and two constants, with the
	// original JSON footer layout. This test needs no previous executable.
	ts := testTime.UnixNano()
	for _, version := range []string{"OVL1", "OVL2"} {
		b := block{Tenant: tenantB, Rows: 1, First: ts, Last: ts, Columns: []column{
			{Name: "_msg", Const: "legacy"}, {Name: "_stream", Const: "{}"},
			{Name: "_time", Packed: 1, Raw: 1, CRC: crc32.Checksum([]byte{0}, crcTable)},
		}}
		raw, err := json.Marshal([]block{b})
		requireOK(t, err)
		packed := compressor.EncodeAll(raw, nil)
		data := append([]byte{0}, packed...)
		data = binary.LittleEndian.AppendUint32(data, uint32(len(packed)))
		data = binary.LittleEndian.AppendUint32(data, uint32(len(raw)))
		data = binary.LittleEndian.AppendUint32(data, crc32.Checksum(packed, crcTable))
		data = append(data, version...)
		p, err := readPartIndex(bytes.NewReader(data), int64(len(data)), version)
		requireOK(t, err)
		if p.current {
			t.Fatal("legacy copy-through allowed")
		}
		n, err := VerifyPart(t.Context(), bytes.NewReader(data), int64(len(data)), "20261225")
		requireOK(t, err)
		if n != 1 {
			t.Fatal(n)
		}
	}
}

func TestPartIndexBounds(t *testing.T) {
	w, err := createPart(t.TempDir())
	requireOK(t, err)
	defer w.abort()
	maxTenant := logdata.Tenant{Account: math.MaxUint32, Project: math.MaxUint32}
	requireOK(t, w.append(maxTenant, []logdata.Row{testRow(maxTenant, math.MinInt64, "left"), testRow(maxTenant, math.MaxInt64, "right")}))
	raw, err := w.encodeIndex()
	requireOK(t, err)
	blocks, err := decodeIndex(raw, w.pos)
	requireOK(t, err)
	b := blocks[0]
	if b.First != math.MinInt64 || b.Last != math.MaxInt64 || b.Tenant != maxTenant {
		t.Fatal(b)
	}
	for i := range raw {
		if _, err := decodeIndex(raw[:i], w.pos); err == nil {
			t.Fatalf("truncation %d", i)
		}
	}
	if _, err := decodeIndex(append(raw, 0), w.pos); err == nil {
		t.Fatal("trailing byte")
	}
	if _, err := decodeIndex(raw, w.pos+1); err == nil {
		t.Fatal("unowned bytes")
	}
	if _, err := decodeIndex([]byte{0, 255, 255, 255, 255, 255, 255, 255, 255, 255, 1}, 1); err == nil {
		t.Fatal("huge block count")
	}
}

func TestRejectEmptyPartData(t *testing.T) {
	// A pair of inline constants has enough bytes to look like a
	// complete index, but cannot contain a timestamp column.
	data := []byte{0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 2}
	for _, key := range []string{"a", "b"} {
		data = appendIndexString(append(data, 0), key)
		data = appendIndexString(append(data, indexConstant), "v")
	}
	if _, err := decodeIndex(data, 0); err == nil {
		t.Fatal("accepted index with no column data")
	}
}

func FuzzPartIndex(f *testing.F) {
	f.Add([]byte{0, 1}, int64(5))
	f.Add([]byte{1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 2, 0, 7, '_', 's', 't', 'r', 'e', 'a', 'm', 1, 2, '{', '}', 0, 5, '_', 't', 'i', 'm', 'e', 0, 0, 1, 0, 0, 0, 0, 0}, int64(1))
	f.Fuzz(func(t *testing.T, data []byte, end int64) {
		if len(data) > 1<<16 {
			return
		}
		blocks, err := decodeIndex(data, end)
		if err != nil {
			return
		}
		if len(blocks) == 0 || end < 1 {
			t.Fatal("empty data range accepted")
		}
		for _, b := range blocks {
			if b.Rows < 1 || b.Rows > maxBlockRows || b.First > b.Last {
				t.Fatal("unchecked row count or time")
			}
		}
	})
}
