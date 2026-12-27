package store

import (
	"fmt"
	"math/rand/v2"
	"os"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func TestDictionaryRoundTrip(t *testing.T) {
	for _, n := range []int{1, 2, 3, 4, 7, 8, 15, 16, 31, 32, 63, 64, 127, 128, 254, 255} {
		rng := rand.New(rand.NewPCG(789, uint64(n)))
		const rows = 4093
		c := colBuilder{}
		want := make([]string, rows)
		for i := range want {
			if i > n && rng.IntN(7) == 0 {
				continue
			}
			v := rng.IntN(n)
			if i < n {
				v = i
			}
			s := fmt.Sprintf("applè, service %d", v)
			c.add(i, s)
			want[i] = s
		}
		data, filter, k, m := c.dictionary(rows)
		if int(k) != n || m == 0 || len(filter) == 0 {
			t.Fatalf("%d: %d items, %d bytes", n, k, m)
		}
		d, err := decodeDictionary(data, column{DictBytes: m, DictItems: k}, rows)
		requireOK(t, err)
		for i, x := range want {
			if d.values.At(i) != x {
				t.Fatalf("%d index %d: got %q, want %q", n, i, d.values.At(i), x)
			}
			if x != "" && !bloomCheck(filter, bloomHash(x, false), false) {
				t.Fatalf("filter rejects %q", x)
			}
		}
		if !bloomCheck(filter, bloomHash("applè", true), false) {
			t.Fatal("filter rejects word")
		}
	}
}

func TestDictionaryReopenProjectionAndCorruption(t *testing.T) {
	root := t.TempDir()
	db := openTest(t, root, testOptions())
	rows := make([]logdata.Row, 4096)
	for i := range rows {
		rows[i] = testRow(tenantA, testTime.UnixNano()+int64(i), "received event")
		if i%3 == 0 {
			rows[i].Fields["state"] = "alive"
		} else if i%3 == 1 {
			rows[i].Fields["state"] = "en attente"
		}
	}
	requireOK(t, db.Write(t.Context(), tenantA, rows))
	requireOK(t, db.Close())
	db = openTest(t, root, testOptions())
	stats := ScanStats{}
	all := readTest(t, db, tenantA, ScanOptions{Details: true, Stats: &stats, Hints: []Hint{{Field: "state", Value: "attente", Word: true}}})
	if len(all) != len(rows) {
		t.Fatal(len(all))
	}
	var col ColumnStats
	for _, s := range stats.Columns {
		if s.Name == "state" {
			col = s
		}
	}
	if col.DictItems != 2 || col.DictBytes != 17 || col.Kind != "dict" || col.Bytes > 250 {
		t.Fatalf("%+v", col)
	}
	for i, r := range rows {
		if all[i].Fields["state"] != r.Fields["state"] {
			t.Fatalf("state %d", i)
		}
	}
	requireOK(t, db.ScanBlocks(t.Context(), tenantA, ScanOptions{}, func(b *ColumnBlock) error {
		v, err := b.Column("state")
		if err != nil {
			return err
		}
		if len(v.Dictionary()) != 3 {
			t.Fatal("missing dictionary")
		}
		for i, r := range rows {
			if v.At(i) != r.Fields["state"] {
				t.Fatal("selection", i)
			}
		}
		return nil
	}))
	p := db.days["20261225"].parts[0]
	f, err := os.Open(p.path)
	requireOK(t, err)
	defer f.Close()
	count, err := VerifyPart(t.Context(), f, p.size, "20261225")
	requireOK(t, err)
	if count != int64(len(rows)) {
		t.Fatal(count)
	}
	for _, v := range [][]byte{{1, 'a'}, {1, 'a', 2}, {0, 'a', 0}, {5, 'a', 1}, {1, 'a', 254}} {
		if _, err := decodeDictionary(v, column{DictItems: 1, DictBytes: 2}, 1); err == nil {
			t.Fatal("accepted", v)
		}
	}
	invalid := column{DictItems: 2, DictBytes: 4}
	if _, err := decodeDictionary([]byte{1, 'a', 1, 'b', 3}, invalid, 1); err == nil {
		t.Fatal("accepted out of bounds code")
	}
}

func TestDictionaryAdmission(t *testing.T) {
	for _, makeValue := range []func(int) string{
		func(i int) string { return fmt.Sprint(i) }, func(i int) string { return strings.Repeat("x", maxDictionaryBytes+1) },
	} {
		var c colBuilder
		for i := range 100 {
			c.add(i, makeValue(i))
		}
		if data, _, _, _ := c.dictionary(100); data != nil {
			t.Fatal("admitted large dictionary")
		}
	}
}

func FuzzReadDictionary(f *testing.F) {
	f.Add([]byte{1, 'a', 1, 'b', 9}, uint8(2), uint16(4), uint16(2))
	f.Fuzz(func(t *testing.T, data []byte, items uint8, size, rows uint16) {
		if rows < 1 || rows > maxBlockRows {
			return
		}
		d, err := decodeDictionary(data, column{DictItems: items, DictBytes: uint32(size)}, int(rows))
		if err == nil {
			for i := range int(rows) {
				_ = d.values.At(i)
			}
		}
	})
}
