package store

import (
	"context"
	"encoding/binary"
	"fmt"
	"maps"
	"strconv"
	"sync"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func TestColumnViewRoundTrip(t *testing.T) {
	db := openTest(t, t.TempDir(), testOptions())
	base := testTime.UnixNano()
	write := func(tenant logdata.Tenant, start, n int) {
		rows := make([]logdata.Row, n)
		for i := range n {
			j := start + n - i
			ts := base + int64(j)
			r := testRow(tenant, ts, fmt.Sprintf("msg=%d", j))
			if j%9 == 0 {
				r.Fields["rare"] = "occasionally"
			}
			r.Fields["level"] = []string{"error", "warn", "info"}[j%3]
			r.Fields["number"] = strconv.Itoa(j)
			rows[i] = r
		}
		requireOK(t, db.Write(t.Context(), tenant, rows))
	}
	write(tenantA, 0, 8500)
	write(tenantB, 0, 1024)
	requireOK(t, db.Flush())
	write(tenantA, 8500, 200)
	write(tenantB, 8500, 150)
	for _, o := range []ScanOptions{
		{}, {Reverse: true}, {Columns: []string{}}, {Columns: []string{"_time", "number", "rare", "_stream_id", "notHere"}},
		{Start: base + 167, End: base + 8554, Reverse: true}, {Start: base + 8688, Columns: []string{"_msg", "level"}},
		{Start: base + 4301, End: base + 4312, Columns: []string{"app", "_stream_id"}},
	} {
		want := readTest(t, db, tenantA, o)
		var got []logdata.Row
		requireOK(t, db.ScanBlocks(t.Context(), tenantA, o, func(b *ColumnBlock) error {
			s, err := b.SelectTime(o.Start, o.End)
			if err != nil {
				return err
			}
			actual, err := b.Rows(s, o.Columns, o.Reverse)
			got = append(got, actual...)
			return err
		}))
		if len(got) != len(want) {
			t.Fatalf("%+v: got %d, want %d", o, len(got), len(want))
		}
		for i, r := range got {
			if r.Time != want[i].Time || !maps.Equal(r.Fields, want[i].Fields) {
				t.Fatalf("%+v at %d got %v, want %v", o, i, r, want[i])
			}
			r.Fields["app"] = "mutated"
		}
	}
	if st := db.CacheStats(); st.Bytes == 0 || st.Misses == 0 || st.Hits == 0 || st.Bytes > st.Capacity {
		t.Fatal(st)
	}
	n := 0
	requireOK(t, db.ScanBlocks(t.Context(), tenantA, ScanOptions{}, func(b *ColumnBlock) error {
		s, err := b.SelectTime(base+1, base+8651)
		if err != nil {
			return err
		}
		for _, pair := range [][2]string{{"app", "cart"}, {"level", "error"}, {"notHere", ""}, {"rare", "occasionally"}} {
			v, err := b.Column(pair[0])
			if err != nil {
				return err
			}
			s, err = v.Match(t.Context(), s, func(x string) bool { return x == pair[1] })
			if err != nil {
				return err
			}
		}
		n += s.Len()
		rows, err := b.Rows(s, []string{"number"}, false)
		for _, r := range rows {
			x, e := strconv.Atoi(r.Fields["number"])
			if e != nil || x%9 != 0 || x >= 8651 || x < 1 {
				t.Fatal(r)
			}
		}
		return err
	}))
	if n != 8650/9 {
		t.Fatal(n)
	}
}

func TestColumnCacheBoundedAndReplaced(t *testing.T) {
	o := testOptions()
	o.CacheBytes = 8192
	o.CacheMisses = 1
	db := openTest(t, t.TempDir(), o)
	for i := range 12 {
		var rows []logdata.Row
		for n := range 80 {
			rows = append(rows, testRow(tenantA, testTime.UnixNano()+int64(n), fmt.Sprintf("call-%d-%d", i, n)))
		}
		requireOK(t, db.Write(t.Context(), tenantA, rows))
		requireOK(t, db.Flush())
	}
	scan := func() error {
		return db.ScanBlocks(t.Context(), tenantA, ScanOptions{}, func(b *ColumnBlock) error {
			if _, err := b.Times(); err != nil {
				return err
			}
			_, err := b.Column("_msg")
			return err
		})
	}
	var wg sync.WaitGroup
	for range 6 {
		wg.Go(func() {
			if err := scan(); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if st := db.CacheStats(); st.Evictions == 0 || st.Entries == 0 || st.Bytes > st.Capacity {
		t.Fatal(st)
	}
	p1, p2 := &part{path: "p"}, &part{path: "p"}
	if p1.generation() == p2.generation() {
		t.Fatal("replacing file reused a cache generation")
	}
	c, cancel := context.WithCancel(t.Context())
	cancel()
	if err := db.ScanBlocks(c, tenantA, ScanOptions{}, nil); err != context.Canceled {
		t.Fatal(err)
	}
}

func TestVectorCorruption(t *testing.T) {
	for _, b := range [][]byte{{10, 1, 97}, {1, 255}, {0, 8, 65}, {0, 1, 65, 10, 1, 66}} {
		if _, err := decodeValues(b, 2); err == nil {
			t.Fatalf("malformed data %v accepted", b)
		}
	}
	block := block{Rows: 2, First: 1, Last: 3}
	for _, b := range [][]byte{{1, 1}, {0, 3}, {0, 2, 0}, {0}, {0, 255}} {
		if _, err := decodeTimes(b, &block); err == nil {
			t.Fatalf("malformed times %v accepted", b)
		}
	}
	if _, err := decodeTimes(binary.AppendUvarint([]byte{0}, 2), &block); err != nil {
		t.Fatal(err)
	}
}
