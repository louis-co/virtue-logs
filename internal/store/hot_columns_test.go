package store

import (
	"fmt"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func TestPendingVectorLayout(t *testing.T) {
	rows := indexedEvents(1024)
	for i, r := range rows {
		if i%3 != 1 {
			r.Fields["optional middle"] = "sparse"
		}
		if i == 7 {
			r.Fields["payload"] = strings.Repeat("a", 30000)
		}
		if i%7 == 2 {
			r.Fields["first"] = fmt.Sprint(i)
		}
	}
	p := packTestRows(rows)
	for i, name := range p.Names {
		column := unpackField(p, uint32(i))
		var seen int
		for j, r := range rows {
			expected := r.Fields[name]
			seen += len(expected)
			if got := column.values.At(j); got != expected {
				t.Fatalf("field %q row %d got %q, expected %q", name, j, got, expected)
			}
		}
		if uint32(seen) != column.valueBytes {
			t.Fatal("byte accounting", name, column.valueBytes, seen)
		}
		v := column.values
		switch name {
		case "app":
			if _, constValue := v.Constant(); !constValue {
				t.Fatal("not constant")
			}
		case "level", "optional middle":
			if len(v.dict) == 0 {
				t.Fatal("expected a small dictionary", name)
			}
		case "_msg", "request_id", "payload":
			if v.text == nil {
				t.Fatal("lost text vector", name)
			}
		}
	}
}

func TestPendingCacheDoesNotAliasAnotherBatchOrPart(t *testing.T) {
	o := testOptions()
	o.CacheBytes = 1 << 20
	o.CacheMisses = 1
	db := openTest(t, t.TempDir(), o)
	for round := range 2 {
		for n, tenant := range []logdata.Tenant{tenantA, tenantB} {
			rows := make([]logdata.Row, 128)
			for i := range rows {
				rows[i] = testRow(tenant, testTime.UnixNano()+int64(128*round+i), fmt.Sprintf("request %d tenant %d pass %d", i, n, round))
			}
			requireOK(t, db.WritePacked(t.Context(), tenant, packTestRows(rows)))
		}
		for n, tenant := range []logdata.Tenant{tenantA, tenantB} {
			for range 3 {
				var seen int
				requireOK(t, db.ScanBlocks(t.Context(), tenant, ScanOptions{}, func(b *ColumnBlock) error {
					v, e := b.Column("_msg")
					if e != nil {
						return e
					}
					times, e := b.Times()
					if e != nil {
						return e
					}
					for i, ts := range times {
						index := ts - testTime.UnixNano()
						want := fmt.Sprintf("request %d tenant %d pass %d", index%128, n, index/128)
						if v.At(i) != want {
							t.Fatalf("reused stale vector %q vs %q", v.At(i), want)
						}
						seen++
					}
					return nil
				}))
				if seen != 128*(round+1) {
					t.Fatal(seen)
				}
			}
		}
		st := db.CacheStats()
		if st.Hits < 4 || st.Bytes <= 0 || st.Bytes > st.Capacity {
			t.Fatal(st)
		}
		requireOK(t, db.Flush())
	}
}
