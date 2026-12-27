package store

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func packTestRows(rows []logdata.Row) *logdata.PackedRows {
	p := new(logdata.PackedRows)
	names := map[string]uint32{}
	for _, r := range rows {
		for _, k := range slices.Sorted(maps.Keys(r.Fields)) {
			v := r.Fields[k]
			if k == "_stream_id" || k == "_time" || v == "" {
				continue
			}
			id, ok := names[k]
			if !ok {
				id = uint32(len(names))
				names[k] = id
				p.Names = append(p.Names, k)
			}
			p.Data = append(p.Data, v...)
			p.Fields = append(p.Fields, logdata.PackedField{Name: id, End: uint32(len(p.Data))})
		}
		p.Rows = append(p.Rows, logdata.PackedRow{Time: r.Time, End: uint32(len(p.Fields)), Size: uint32(r.Size())})
	}
	return p
}

func TestOrderRowsStable(t *testing.T) {
	rng := rand.New(rand.NewPCG(24, 31))
	for _, n := range []int{0, 1, 9, 256, 1024, 20003} {
		for _, mode := range []int{0, 1, 2, 3} {
			rows := make([]rowOrder, n)
			for i := range rows {
				var ts int64
				switch mode {
				case 0:
					ts = int64(rng.Uint64())
				case 1:
					ts = (rng.Int64N(10) - 5) * 1_000_000
				case 2:
					ts = []int64{math.MaxInt64, math.MinInt64, 0, -1}[i%4]
				case 3:
					ts = int64(i) / 1000
				}
				rows[i] = rowOrder{ts, 0, uint32(i)}
			}
			want := slices.Clone(rows)
			slices.SortStableFunc(want, func(a, b rowOrder) int { return cmp.Compare(a.Time, b.Time) })
			if !slices.Equal(orderByTime(rows), want) {
				t.Fatalf("%d rows, mode %d", n, mode)
			}
		}
	}
}

func TestPackedAndConventionalMixed(t *testing.T) {
	for _, mode := range []string{"sync", "buffered"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			o := testOptions()
			o.Durability = mode
			db := openTest(t, dir, o)
			expected := make([]logdata.Row, 0, 6400)
			var bytes int64
			for g := range 8 {
				batch := make([]logdata.Row, 800)
				for i := range batch {
					r := testRow(tenantA, testTime.UnixNano()+int64(801-((i*433)%801))*1000, fmt.Sprintf("event %d-%d", g, i))
					r.Fields["code"] = fmt.Sprint(i % 7)
					if i%5 == 0 {
						r.Fields[fmt.Sprintf("attribute.%d", g)] = strings.Repeat("非", 51)
					}
					if i == 0 {
						r.Fields[strings.Repeat("k", 128)] = "max key length"
					}
					batch[i] = r
					bytes += int64(r.Size())
				}
				expected = append(expected, batch...)
				if g%3 != 1 {
					requireOK(t, db.WritePacked(t.Context(), tenantA, packTestRows(batch)))
				} else {
					requireOK(t, db.Write(t.Context(), tenantA, batch))
				}
			}
			if s := db.Status(); s.PendingBytes != bytes || s.Pending != len(expected) || s.Rows != int64(len(expected)) {
				t.Fatal(s)
			}
			check := func(db *DB, hot bool) {
				t.Helper()
				got := readTest(t, db, tenantA, ScanOptions{})
				same := func(a, b logdata.Row) bool { return a.Time == b.Time && maps.Equal(a.Fields, b.Fields) }
				if !slices.EqualFunc(got, expected, same) {
					t.Fatal("scan mismatch", len(got), hot)
				}
				seen := 0
				requireOK(t, db.ScanBlocks(t.Context(), tenantA, ScanOptions{}, func(b *ColumnBlock) error {
					if b.Ordered() == hot {
						t.Fatal("incorrect ordering guarantee")
					}
					sel, err := b.SelectTime(0, 0)
					requireOK(t, err)
					ts, err := b.Times()
					requireOK(t, err)
					for _, field := range []string{"app", "code", "_time", "_stream_id", "_msg", "attribute.0", "not-a-field"} {
						col, err := b.Column(field)
						requireOK(t, err)
						for i := range sel.Len() {
							if ts[i] != expected[seen+i].Time || col.At(i) != expected[seen+i].Fields[field] {
								t.Fatalf("wrong column %s at %d", field, i)
							}
						}
					}
					rows, err := b.Rows(sel, nil, false)
					requireOK(t, err)
					if !slices.EqualFunc(rows, expected[seen:seen+len(rows)], same) {
						t.Fatal("materialization mismatch")
					}
					projected, err := b.Rows(sel.Slice(0, 2), []string{"_stream_id"}, true)
					requireOK(t, err)
					if !maps.Equal(projected[0].Fields, map[string]string{"_stream_id": expected[seen+1].Fields["_stream_id"]}) {
						t.Fatal(projected)
					}
					seen += sel.Len()
					return nil
				}))
				if seen != len(expected) {
					t.Fatal(seen)
				}
			}
			check(db, true)
			requireOK(t, db.Flush())
			slices.SortStableFunc(expected, func(a, b logdata.Row) int { return cmp.Compare(a.Time, b.Time) })
			check(db, false)
			if st := db.Status(); st.RawBytes != bytes || st.PendingBytes != 0 {
				t.Fatal(st.RawBytes, st.PendingBytes)
			}
			requireOK(t, db.Close())
			check(openTest(t, dir, testOptions()), false)
		})
	}
}

func TestPackedValidation(t *testing.T) {
	db := openTest(t, t.TempDir(), testOptions())
	rows := []logdata.Row{testRow(tenantA, testTime.UnixNano(), "one")}
	for i, breakIt := range []func(p *logdata.PackedRows){
		func(p *logdata.PackedRows) { p.Names[0] = "_time" },
		func(p *logdata.PackedRows) { p.Names[0] = p.Names[1] },
		func(p *logdata.PackedRows) { p.Fields[1].Name = p.Fields[0].Name },
		func(p *logdata.PackedRows) { p.Fields[0].Name = math.MaxUint32 },
		func(p *logdata.PackedRows) { p.Rows[0].End = math.MaxUint32 },
		func(p *logdata.PackedRows) { p.Rows[0].Size-- },
		func(p *logdata.PackedRows) { p.Data = append(p.Data, 'x') },
		func(p *logdata.PackedRows) { p.Fields[0].End = 0 },
		func(p *logdata.PackedRows) { p.Fields[0].End = math.MaxUint32 },
	} {
		p := packTestRows(rows)
		breakIt(p)
		if !errors.Is(db.WritePacked(t.Context(), tenantA, p), errInvalidPacked) {
			t.Errorf("accepted case %d", i)
		}
	}
	if db.Status().Rows != 0 {
		t.Fatal("failed preflight persisted rows")
	}
}

func TestPackedTailAndRetention(t *testing.T) {
	db := openTest(t, t.TempDir(), testOptions())
	tail, err := db.OpenTail(tenantA)
	requireOK(t, err)
	defer tail.Close()
	at := testTime.UnixNano()
	requireOK(t, db.WritePacked(t.Context(), tenantA, packTestRows([]logdata.Row{testRow(tenantA, at, "first")})))
	select {
	case rows := <-tail.Updates():
		if len(rows) != 1 || rows[0].Fields["_msg"] != "first" {
			t.Fatal(rows)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("tail lost packed event")
	}
	requireOK(t, db.WritePacked(t.Context(), tenantB, packTestRows([]logdata.Row{testRow(tenantB, at, "today"), testRow(tenantB, at-int64(dayLength), "yesterday"), testRow(tenantB, at-30*int64(dayLength), "expired")})))
	if s := db.Status(); s.Expired != 1 || s.Rows != 3 || len(s.Partitions) != 2 {
		t.Fatal(s)
	}
	tenants, err := db.Tenants(t.Context(), at, at+1)
	requireOK(t, err)
	if !slices.Equal(tenants, []logdata.Tenant{tenantA, tenantB}) {
		t.Fatal(tenants)
	}
}

func TestPackedWALCrash(t *testing.T) {
	if dir := os.Getenv("OV_PACKED_CRASH_TEST"); dir != "" {
		db, err := Open(dir, testOptions())
		requireOK(t, err)
		rows := []logdata.Row{testRow(tenantA, testTime.UnixNano(), "durable"), testRow(tenantA, testTime.UnixNano(), "tied")}
		rows[0].Fields[strings.Repeat("k", 128)] = strings.Repeat("a", 8192)
		requireOK(t, db.WritePacked(t.Context(), tenantA, packTestRows(rows)))
		os.Exit(0)
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestPackedWALCrash$")
	cmd.Env = append(os.Environ(), "OV_PACKED_CRASH_TEST="+dir, "GORACE=atexit_sleep_ms=0")
	if data, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, data)
	}
	db := openTest(t, dir, testOptions())
	got := readTest(t, db, tenantA, ScanOptions{})
	if len(got) != 2 || got[0].Fields["_msg"] != "durable" || got[1].Fields["_msg"] != "tied" || len(got[0].Fields[strings.Repeat("k", 128)]) != 8192 {
		t.Fatal("packed WAL replay")
	}
}
