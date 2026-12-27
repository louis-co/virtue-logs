package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func fillCountBlocks(t *testing.T, db *DB) []logdata.Row {
	t.Helper()
	ts := testTime.UnixNano()
	var want []logdata.Row
	for part := range 12 {
		rows := make([]logdata.Row, 1001)
		for i := range rows {
			seq := part*len(rows) + i
			r := testRow(tenantA, ts+int64(seq), fmt.Sprint(seq))
			r.Fields["level"] = []string{"warn", "info", "error"}[seq%3]
			if seq%5 == 0 {
				r.Fields["app"] = "payments"
				r.Fields["_stream"] = `{app="payments"}`
				r.Fields["_stream_id"] = logdata.StreamID(tenantA, r.Fields["_stream"])
			}
			rows[i] = r
			want = append(want, r)
		}
		if part%2 == 0 {
			requireOK(t, db.Write(t.Context(), tenantA, rows))
		} else {
			requireOK(t, db.WritePacked(t.Context(), tenantA, packTestRows(rows)))
		}
		requireOK(t, db.Write(t.Context(), tenantB, []logdata.Row{testRow(tenantB, ts, "unrelated")}))
		if part < 11 {
			requireOK(t, db.Flush())
		}
	}
	return want
}

func countPredicates() []ColumnTest {
	return []ColumnTest{
		{Field: "_stream", Accept: func(s string) bool { return s == `{app="payments"}` }, Labels: []ColumnTest{
			{Field: "app", StringExact: true, Literal: "payments", Accept: func(s string) bool { return s == "payments" }},
		}},
		{Field: "level", StringExact: true, Literal: "error", Accept: func(s string) bool { return s == "error" }},
	}
}

func TestCountBlocks(t *testing.T) {
	o := testOptions()
	o.CacheBytes = 16 << 20
	db := openTest(t, t.TempDir(), o)
	rows := fillCountBlocks(t, db)
	ts := testTime.UnixNano()
	tests := countPredicates()
	for _, opts := range []ScanOptions{{}, {Start: ts + 5103, End: ts + 11808, Reverse: true}, {End: ts + 3001}, {Start: ts + 100000}, {Parallelism: 1}, {Details: true}} {
		var want int64
		for _, r := range rows {
			if opts.includes(r.Time) && tests[0].Accept(r.Fields["_stream"]) && tests[1].Accept(r.Fields["level"]) {
				want++
			}
		}
		for pass := range 4 {
			var stats ScanStats
			opts.Stats = &stats
			got, err := db.CountBlocks(t.Context(), tenantA, opts, tests)
			if err != nil || got != want || stats.BlocksSkipped+stats.BlocksRead == 0 {
				t.Fatalf("%+v pass %d: %d != %d, %v", opts, pass, got, want, err)
			}
		}
	}
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Go(func() {
			var want int64
			start := ts + int64(i*790)
			for _, r := range rows {
				if r.Time >= start && r.Fields["level"] == "error" {
					want++
				}
			}
			got, err := db.CountBlocks(t.Context(), tenantA, ScanOptions{Start: start}, tests[1:])
			if err != nil || got != want {
				t.Errorf("%d: %d != %d, %v", i, got, want, err)
			}
		})
	}
	wg.Wait()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if n, err := db.CountBlocks(ctx, tenantA, ScanOptions{}, tests); n != 0 || !errors.Is(err, context.Canceled) {
		t.Fatal(n, err)
	}
	requireOK(t, db.Close())
	if n, err := db.CountBlocks(t.Context(), tenantA, ScanOptions{}, tests); n != 0 || !errors.Is(err, ErrClosed) {
		t.Fatal(n, err)
	}
}

func TestColdCountError(t *testing.T) {
	for _, i := range []int{1, 10} {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			db := openTest(t, t.TempDir(), testOptions())
			fillCountBlocks(t, db)
			a := db.days["20261225"].parts[i]
			requireOK(t, os.Truncate(a.path, 8))
			if n, err := db.CountBlocks(t.Context(), tenantA, ScanOptions{}, countPredicates()); err == nil || n != 0 {
				t.Fatalf("partial count %d accepted: %v", n, err)
			}
			if a.refs.Load() != 0 {
				t.Fatal("leaked pin")
			}
		})
	}
}

func TestAutomaticCountLimits(t *testing.T) {
	p := &part{blocks: []block{{Tenant: tenantA, labels: []string{"app"}, Columns: []column{
		{Name: "_stream", codec: indexStream}, {Name: "app", Raw: 4096}, {Name: "level", Raw: 1500},
	}}}}
	tests := countPredicates()
	parts := []*part{p}
	small := func() bool { return smallCountColumns(parts, tenantA, ScanOptions{}, tests) }
	if !exactCount(tests) || !small() {
		t.Fatal("missed narrow projection")
	}
	p.blocks[0].labels = nil
	if small() {
		t.Fatal("no proof for reconstructed stream")
	}
	p.blocks[0].labels = []string{"app"}
	p.blocks[0].Columns[1].Raw = 129 << 10
	if small() {
		t.Fatal("large label eligible")
	}
	p.blocks[0].Columns[1].Raw = 4096
	p.blocks[0].Columns[2].codec = indexMessage
	if small() {
		t.Fatal("message dependencies eligible")
	}
	tests[0].Labels[0].StringExact = false
	if exactCount(tests) {
		t.Fatal("unproven label eligible")
	}
	tests[0].Labels = nil
	if exactCount(tests) || exactCount(nil) || exactCount([]ColumnTest{{Field: "_msg", Literal: "error"}}) {
		t.Fatal("unproven predicate eligible")
	}

	reads := &partReads{countReaders: make(chan struct{}, 3)}
	if reads.claimCountReaders(1) != 1 || reads.claimCountReaders(100) != 2 || reads.claimCountReaders(1) != 0 {
		t.Fatal("overflowed reader limit")
	}
}

func TestSmallDictionaryAdmission(t *testing.T) {
	for _, early := range []bool{false, true} {
		t.Run(strconv.FormatBool(early), func(t *testing.T) {
			o := testOptions()
			o.CacheBytes = 1 << 20
			o.CacheMisses = 2
			o.CacheSmallDictionaries = early
			db := openTest(t, t.TempDir(), o)
			rows := make([]logdata.Row, 1024)
			for i := range rows {
				r := testRow(tenantA, testTime.UnixNano()+int64(i), fmt.Sprintf("event %d", i))
				r.Fields["small"] = fmt.Sprintf("group-%d", i%64)
				r.Fields["larger"] = fmt.Sprintf("shard-%d", i%65)
				rows[i] = r
			}
			requireOK(t, db.Write(t.Context(), tenantA, rows))
			requireOK(t, db.Flush())
			fields := []string{"small", "larger"}
			b := db.days["20261225"].parts[0].blocks[0]
			for i, key := range fields {
				if c := indexColumn(t, b, key); int(c.DictItems) != 64+i {
					t.Fatalf("%s has %d dictionary items", key, c.DictItems)
				}
			}
			for pass := range 3 {
				requireOK(t, db.ScanBlocks(t.Context(), tenantA, ScanOptions{}, func(view *ColumnBlock) error {
					for _, key := range fields {
						v, err := view.Column(key)
						if err != nil {
							return err
						}
						if key == "small" && (v.masks != nil) != (early || pass >= 1) {
							t.Fatalf("pass %d masks=%t", pass, v.masks != nil)
						}
					}
					return nil
				}))
				stats := db.CacheStats()
				want := []uint64{0, 0, 2}[pass]
				if pass > 0 && early {
					want++
				}
				if stats.Hits != want || stats.Bytes > stats.Capacity {
					t.Fatalf("pass %d hits=%d want=%d (%+v)", pass, stats.Hits, want, stats)
				}
			}
		})
	}
}

func TestResidentFirstCountBuildsMasks(t *testing.T) {
	o := testOptions()
	o.CacheBytes = 16 << 20
	o.CacheSmallDictionaries = true
	db := openTest(t, t.TempDir(), o)
	fillCountBlocks(t, db)
	requireOK(t, db.Flush())
	// Simulate reading group labels for an initial aggregation.
	requireOK(t, db.ScanBlocks(t.Context(), tenantA, ScanOptions{}, func(b *ColumnBlock) error {
		if _, err := b.Column("app"); err != nil {
			return err
		}
		_, err := b.Column("level")
		return err
	}))
	var expected int64
	for pass := range 3 {
		var s ScanStats
		n, err := db.CountBlocks(t.Context(), tenantA, ScanOptions{Stats: &s}, countPredicates())
		requireOK(t, err)
		if pass == 0 {
			expected = n
		}
		if n == 0 || n != expected || s.BytesRead != 0 || s.buildingMasks != (pass == 0) {
			t.Fatalf("pass %d count=%d stats=%+v", pass, n, s)
		}
	}
}
