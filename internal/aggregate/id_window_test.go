package aggregate

import (
	"math"
	"strconv"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

func TestDistinctIDStorageBoundaries(t *testing.T) {
	const base = uint64(math.MaxUint64 - 65535)
	const block = 4096
	sets := map[string]map[string]bool{}
	odd := []string{"", "0001", "+1", "1", "-0", "0", "18446744073709551616", "18446744073709551615", "1.00", "a\x00b", "\xff"}
	// Include several packed ranges, repeated IDs across their boundaries,
	// out-of-window values, low-cardinality text, hot maps and a live batch.
	var rows []logdata.Row
	for i := range 5*block + 357 {
		var s string
		switch i / block {
		case 0, 1:
			s = strconv.FormatUint(base+uint64((i*7919)%65536), 10)
		case 2:
			s = strconv.FormatUint(base+uint64(((i-block*2)*7919)%65536), 10)
		case 3:
			s = strconv.Itoa((i * 31) % 521)
		default:
			s = odd[i%len(odd)]
			if i%13 == 0 {
				s = strconv.FormatUint(base+uint64((i*7919)%65536), 10)
			}
		}
		g := strconv.Itoa(i % 4)
		if sets[g] == nil {
			sets[g] = make(map[string]bool)
		}
		if s != "" {
			sets[g][s] = true
		}
		rows = append(rows, makeRow(testBaseTime.UnixNano()+int64(i), map[string]string{"g": g, "id": s}))
	}
	db := openTestStore(t, rows[:5*block], rows[5*block:5*block+117], buildPackedBatch(rows[5*block+117:]))
	for _, q := range []string{
		"stats by (g) count_uniq(id) n, count_uniq(id) limit 117 k",
		"stats by (g) count_uniq(id) n, count_uniq(id) limit 117 k, count_uniq_hash(id) h",
	} {
		got, _, _ := runColumnVsRow(t, db, q, ql.Env{}, 0, 0, nil)
		if len(got) != len(sets) {
			t.Fatalf("got %d groups", len(got))
		}
		for _, row := range got {
			f := row.Fields
			want := strconv.Itoa(len(sets[f["g"]]))
			if f["n"] != want || f["k"] != "117" || f["h"] != "" && f["h"] != want {
				t.Fatalf("got %v, want %s", f, want)
			}
		}
	}
}

func TestExactIntegerBudget(t *testing.T) {
	const size = 4096
	rows := make([]logdata.Row, size)
	var charge int64
	for i := range rows {
		x := strconv.FormatUint(99999999999999000+uint64(i%2048), 10)
		if i < 2048 {
			charge += 48 + int64(len(x))
		}
		rows[i] = makeRow(testBaseTime.UnixNano()+int64(i), map[string]string{"x": x})
	}
	db := openTestStore(t, rows, nil, nil)
	err := db.ScanBlocks(t.Context(), testTenant, store.ScanOptions{}, func(b *store.ColumnBlock) error {
		s, err := b.SelectTime(0, 0)
		if err != nil {
			return err
		}
		v, err := b.Column("x")
		if err != nil {
			return err
		}
		if x, _, _ := v.Unsigned64(); x == nil {
			t.Fatal("expected typed column")
		}
		// Give the bitmap path ample local headroom while the shared
		// pool is tight. Every new ID must still acquire a reservation.
		for _, tc := range []struct{ stage, shared int64 }{
			{charge - 1, 1 << 30}, {charge, 1 << 30}, {1 << 30, 1 << 30}, {1 << 30, charge - 1}, {1 << 30, charge},
		} {
			budget := min(tc.stage, tc.shared)
			pool := ql.NewMemoryPool(tc.shared)
			memory := pool.Begin()
			r := &run{plan: &plan{env: ql.Env{Context: t.Context(), MaxBytes: tc.stage, Memory: memory}, metrics: []metric{{kind: "count_uniq"}}}}
			c := columnGroups{single: &group{states: make([]accumulator, 1)}}
			err := c.reduceDistinct(r, 0, s, v)
			a := &c.single.states[0]
			if (err != nil) != (budget < charge) || r.used > budget || a.ids == nil || a.ids.words == nil {
				t.Fatalf("budget=%d charge=%d used=%d n=%d err=%v", budget, charge, r.used, a.n, err)
			}
			if pool.Used() != r.used {
				t.Fatalf("shared=%d stage=%d", pool.Used(), r.used)
			}
			memory.Release()
			if err == nil && (r.used != charge || a.n != 2048) {
				t.Fatalf("incorrect charge=%d n=%d", r.used, a.n)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// Exercise sparse growth, exact migration, uint64 wraparound and duplicate
// detection across numeric and string views against an independent text set.
func FuzzIDWindow(f *testing.F) {
	f.Add(uint64(math.MaxUint64-127), uint16(2), []byte{0, 1, 2, 255, 0, 1, 4, 2, 255})
	f.Add(uint64(500), uint16(1024), []byte("strings and offsets 000111222"))
	f.Add(uint64(0), uint16(96), []byte("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"))
	f.Fuzz(func(t *testing.T, base uint64, width uint16, data []byte) {
		if len(data) > 4096 {
			return
		}
		d := &idWindow{base: base, nwords: uint64(width)%maxIDWords + 1, slots: make([]uint32, 16)}
		a := accumulator{ids: d}
		m := metric{kind: "count_uniq"}
		r := run{plan: &plan{env: ql.Env{MaxBytes: 1 << 24}}}
		seen := map[string]bool{}
		var used int64
		for i, b := range data {
			x := base + (uint64(b)*31+uint64(i/8)*7)%(d.nwords*64+5)
			if b == 0 {
				x = 0
			}
			s := strconv.FormatUint(x, 10)
			var err error
			if i%3 == 0 {
				err = a.observeID(&r, x, idCost(x))
			} else {
				if b%5 == 0 {
					s = "0" + s
				}
				err = addDistinct(&r, &m, &a, s)
			}
			if !seen[s] {
				seen[s] = true
				used += 48 + int64(len(s))
			}
			if err != nil || a.n != uint64(len(seen)) || r.used != used {
				t.Fatalf("i=%d got=%d want=%d used=%d want=%d err=%v", i, a.n, len(seen), r.used, used, err)
			}
		}
	})
}
