package store

import (
	"encoding/binary"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func TestPackUnsigned(t *testing.T) {
	rng := rand.New(rand.NewPCG(456, 987))
	for width := 1; width <= 64; width++ {
		hi := uint64(1)<<width - 1
		lo := uint64(0)
		if width%2 != 0 {
			lo = math.MaxUint64 - hi
		}
		const rows = 701
		want := make([]string, rows)
		var c colBuilder
		for i := range want {
			x := lo + (rng.Uint64() & hi)
			if i == 0 {
				x = lo + hi
			}
			if i == 1 {
				x = lo
			}
			want[i] = strconv.FormatUint(x, 10)
			c.add(i, want[i])
		}
		raw, info := c.integers(rows)
		if info == nil || info.Delta || info.Min != lo || info.Max != lo+hi || len(raw) != (width*rows+7)/8 {
			t.Fatal(width, info, len(raw))
		}
		for _, compact := range []bool{false, true} {
			v, err := decodeIntegerVector(raw, info, rows, compact)
			requireOK(t, err)
			for i, x := range want {
				if v.values.At(i) != x {
					t.Fatalf("width %d idx %d got %s want %s", width, i, v.values.At(i), x)
				}
			}
			if _, err := decodeIntegerVector(raw[1:], info, rows, compact); err == nil {
				t.Fatal("short column")
			}
			if len(raw)*8 > width*rows {
				raw[len(raw)-1] |= 128
				if _, err := decodeIntegerVector(raw, info, rows, compact); err == nil {
					t.Fatal("invalid padding")
				}
				raw[len(raw)-1] &^= 128
			}
		}
	}
}

func TestIntegerDeltaAndRangeChecks(t *testing.T) {
	var c colBuilder
	const n = 2048
	for i := range n {
		c.add(i, strconv.Itoa(i+1500))
	}
	data, info := c.integers(n)
	if info == nil || !info.Delta || len(data) != n {
		t.Fatal(info)
	}
	vs, err := decodeIntegers(data, info, n)
	requireOK(t, err)
	if vs.values.At(n-1) != "3547" {
		t.Fatal("bad delta decode")
	}
	for _, v := range [][]byte{data[:500], append(data, 0), binary.AppendUvarint(nil, math.MaxUint64)} {
		if _, err := decodeIntegers(v, info, n); err == nil {
			t.Fatal("invalid delta accepted")
		}
	}
	b := block{Columns: []column{{Name: "seq", Integer: info}}}
	for _, value := range []string{"1499", "3548", "01500", "15", "-", "1e3", "1.0", "18446744073709551616", "000", "184467440737095516150", "+9919"} {
		if b.mightMatch(logdata.Tenant{}, ScanOptions{Hints: []Hint{{Field: "seq", Value: value}}}) {
			t.Error("invalid value", value)
		}
	}
	for _, value := range []string{"1500", "3547", "1699"} {
		if !b.mightMatch(logdata.Tenant{}, ScanOptions{Hints: []Hint{{Field: "seq", Value: value, Word: true}}}) {
			t.Error("excluded", value)
		}
	}
}

func TestNoNumericCoercion(t *testing.T) {
	for _, x := range []string{"", "0.0", "00", " 123", "-3", "3.1", "a3", "18446744073709551616", "100000000000000000000"} {
		if _, ok := decimal([]byte(x)); ok {
			t.Error("accepted", x)
		}
		var c colBuilder
		for i := range 100 {
			c.add(i, strconv.Itoa(i))
		}
		c.add(100, x)
		if _, info := c.integers(101); info != nil {
			t.Fatal("coerced", x)
		}
	}
}

func FuzzReadIntegerColumn(f *testing.F) {
	f.Add([]byte{0, 1}, uint64(300), uint64(301), uint16(2), true)
	f.Add([]byte{2}, uint64(0), uint64(1), uint16(2), false)
	f.Fuzz(func(t *testing.T, data []byte, lo, hi uint64, n uint16, delta bool) {
		info := &integerIndex{Min: lo, Max: hi, Delta: delta}
		col, err := decodeIntegers(data, info, int(n))
		if err != nil {
			return
		}
		for i := range int(n) {
			x, ok := decimal([]byte(col.values.At(i)))
			if !ok || x < lo || x > hi {
				t.Fatal(i, x)
			}
		}
	})
}

func TestWideIntegerPointReads(t *testing.T) {
	for _, base := range []uint64{0, 999999999999999950, math.MaxUint64 - 4095} {
		const n = 4096
		var c colBuilder
		want := make([]string, n)
		for i := range want {
			want[i] = strconv.FormatUint(base+uint64(i), 10)
			c.add(i, want[i])
		}
		data, idx := c.integers(n)
		d, err := decodeIntegerVector(data, idx, n, true)
		requireOK(t, err)
		v := d.values
		numbers, lo, hi := v.Unsigned64()
		if len(numbers) != n || lo != base || hi != base+n-1 || numbers[n-1] != hi || len(v.Unsigned16()) != 0 {
			t.Fatalf("wrong range for %d", base)
		}
		w := v.wide
		if d.size < int64(n*(8+len(want[n-1]))) || w.text != "" || w.ends != nil {
			t.Fatalf("unaccounted or eager decimal text, %d", d.size)
		}
		b := &ColumnBlock{ctx: t.Context(), times: make([]int64, n), block: &block{Rows: n, Columns: []column{{Name: "id"}}}, loaded: &loadedColumns{more: map[string]Vector{"id": v}}}
		all := Selection{end: n}
		for _, target := range []string{want[0], want[65], want[n-1], "0" + want[65], "+" + want[65], "18446744073709551616"} {
			pred := ColumnTest{Field: "id", IntegerExact: true, Literal: target, Accept: func(x string) bool { return x == target }}
			for _, sel := range []Selection{all, all.Slice(64, n-1), all.Filter(func(i int) bool { return i%2 != 0 })} {
				expected := sel.Clone().Filter(func(i int) bool { return want[i] == target })
				got, err := b.Match(sel, []ColumnTest{pred})
				requireOK(t, err)
				if got.Len() != expected.Len() || got.Len() != 0 && got.At(0) != expected.At(0) {
					t.Fatalf("target=%s got=%+v want=%+v", target, got, expected)
				}
			}
		}
		rows, err := b.Rows(all.Filter(func(i int) bool { return i == 3 || i == 1027 }), []string{"id"}, true)
		requireOK(t, err)
		if rows[0].Fields["id"] != want[1027] || rows[1].Fields["id"] != want[3] || w.text != "" {
			t.Fatal("point projection materialized full block or returned wrong ID")
		}
		var wg sync.WaitGroup
		for i := range 8 {
			wg.Go(func() {
				for j := i; j < n; j += 8 {
					if v.At(j) != want[j] {
						t.Errorf("id[%d] = %q want %q", j, v.At(j), want[j])
						return
					}
				}
			})
		}
		wg.Wait()
		if int64(len(w.text)+4*len(w.ends)+8*len(numbers)) > d.size || (w.ends == nil) != (len(want[0]) == len(want[n-1])) {
			t.Fatal("wrong layout or cache charge")
		}
		prefix := want[42][:1]
		got, err := b.Match(all, []ColumnTest{{Field: "id", Literal: prefix, Accept: func(x string) bool { return strings.HasPrefix(x, prefix) }}})
		requireOK(t, err)
		count := 0
		for _, x := range want {
			if strings.HasPrefix(x, prefix) {
				count++
			}
		}
		if got.Len() != count {
			t.Fatalf("unexpected prefix results %d want %d", got.Len(), count)
		}
	}
}
