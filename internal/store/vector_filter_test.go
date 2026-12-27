package store

import (
	"context"
	"errors"
	"math"
	"slices"
	"strconv"
	"sync"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// Construct the old sparse text representation explicitly. The reader
// may turn a repeated column from such a part into a dictionary in memory.
func encodedValues(t *testing.T, n int, value func(int) string) Vector {
	t.Helper()
	var c colBuilder
	for i := range n {
		if v := value(i); v != "" {
			c.add(i, v)
		}
	}
	d, err := decodeValues(c.data, n)
	requireOK(t, err)
	before := d.size
	d.reserveMasks()
	if d.values.masks != nil {
		if d.size-before < int64(8*((n+63)/64)*len(d.values.dict)) {
			t.Fatal("index outside cache charge")
		}
		if d.values.masks.data != nil {
			t.Fatal("premature index build")
		}
	}
	return d.values
}

// Exercise the on-disk dictionary path even when the legacy sparse
// reader's short sample contains no repeated strings.
func storedDictionary(t *testing.T, n int, value func(int) string) Vector {
	t.Helper()
	var c colBuilder
	for i := range n {
		if x := value(i); x != "" {
			c.add(i, x)
		}
	}
	raw, _, items, size := c.dictionary(n)
	if items == 0 {
		return encodedValues(t, n, value)
	}
	d, err := decodeDictionary(raw, column{DictItems: items, DictBytes: size}, n)
	requireOK(t, err)
	d.reserveMasks()
	return d.values
}

func TestVectorIntersections(t *testing.T) {
	for _, n := range []int{255, 256, 257, 1025, 4095, 4096} {
		a := encodedValues(t, n, func(i int) string { return []string{"", "A", "b", "c", "A"}[i%5] })
		b := encodedValues(t, n, func(i int) string { return []string{"yes", "no", ""}[i%3] })
		wide := storedDictionary(t, n, func(i int) string { return strconv.Itoa(i % 73) })
		plain := encodedValues(t, n, func(i int) string { return strconv.Itoa(i) })
		if (n >= 256) != (a.masks != nil) || wide.masks != nil || plain.masks != nil || plain.codes != nil {
			t.Fatal("unexpected dictionary/index eligibility", n)
		}
		values := map[string]Vector{"a": a, "b": b, "wide": wide, "plain": plain, "missing": {}}
		c := &ColumnBlock{ctx: t.Context(), loaded: &loadedColumns{more: values}}
		nonempty := func(s string) bool { return s != "" }
		empty := func(s string) bool { return s == "" }
		all := func(string) bool { return true }
		ab := func(s string) bool { return s == "A" || s == "b" }
		for _, ts := range [][]ColumnTest{
			{{Field: "a", Accept: all}}, {{Field: "a", Accept: empty}}, {{Field: "a", Accept: ab}, {Field: "b", Accept: nonempty}}, {{Field: "b", Accept: empty}, {Field: "a", Accept: ab}},
			{{Field: "a", Accept: nonempty}, {Field: "a", Accept: empty}}, {{Field: "a", Accept: ab}, {Field: "missing", Accept: empty}, {Field: "b", Accept: nonempty}},
			{{Field: "missing", Accept: nonempty}}, {{Field: "plain", Accept: nonempty}, {Field: "a", Accept: empty}}, {{Field: "wide", Accept: func(s string) bool { return s == "4" }}, {Field: "b", Accept: nonempty}},
		} {
			for _, lo := range []int{0, 1, 62, 63, 64, 65, 129, n - 2, n - 1} {
				for _, hi := range []int{lo, min(n, lo+1), min(n, lo+63), min(n, lo+64), n - 1, n} {
					if hi < lo {
						continue
					}
					want := []int{}
					for i := lo; i < hi; i++ {
						ok := true
						for _, test := range ts {
							ok = ok && test.Accept(values[test.Field].At(i))
						}
						if ok {
							want = append(want, i)
						}
					}
					count, err := c.CountMatches(Selection{start: lo, end: hi}, ts)
					requireOK(t, err)
					if count != len(want) {
						t.Fatalf("count within %d..%d: got %d want %d", lo, hi, count, len(want))
					}
					got, err := c.Match(Selection{start: lo, end: hi}, ts)
					requireOK(t, err)
					if got.Len() != len(want) {
						t.Fatalf("n=%d range=%d..%d have %d want %d", n, lo, hi, got.Len(), len(want))
					}
					for i, idx := range want {
						if got.At(i) != idx {
							t.Fatal("selection reordered", idx, got.At(i))
						}
					}
				}
			}
		}
	}
}

func TestConcurrentDictionaryCounts(t *testing.T) {
	const n = 4093
	v := encodedValues(t, n, func(i int) string { return []string{"zero", "one", "", "one", "two"}[i%5] })
	raw := slices.Clone(v.codes)
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			c := ColumnBlock{ctx: t.Context(), loaded: &loadedColumns{more: map[string]Vector{"key": v}}}
			s := Selection{end: n}
			order, frequency := v.CodeCounts(s)
			if !slices.Equal(order, []byte{1, 2, 0, 3}) || !slices.Equal(frequency, []uint16{819, 819, 1637, 818}) {
				t.Error("wrong dictionary counts", order, frequency)
			}
			narrow, err := c.Match(s, []ColumnTest{{Field: "key", Accept: func(s string) bool { return s == "one" }}})
			if err != nil || narrow.Len() != int(frequency[2]) {
				t.Errorf("narrow %v %d", err, narrow.Len())
			}
			for _, subset := range []Selection{s.Slice(1, n), s.Slice(0, n-1), narrow} {
				if order, counts := v.CodeCounts(subset); order != nil || counts != nil {
					t.Error("full weights applied to partial selection")
				}
			}
		})
	}
	wg.Wait()
	if !slices.Equal(raw, v.codes) {
		t.Fatal("modified shared dictionary")
	}
}

func TestColumnSelectionCancellation(t *testing.T) {
	v := encodedValues(t, 4096, func(i int) string { return strconv.Itoa(i % 4) })
	ctx, cancel := context.WithCancel(t.Context())
	c := ColumnBlock{ctx: ctx, loaded: &loadedColumns{more: map[string]Vector{"key": v}}}
	_, err := c.Match(Selection{end: 4096}, []ColumnTest{{Field: "key", Accept: func(string) bool { cancel(); return true }}})
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	for _, v := range []Vector{{}, v, {raw: make([]string, 65537)}} {
		if _, err := v.Match(ctx, Selection{end: 1}, func(string) bool { return true }); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
}

func TestCompactIntegerColumns(t *testing.T) {
	const n = 4096
	for _, tc := range []struct {
		lo, span      uint64
		short, sorted bool
	}{
		{0, 800, true, false}, {math.MaxUint16 - 400, 401, true, false}, {0, 2048, true, true},
		{0, 2049, true, false}, {0, 4095, false, false}, {math.MaxUint16 - 100, 256, false, false},
		{1 << 53, 313, false, false}, {math.MaxUint64 - 511, 512, false, true},
	} {
		var c colBuilder
		want := make([]string, n)
		for i := range want {
			j := uint64((i * 53) % n)
			if tc.sorted {
				j = uint64(i)
			}
			want[i] = strconv.FormatUint(tc.lo+j*tc.span/n, 10)
			c.add(i, want[i])
		}
		raw, info := c.integers(n)
		if info == nil || info.Delta != tc.sorted {
			t.Fatal("bad fixture", tc, info)
		}
		d, err := decodeIntegerVector(raw, info, n, true)
		requireOK(t, err)
		full, err := decodeIntegers(raw, info, n)
		requireOK(t, err)
		values := d.values.Unsigned16()
		if (values != nil) != tc.short || full.values.Unsigned16() != nil || tc.short && d.size >= full.size {
			t.Fatal("unexpected representation", tc, d.size, full.size)
		}
		for i, text := range want {
			if d.values.At(i) != text || full.values.At(i) != text || tc.short && strconv.Itoa(int(values[i])) != text {
				t.Fatal("lost integer value", tc, i, text)
			}
		}
		for _, s := range []Selection{{end: n}, {start: 257, end: 842}, {start: 1, end: 3}, {end: 4, indices: []int{0, 37, 65, n - 1}}} {
			accept := func(value string) bool { return value[len(value)-1]%2 == 0 }
			var matched []int
			for i := range s.Len() {
				if j := s.At(i); accept(want[j]) {
					matched = append(matched, j)
				}
			}
			got, err := d.values.Match(t.Context(), s, accept)
			requireOK(t, err)
			if got.Len() != len(matched) {
				t.Fatal("wrong matching values")
			}
			for i, j := range matched {
				if got.At(i) != j {
					t.Fatal("reordered", i, j)
				}
			}
		}
		if _, err := decodeIntegerVector(raw[:len(raw)-1], info, n, true); err == nil {
			t.Fatal("accepted truncation")
		}
	}
}

func TestIndexedCacheAndHotRows(t *testing.T) {
	for _, capacity := range []int64{-1, 512, 32 << 10} {
		opts := testOptions()
		opts.CacheBytes = capacity
		opts.CacheMisses = 1
		db := openTest(t, t.TempDir(), opts)
		for part, n := range []int{4096, 700} {
			rows := make([]logdata.Row, n)
			for i := range rows {
				r := testRow(tenantA, testTime.UnixNano()+int64((n-i)*3), "batch")
				r.Fields["x"] = strconv.Itoa(i % 8)
				r.Fields["y"] = strconv.Itoa(i % 715)
				rows[i] = r
			}
			requireOK(t, db.Write(t.Context(), tenantA, rows))
			if part == 0 {
				requireOK(t, db.Flush())
			}
		}
		for range 3 {
			var found int
			requireOK(t, db.ScanBlocks(t.Context(), tenantA, ScanOptions{}, func(b *ColumnBlock) error {
				s, err := b.SelectTime(0, 0)
				if err != nil {
					return err
				}
				v, err := b.Column("x")
				if err != nil {
					return err
				}
				if b.hot != nil && v.masks != nil {
					t.Error("indexed mutable batch")
				}
				s, err = b.Match(s, []ColumnTest{{Field: "x", Accept: func(v string) bool { return v == "2" }}})
				if err != nil {
					return err
				}
				r, err := b.Rows(s, []string{"x", "y"}, true)
				if err != nil {
					return err
				}
				for _, row := range r {
					if row.Fields["x"] != "2" {
						t.Error("mutation escaped a private row")
					}
					row.Fields["x"] = "changed"
				}
				found += len(r)
				return nil
			}))
			if found != 512+88 {
				t.Fatal("bad hit count", found)
			}
			stat := db.CacheStats()
			if stat.Bytes > stat.Capacity || capacity < 1024 && stat.Entries > 0 {
				t.Fatal("cache over budget", stat)
			}
		}
	}
}

func TestCodeMaskBytesAndTails(t *testing.T) {
	for _, n := range []int{0, 1, 7, 8, 9, 63, 64, 65, 255, 256, 257, 4093, 4096} {
		buf := make([]byte, n)
		for i := range buf {
			buf[i] = byte(i*73 + i/256)
		}
		for c := range 256 {
			var got, want rowBits
			fillCodeMask(got[:(n+63)/64], buf, byte(c))
			for i, x := range buf {
				if int(x) == c {
					want.add(i)
				}
			}
			if got != want {
				t.Fatalf("%d rows, code %d: mask differs", n, c)
			}
		}
	}
}

func TestWideMaskFirstLookup(t *testing.T) {
	const n = 4091
	v := storedDictionary(t, n, func(i int) string { return strconv.Itoa(i % 40) })
	m := v.masks
	if m == nil {
		t.Fatal("unindexed test column")
	}
	test := func(i int) {
		c := ColumnBlock{ctx: t.Context(), loaded: &loadedColumns{more: map[string]Vector{"key": v}}}
		s := Selection{start: 27, end: n - 1}
		term := strconv.Itoa(i % 40)
		match := func(a string) bool { return a == term || (i%3 == 1 && a == "13") }
		r, err := c.Match(s, []ColumnTest{{Field: "key", Accept: match}})
		if err != nil {
			t.Error(err)
			return
		}
		j := 0
		for p := s.start; p < s.end; p++ {
			if !match(v.At(p)) {
				continue
			}
			if j >= r.Len() || r.At(j) != p {
				t.Errorf("bad lookup %d at row %d", i, p)
				return
			}
			j++
		}
		if j != r.Len() {
			t.Error("extra rows", j, r.Len())
		}
	}
	test(21)
	if m.first.Load() == nil || m.data != nil {
		t.Fatal("first lookup built all bitmaps")
	}
	var wg sync.WaitGroup
	for i := range 64 {
		wg.Go(func() { test(i) })
	}
	wg.Wait()
	if m.data == nil {
		t.Fatal("multi-value lookup failed to build shared index")
	}
}
