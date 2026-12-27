package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"math/rand/v2"
	"strings"
	"testing"
)

// Independent copies of the original HEAD dictionary algorithms for differential
// verification across all widths, tails, padding, and malformed inputs.

func legacyDictionary(c *colBuilder, rows int) (data, filter []byte, items uint8, dictBytes uint32) {
	if c.count < 32 || c.count*4 < rows {
		return
	}
	maxItems := min(255, c.count/4)
	index := make(map[string]byte, 8)
	codes := make([]byte, rows)
	raw := c.data
	var table []byte
	row := -1
	for len(raw) > 0 {
		delta, n := binary.Uvarint(raw)
		row += int(delta) + 1
		raw = raw[n:]
		size, n := binary.Uvarint(raw)
		raw = raw[n:]
		value := raw[:size]
		raw = raw[size:]
		code := index[string(value)]
		if code == 0 {
			if len(index) >= maxItems || len(table)+n+len(value) > maxDictionaryBytes {
				return
			}
			code = byte(len(index) + 1)
			index[string(value)] = code
			table = binary.AppendUvarint(table, size)
			table = append(table, value...)
		}
		codes[row] = code
	}
	width := bits.Len8(uint8(len(index)))
	codeBytes := (width*rows + 7) / 8
	if (len(table)+codeBytes)*2 > len(c.data) {
		return
	}
	data = make([]byte, len(table)+codeBytes)
	copy(data, table)
	legacyPackCodes(data[len(table):], codes, width)
	filter = make([]byte, max(8, len(index)*4))
	for v := range index {
		addFilterValue(filter, v)
	}
	return data, filter, uint8(len(index)), uint32(len(table))
}

func legacyPackCodes(dst, codes []byte, width int) {
	if width == 8 {
		copy(dst, codes)
		return
	}
	var pending uint16
	var shift uint
	i := 0
	for _, code := range codes {
		pending |= uint16(code) << shift
		shift += uint(width)
		if shift >= 8 {
			dst[i] = byte(pending)
			i++
			shift -= 8
			pending >>= 8
		}
	}
	if shift != 0 {
		dst[i] = byte(pending)
	}
}

func legacyDecodeDictionary(raw []byte, c column, rows int) (*columnData, error) {
	n := int(c.DictItems)
	tableBytes := int(c.DictBytes)
	width := bits.Len8(c.DictItems)
	if n == 0 || tableBytes < 2*n || tableBytes > maxDictionaryBytes || tableBytes+(width*rows+7)/8 != len(raw) {
		return nil, errors.New("invalid dictionary dimensions")
	}
	table := raw[:tableBytes]
	text := string(table)
	dict := make([]string, n+1)
	for i := 1; i <= n; i++ {
		l, m := binary.Uvarint(table)
		if m <= 0 || l == 0 || l > uint64(len(table)-m) {
			return nil, errors.New("invalid dictionary item")
		}
		table = table[m:]
		start := len(text) - len(table)
		dict[i] = text[start : start+int(l)]
		table = table[l:]
	}
	if len(table) != 0 {
		return nil, errors.New("unexpected dictionary data")
	}
	packed := raw[tableBytes:]
	codes := make([]byte, rows)
	var pending uint16
	var available uint
	mask := byte(1<<width - 1)
	for i := range codes {
		if available < uint(width) {
			pending |= uint16(packed[0]) << available
			packed = packed[1:]
			available += 8
		}
		code := byte(pending) & mask
		if int(code) > n {
			return nil, errors.New("invalid dictionary reference")
		}
		codes[i] = code
		pending >>= uint(width)
		available -= uint(width)
	}
	if pending != 0 {
		return nil, errors.New("nonzero dictionary padding")
	}
	v := Vector{dict: dict, codes: codes}
	return &columnData{values: v, size: int64(tableBytes + 16*len(dict) + len(codes))}, nil
}

func TestPackCodesAllWidthsAndTails(t *testing.T) {
	rng := rand.New(rand.NewPCG(101, 202))
	lengths := make([]int, 0, 160)
	for n := 0; n <= 136; n++ {
		lengths = append(lengths, n)
	}
	lengths = append(lengths, 255, 256, 257, 511, 512, 513, 4088, 4089, 4090, 4091, 4092, 4093, 4094, 4095, 4096, 4097)

	for width := 1; width <= 8; width++ {
		maxCode := (1 << width) - 1
		for _, n := range lengths {
			codes := make([]byte, n)
			for i := range codes {
				codes[i] = byte(rng.IntN(maxCode + 1))
			}
			dstLen := (width*n + 7) / 8
			// Allocate extra sentinel bytes to verify packCodes never writes past dstLen.
			const sentinel = 0xA5
			want := make([]byte, dstLen+16)
			got := make([]byte, dstLen+16)
			for i := range want {
				want[i] = sentinel
				got[i] = sentinel
			}
			// Zero only the exact output region as callers do.
			clear(want[:dstLen])
			clear(got[:dstLen])

			legacyPackCodes(want, codes, width)
			packCodes(got, codes, width)
			if !bytes.Equal(got, want) {
				t.Fatalf("width=%d len=%d mismatch:\ngot:  %x\nwant: %x", width, n, got[:min(len(got), 64)], want[:min(len(want), 64)])
			}
		}
	}
}

func makeRawDict(n int, codes []byte) ([]byte, column) {
	var table []byte
	for i := 1; i <= n; i++ {
		s := fmt.Sprintf("v%d", i)
		table = binary.AppendUvarint(table, uint64(len(s)))
		table = append(table, s...)
	}
	width := bits.Len8(uint8(n))
	codeBytes := (width*len(codes) + 7) / 8
	raw := make([]byte, len(table)+codeBytes)
	copy(raw, table)
	legacyPackCodes(raw[len(table):], codes, width)
	return raw, column{DictItems: uint8(n), DictBytes: uint32(len(table))}
}

func TestDecodeDictionaryAllWidthsTailsInvalidAndPadding(t *testing.T) {
	rng := rand.New(rand.NewPCG(303, 404))
	nList := []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 129, 200, 254, 255}
	rowList := make([]int, 0, 80)
	for r := 1; r <= 72; r++ {
		rowList = append(rowList, r)
	}
	rowList = append(rowList, 4087, 4088, 4089, 4090, 4091, 4092, 4093, 4094, 4095, 4096)

	for _, n := range nList {
		width := bits.Len8(uint8(n))
		maxBitsCode := (1 << width) - 1
		for _, rows := range rowList {
			codes := make([]byte, rows)
			for i := range codes {
				codes[i] = byte(rng.IntN(n + 1))
			}
			// Ensure boundary values 0 and n appear when rows >= 2.
			codes[0] = byte(n)
			if rows > 1 {
				codes[rows-1] = 0
			}
			raw, col := makeRawDict(n, codes)

			want, werr := legacyDecodeDictionary(raw, col, rows)
			got, gerr := decodeDictionary(raw, col, rows)
			if werr != nil || gerr != nil {
				t.Fatalf("n=%d rows=%d unexpected err: got=%v want=%v", n, rows, gerr, werr)
			}
			if got.size != want.size || !bytes.Equal(got.values.codes, want.values.codes) {
				t.Fatalf("n=%d rows=%d codes/size mismatch", n, rows)
			}
			if len(got.values.dict) != len(want.values.dict) {
				t.Fatalf("n=%d rows=%d dict len mismatch", n, rows)
			}
			for i := range want.values.dict {
				if got.values.dict[i] != want.values.dict[i] {
					t.Fatalf("n=%d rows=%d dict[%d]: got %q want %q", n, rows, i, got.values.dict[i], want.values.dict[i])
				}
			}

			// Test invalid code (> n) at representative positions if possible.
			if n < maxBitsCode {
				positions := []int{0, rows - 1}
				for _, p := range []int{1, 7, 8, 15, 16, rows / 2, rows - 8, rows - 9} {
					if p > 0 && p < rows-1 {
						positions = append(positions, p)
					}
				}
				badCodes := make([]byte, rows)
				for _, badPos := range positions {
					copy(badCodes, codes)
					badCodes[badPos] = byte(n + 1)
					badRaw, badCol := makeRawDict(n, badCodes)
					_, werr := legacyDecodeDictionary(badRaw, badCol, rows)
					_, gerr := decodeDictionary(badRaw, badCol, rows)
					if werr == nil || gerr == nil || gerr.Error() != werr.Error() {
						t.Fatalf("n=%d rows=%d badPos=%d invalid code: got=%v want=%v", n, rows, badPos, gerr, werr)
					}
					// Also test max code (2^width - 1) if distinct from n+1.
					if maxBitsCode != n+1 {
						badCodes[badPos] = byte(maxBitsCode)
						badRaw2, badCol2 := makeRawDict(n, badCodes)
						_, werr2 := legacyDecodeDictionary(badRaw2, badCol2, rows)
						_, gerr2 := decodeDictionary(badRaw2, badCol2, rows)
						if werr2 == nil || gerr2 == nil || gerr2.Error() != werr2.Error() {
							t.Fatalf("n=%d rows=%d badPos=%d max code: got=%v want=%v", n, rows, badPos, gerr2, werr2)
						}
					}
				}
			}

			// Test nonzero padding in every unused high bit of the last byte.
			usedTailBits := (width * rows) % 8
			if usedTailBits != 0 {
				for bit := usedTailBits; bit < 8; bit++ {
					padRaw := append([]byte(nil), raw...)
					padRaw[len(padRaw)-1] |= byte(1) << bit
					_, werr := legacyDecodeDictionary(padRaw, col, rows)
					_, gerr := decodeDictionary(padRaw, col, rows)
					if werr == nil || gerr == nil || gerr.Error() != werr.Error() {
						t.Fatalf("n=%d rows=%d padBit=%d: got=%v want=%v", n, rows, bit, gerr, werr)
					}
				}
				// Test simultaneous invalid code AND nonzero padding (invalid code must take precedence).
				if n < maxBitsCode {
					badCodes := append([]byte(nil), codes...)
					badCodes[0] = byte(n + 1)
					bothRaw, bothCol := makeRawDict(n, badCodes)
					bothRaw[len(bothRaw)-1] |= 0x80
					_, werr := legacyDecodeDictionary(bothRaw, bothCol, rows)
					_, gerr := decodeDictionary(bothRaw, bothCol, rows)
					if werr == nil || gerr == nil || gerr.Error() != werr.Error() {
						t.Fatalf("n=%d rows=%d both invalid+pad: got=%v want=%v", n, rows, gerr, werr)
					}
				}
			}
		}
	}
}

func TestDecodeDictionaryMalformedTables(t *testing.T) {
	// Long dictionary item (>128 bytes, multi-byte uvarint) valid & invalid.
	longVal := strings.Repeat("abc123", 40) // 240 bytes
	var longTable []byte
	longTable = binary.AppendUvarint(longTable, uint64(len(longVal)))
	longTable = append(longTable, longVal...)
	longRaw := append(append([]byte(nil), longTable...), 0x05) // rows=3, width=1, codes=[1,0,1]
	colLong := column{DictItems: 1, DictBytes: uint32(len(longTable))}
	want, werr := legacyDecodeDictionary(longRaw, colLong, 3)
	got, gerr := decodeDictionary(longRaw, colLong, 3)
	if werr != nil || gerr != nil || got.values.At(0) != longVal || got.values.At(1) != "" || got.values.At(2) != longVal || got.size != want.size {
		t.Fatalf("long item mismatch: got=%v want=%v", gerr, werr)
	}

	cases := []struct {
		name string
		raw  []byte
		col  column
		rows int
	}{
		{"zero_items", []byte{1, 'a', 1}, column{DictItems: 0, DictBytes: 2}, 1},
		{"short_table", []byte{1, 'a', 1}, column{DictItems: 2, DictBytes: 2}, 1},
		{"too_large_table", make([]byte, maxDictionaryBytes+2), column{DictItems: 1, DictBytes: maxDictionaryBytes + 1}, 1},
		{"wrong_raw_len", []byte{1, 'a'}, column{DictItems: 1, DictBytes: 2}, 1},
		{"zero_len_item", []byte{0, 'a', 1}, column{DictItems: 1, DictBytes: 2}, 1},
		{"truncated_varint", []byte{0x80, 0x80, 1}, column{DictItems: 1, DictBytes: 2}, 1},
		{"item_exceeds_table", []byte{5, 'a', 1}, column{DictItems: 1, DictBytes: 2}, 1},
		{"unexpected_trailing", []byte{1, 'a', 0, 1}, column{DictItems: 1, DictBytes: 3}, 1},
		{"rows_zero_valid", []byte{1, 'a'}, column{DictItems: 1, DictBytes: 2}, 0},
	}
	for _, tc := range cases {
		want, werr := legacyDecodeDictionary(tc.raw, tc.col, tc.rows)
		got, gerr := decodeDictionary(tc.raw, tc.col, tc.rows)
		if (werr == nil) != (gerr == nil) {
			t.Fatalf("%s: got err=%v want err=%v", tc.name, gerr, werr)
		}
		if werr != nil && gerr.Error() != werr.Error() {
			t.Fatalf("%s: got err=%q want err=%q", tc.name, gerr.Error(), werr.Error())
		}
		if werr == nil && (got.size != want.size || !bytes.Equal(got.values.codes, want.values.codes)) {
			t.Fatalf("%s: decoded result mismatch", tc.name)
		}
	}
}

func TestDictionaryBuildDifferential(t *testing.T) {
	rng := rand.New(rand.NewPCG(505, 606))

	check := func(name string, c *colBuilder, rows int) {
		t.Helper()
		wData, wFilter, wItems, wBytes := legacyDictionary(c, rows)
		gData, gFilter, gItems, gBytes := c.dictionary(rows)
		if gItems != wItems || gBytes != wBytes {
			t.Fatalf("%s: meta got=(%d,%d) want=(%d,%d)", name, gItems, gBytes, wItems, wBytes)
		}
		if (gData == nil) != (wData == nil) || !bytes.Equal(gData, wData) {
			t.Fatalf("%s: data mismatch (got len=%d want len=%d)", name, len(gData), len(wData))
		}
		if (gFilter == nil) != (wFilter == nil) || !bytes.Equal(gFilter, wFilter) {
			t.Fatalf("%s: filter mismatch (got %x want %x)", name, gFilter, wFilter)
		}
	}

	// 1. All cardinality widths, dense and sparse, various string lengths (1B..200B), UTF-8.
	for _, n := range []int{1, 2, 3, 4, 7, 8, 15, 16, 31, 32, 63, 64, 127, 128, 254, 255} {
		for _, rows := range []int{32, 100, 1024, 4093, 4096, 5000} {
			if rows < n*4 {
				continue
			}
			for _, sparsePct := range []int{100, 75, 30} {
				var c colBuilder
				vals := make([]string, n)
				for i := range n {
					switch i % 5 {
					case 0:
						vals[i] = fmt.Sprintf("%d", i) // 1..3B
					case 1:
						vals[i] = fmt.Sprintf("lvl_%02d", i) // 6..7B
					case 2:
						vals[i] = fmt.Sprintf("svc_us-east_%03d", i) // 15B
					case 3:
						vals[i] = fmt.Sprintf("applè, service_%03d_prod", i) // >16B + UTF-8
					case 4:
						vals[i] = fmt.Sprintf("p%03d_", i) + strings.Repeat("x", 130) // >128B multi-byte uvarint
					}
				}
				for r := range rows {
					if sparsePct < 100 && r >= n && rng.IntN(100) >= sparsePct {
						continue
					}
					v := vals[rng.IntN(n)]
					if r < n {
						v = vals[r]
					}
					c.add(r, v)
				}
				check(fmt.Sprintf("n%d_r%d_s%d", n, rows, sparsePct), &c, rows)
			}
		}
	}

	// 2. Clustered runs (sorted logs).
	{
		var c colBuilder
		vals := []string{"INFO", "WARN", "ERROR", "DEBUG", "TRACE"}
		for r := range 4096 {
			c.add(r, vals[(r/64)%len(vals)])
		}
		check("clustered_4096", &c, 4096)
	}

	// 3. Shared prefix and shared suffix strings (tests hash quality & full-byte compare).
	{
		var c colBuilder
		for r := range 4096 {
			k := r % 32
			v := fmt.Sprintf("prefix_0123456789_mid_%02d_suffix_9876543210", k)
			c.add(r, v)
		}
		check("shared_prefix_suffix", &c, 4096)
	}

	// 4. Boundary rejections.
	// 4a. count < 32
	{
		var c colBuilder
		for r := range 31 {
			c.add(r, "hello_world")
		}
		check("count_31", &c, 31)
	}
	// 4b. count*4 < rows
	{
		var c colBuilder
		for r := 0; r < 400; r += 5 {
			c.add(r, "hello_world")
		}
		check("too_sparse", &c, 400)
	}
	// 4c. maxItems exceeded (256 distinct items in 4096 rows)
	{
		var c colBuilder
		for r := range 4096 {
			c.add(r, fmt.Sprintf("distinct_item_%04d", r%256))
		}
		check("reject_256_items", &c, 4096)
	}
	// 4d. exact 255 items accepted
	{
		var c colBuilder
		for r := range 4096 {
			c.add(r, fmt.Sprintf("distinct_item_%04d", r%255))
		}
		check("accept_255_items", &c, 4096)
	}
	// 4e. maxDictionaryBytes exact boundary and +1
	{
		// 16 items of ~1022 bytes each => 16 * (2 + 1022) = 16384 exact
		var cExact, cOver colBuilder
		for r := range 256 {
			k := r % 16
			vExact := fmt.Sprintf("%02d", k) + strings.Repeat("a", 1020)
			cExact.add(r, vExact)
			vOver := vExact
			if k == 15 {
				vOver += "z"
			}
			cOver.add(r, vOver)
		}
		check("dict_bytes_exact_16k", &cExact, 256)
		check("dict_bytes_over_16k", &cOver, 256)
	}
	// 4f. 2x compression ratio boundary (tiny values like 1 byte each where packed > 50% raw)
	{
		var c colBuilder
		for r := range 1024 {
			c.add(r, string(byte('a'+r%20)))
		}
		check("ratio_boundary_1byte", &c, 1024)
	}
	// 4g. Empty string value edge case
	{
		var c colBuilder
		for r := range 128 {
			if r%2 == 0 {
				c.add(r, "")
			} else {
				c.add(r, "nonempty_val")
			}
		}
		check("empty_string_value", &c, 128)
	}
	// 4h. Multi-byte sparse skips (>128 rows apart)
	{
		var c colBuilder
		for i := range 64 {
			// 64 rows in 250 total: some gaps > 128? Let's make 1 gap of 150, rest dense.
			row := i
			if i >= 32 {
				row = i + 150
			}
			c.add(row, fmt.Sprintf("service_%d", i%3))
		}
		check("multibyte_sparse_skip", &c, 220)
	}
	// 4i. Manual colBuilder with count == rows but last == 0 (defensive dense check)
	{
		var c colBuilder
		for r := range 64 {
			c.add(r, fmt.Sprintf("val_%d", r%4))
		}
		c.last = 0
		check("manual_last_zero", &c, 64)
	}
}

func TestAddFilterValueBytesDifferential(t *testing.T) {
	samples := [][]byte{
		{},
		[]byte("a"),
		[]byte("_"),
		[]byte("INFO"),
		[]byte("applè, service 12"),
		[]byte("foo_bar-baz.qux/123:456"),
		[]byte("日本語テスト 123_αβγ!"),
		{0xff, 0xfe, 'a', 'b', 0x80, '_', '1', 0xc3, 0x28, 'z'},
		{0x00, 0x01, 0x1f, 0x20, 0x2f, 0x30, 0x39, 0x3a, 0x40, 0x41, 0x5a, 0x5b, 0x5f, 0x60, 0x61, 0x7a, 0x7b, 0x7f},
	}
	// Every single ASCII byte individually and paired with letters.
	for b := range 128 {
		samples = append(samples, []byte{byte(b)}, []byte{'a', byte(b), 'z'})
	}
	for _, size := range []int{8, 12, 32, 1020} {
		for idx, s := range samples {
			want := make([]byte, size)
			got := make([]byte, size)
			addFilterValue(want, string(s))
			dictAddFilterValueBytes(got, uint32(8*len(got)), s)
			if !bytes.Equal(got, want) {
				t.Fatalf("size=%d sample=%d (%x): got %x want %x", size, idx, s, got, want)
			}
		}
	}
}

// --- Benchmarks ---

func BenchmarkPackCodes(b *testing.B) {
	rng := rand.New(rand.NewPCG(77, 88))
	for _, rows := range []int{4096, 4093} {
		for width := 1; width <= 8; width++ {
			maxCode := (1 << width) - 1
			codes := make([]byte, rows)
			for i := range codes {
				codes[i] = byte(rng.IntN(maxCode + 1))
			}
			dst := make([]byte, (width*rows+7)/8)
			b.Run(fmt.Sprintf("w%d_r%d", width, rows), func(b *testing.B) {
				b.SetBytes(int64(rows))
				b.ReportAllocs()
				for range b.N {
					clear(dst)
					packCodes(dst, codes, width)
				}
			})
		}
	}
}

func BenchmarkDecodeDictionary(b *testing.B) {
	rng := rand.New(rand.NewPCG(99, 111))
	cases := []struct {
		name string
		n    int
		rows int
	}{
		{"w1_n1_r4096", 1, 4096},
		{"w2_n2_r4096", 2, 4096},
		{"w2_n3_r4096", 3, 4096},
		{"w3_n5_r4096", 5, 4096},
		{"w3_n7_r4096", 7, 4096},
		{"w4_n12_r4096", 12, 4096},
		{"w4_n15_r4096", 15, 4096},
		{"w5_n24_r4096", 24, 4096},
		{"w6_n50_r4096", 50, 4096},
		{"w7_n100_r4096", 100, 4096},
		{"w8_n200_r4096", 200, 4096},
		{"w8_n255_r4096", 255, 4096},
		{"w3_n5_r4093", 5, 4093},
		{"w5_n24_r4093", 24, 4093},
	}
	for _, tc := range cases {
		codes := make([]byte, tc.rows)
		for i := range codes {
			codes[i] = byte(rng.IntN(tc.n + 1))
		}
		raw, col := makeRawDict(tc.n, codes)
		b.Run(tc.name, func(b *testing.B) {
			b.SetBytes(int64(tc.rows))
			b.ReportAllocs()
			for range b.N {
				d, err := decodeDictionary(raw, col, tc.rows)
				if err != nil {
					b.Fatal(err)
				}
				_ = d
			}
		})
	}
}

func makeBenchCol(rng *rand.Rand, rows, n, valLen, sparsePct int, clustered bool) colBuilder {
	vals := make([]string, n)
	pad := strings.Repeat("a", max(0, valLen-6))
	for i := range n {
		vals[i] = fmt.Sprintf("v%04d_%s", i, pad)[:valLen]
	}
	var c colBuilder
	for r := range rows {
		if sparsePct < 100 && rng.IntN(100) >= sparsePct {
			continue
		}
		var idx int
		if clustered {
			idx = (r / max(1, rows/(n*4))) % n
		} else {
			idx = rng.IntN(n)
		}
		c.add(r, vals[idx])
	}
	return c
}

func BenchmarkDictionaryBuild(b *testing.B) {
	rng := rand.New(rand.NewPCG(222, 333))
	type spec struct {
		name      string
		rows      int
		n         int
		valLen    int
		sparsePct int
		clustered bool
		wantHit   bool
	}
	specs := []spec{
		{"Dense_n4_Short6B", 4096, 4, 6, 100, false, true},
		{"Dense_n4_Clustered6B", 4096, 4, 6, 100, true, true},
		{"Dense_n16_Med12B", 4096, 16, 12, 100, false, true},
		{"Dense_n64_Med24B", 4096, 64, 24, 100, false, true},
		{"Dense_n200_Long40B", 4096, 200, 40, 100, false, true},
		{"Sparse70_n8_Short8B", 4096, 8, 8, 70, false, true},
		{"Reject_HighCard512_16B", 4096, 512, 16, 100, false, false},
		{"Reject_Messages_120B", 4096, 1024, 120, 100, false, false},
	}
	for _, sp := range specs {
		c := makeBenchCol(rng, sp.rows, sp.n, sp.valLen, sp.sparsePct, sp.clustered)
		data, _, _, _ := c.dictionary(sp.rows)
		if (data != nil) != sp.wantHit {
			b.Fatalf("%s: unexpected admission got=%v want=%v", sp.name, data != nil, sp.wantHit)
		}
		b.Run(sp.name, func(b *testing.B) {
			b.SetBytes(int64(len(c.data)))
			b.ReportAllocs()
			for range b.N {
				d, f, _, _ := c.dictionary(sp.rows)
				_, _ = d, f
			}
		})
	}
}

func BenchmarkDictionaryParallel(b *testing.B) {
	rng := rand.New(rand.NewPCG(444, 555))
	cBuild := makeBenchCol(rng, 4096, 16, 12, 100, false)
	raw, _, items, dictBytes := cBuild.dictionary(4096)
	col := column{DictItems: items, DictBytes: dictBytes}

	b.Run("Build_n16", func(b *testing.B) {
		b.SetBytes(int64(len(cBuild.data)))
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				d, f, _, _ := cBuild.dictionary(4096)
				_, _ = d, f
			}
		})
	})
	b.Run("Decode_n16", func(b *testing.B) {
		b.SetBytes(4096)
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				d, err := decodeDictionary(raw, col, 4096)
				if err != nil {
					b.Fatal(err)
				}
				_ = d
			}
		})
	})
}

func TestDictionaryGenerationAndLengthBoundaries(t *testing.T) {
	var s dictScratch
	s.gen = 65535
	for i := range s.slots {
		s.slots[i] = dictSlot{meta: 1<<24 | 1}
	}
	if next := s.advance(); next != 1<<24 {
		t.Fatal("incorrect generation after wrap")
	}
	for i, item := range s.slots {
		if item != (dictSlot{}) {
			t.Fatalf("slot %d survived wrap", i)
		}
	}
	for _, size := range []int{maxDictionaryBytes - 2, maxDictionaryBytes - 1, 65536 + 8, 1 << 20} {
		var c colBuilder
		for i := range 64 {
			x := "abcdefgh"
			if i == 45 {
				x = strings.Repeat(x, size/8) + x[:size%8]
			}
			c.add(i, x)
		}
		if _, _, n, _ := c.dictionary(64); n != 0 {
			t.Fatalf("accepted item length %d", size)
		}
	}
}

func FuzzDictionaryEncoding(f *testing.F) {
	f.Add([]byte("one\x00two\x00three"), uint16(1023), byte(1))
	f.Add([]byte("🙂日本/a\nb\x00\x81foo.123"), uint16(4095), byte(5))
	f.Add(bytes.Repeat([]byte{'x'}, 385), uint16(31), byte(0))
	f.Fuzz(func(t *testing.T, data []byte, n uint16, skip byte) {
		if len(data) == 0 || len(data) > 2048 {
			return
		}
		values := bytes.SplitN(data, []byte{0}, 256)
		rows := 32 + int(n)%(maxBlockRows-31)
		if rows*len(data) > 256<<10 {
			return
		}
		var b colBuilder
		for i := range rows {
			if skip > 1 && i%int(skip) == 0 {
				continue
			}
			val := values[(i+int(data[i%len(data)]))%len(values)]
			if len(val) == 0 {
				continue
			}
			b.add(i, string(val))
		}
		want, filter, items, size := legacyDictionary(&b, rows)
		got, bits, nItems, nBytes := b.dictionary(rows)
		if nItems != items || size != nBytes || !bytes.Equal(want, got) || !bytes.Equal(bits, filter) {
			t.Fatal("dictionary differs from scalar encoding")
		}
		if items == 0 {
			return
		}
		c := column{DictItems: items, DictBytes: size}
		check := func(buf []byte) {
			x, e := decodeDictionary(buf, c, rows)
			y, w := legacyDecodeDictionary(buf, c, rows)
			if (e == nil) != (w == nil) || e == nil && !bytes.Equal(x.values.codes, y.values.codes) {
				t.Fatalf("decoders disagree: %v / %v", e, w)
			}
		}
		check(got)
		got[int(n)%len(got)] ^= skip | 1
		check(got)
	})
}
