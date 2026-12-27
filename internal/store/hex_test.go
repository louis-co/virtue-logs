package store

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
)

func buildHexCol(vals []string) colBuilder {
	var c colBuilder
	for i, v := range vals {
		c.add(i, v)
	}
	return c
}

func formatUUIDBytes(b []byte, upper bool) string {
	var out [36]byte
	lut := &hexEncLower
	if upper {
		lut = &hexEncUpper
	}
	out[8], out[13], out[18], out[23] = '-', '-', '-', '-'
	for i, off := range uuidByteOff {
		pair := lut[b[i]]
		out[off] = pair[0]
		out[off+1] = pair[1]
	}
	return string(out[:])
}

func formatHexBytes(b []byte, upper bool) string {
	s := hex.EncodeToString(b)
	if upper {
		return strings.ToUpper(s)
	}
	return s
}

func assertHexRoundTrip(t *testing.T, want []string) []byte {
	t.Helper()
	c := buildHexCol(want)
	origData := append([]byte(nil), c.data...)
	origCount, origLast, origVaried, origConst := c.count, c.last, c.varied, c.constant

	raw := c.hexValues(len(want))
	if raw == nil {
		t.Fatalf("hexValues returned nil for %d rows of len %d (sample %q)", len(want), len(want[0]), want[0])
	}
	if !bytes.Equal(c.data, origData) || c.count != origCount || c.last != origLast || c.varied != origVaried || c.constant != origConst {
		t.Fatal("hexValues mutated colBuilder")
	}
	if len(raw) >= len(c.data) {
		t.Fatalf("hexValues did not shrink column: encoded=%d rawBuilder=%d", len(raw), len(c.data))
	}

	col, err := decodeHexValues(raw, len(want))
	requireOK(t, err)
	if len(col.values.raw) != len(want) {
		t.Fatalf("decoded rows=%d want=%d", len(col.values.raw), len(want))
	}
	for i, w := range want {
		if got := col.values.At(i); got != w {
			t.Fatalf("row %d: got %q want %q", i, got, w)
		}
	}
	wantSize := int64(len(want)*len(want[0]) + 16*len(want))
	if col.size != wantSize {
		t.Fatalf("columnData.size=%d want=%d", col.size, wantSize)
	}

	// Verify outer zstd roundtrip compatibility (decompressor uses WithDecodeAllCapLimit).
	if len(raw) >= 64 {
		packed := compressor.EncodeAll(raw, nil)
		unpacked, err := decompressor.DecodeAll(packed, make([]byte, 0, len(raw)))
		requireOK(t, err)
		if !bytes.Equal(unpacked, raw) {
			t.Fatal("zstd roundtrip mismatch")
		}
	}
	return raw
}

func TestHexRoundTripPatterns(t *testing.T) {
	const rows = 4096

	t.Run("random_hex32_lower", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(1, 2))
		want := make([]string, rows)
		var b [16]byte
		for i := range want {
			binary.BigEndian.PutUint64(b[0:8], rng.Uint64())
			binary.BigEndian.PutUint64(b[8:16], rng.Uint64())
			want[i] = formatHexBytes(b[:], false)
		}
		raw := assertHexRoundTrip(t, want)
		if raw[0]&hexFlagRawAll == 0 {
			t.Fatalf("expected raw-all fast path, header=0x%02x", raw[0])
		}
		bpr := float64(len(raw)) / rows
		if bpr > 16.01 {
			t.Fatalf("bytes/row=%.3f want<=16.01", bpr)
		}
	})

	t.Run("random_uuid36_lower_and_upper", func(t *testing.T) {
		for _, upper := range []bool{false, true} {
			rng := rand.New(rand.NewPCG(3, 4))
			want := make([]string, rows)
			var b [16]byte
			for i := range want {
				binary.BigEndian.PutUint64(b[0:8], rng.Uint64())
				binary.BigEndian.PutUint64(b[8:16], rng.Uint64())
				b[6] = (b[6] & 0x0f) | 0x40
				b[8] = (b[8] & 0x3f) | 0x80
				want[i] = formatUUIDBytes(b[:], upper)
			}
			raw := assertHexRoundTrip(t, want)
			if raw[0]&hexFlagUUID == 0 || raw[0]&hexFlagRawAll == 0 {
				t.Fatalf("expected uuid raw-all fast path, header=0x%02x", raw[0])
			}
			if (raw[0]&hexFlagUpper != 0) != upper {
				t.Fatalf("upper flag mismatch")
			}
			if bpr := float64(len(raw)) / rows; bpr > 16.01 {
				t.Fatalf("bytes/row=%.3f want<=16.01", bpr)
			}
		}
	})

	t.Run("rand_hi_mono_lo_stride1", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(10, 11))
		want := make([]string, rows)
		var b [16]byte
		base := uint64(0x123456789abc0000)
		for i := range want {
			binary.BigEndian.PutUint64(b[0:8], rng.Uint64())
			binary.BigEndian.PutUint64(b[8:16], base+uint64(i))
			want[i] = formatHexBytes(b[:], false)
		}
		raw := assertHexRoundTrip(t, want)
		if bpr := float64(len(raw)) / rows; bpr > 8.05 {
			t.Fatalf("bytes/row=%.3f want<=8.05", bpr)
		}
	})

	t.Run("mono_hi_stride1_rand_lo", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(12, 13))
		want := make([]string, rows)
		var b [16]byte
		base := uint64(0x0000abcd00001000)
		for i := range want {
			binary.BigEndian.PutUint64(b[0:8], base+uint64(i))
			binary.BigEndian.PutUint64(b[8:16], rng.Uint64())
			want[i] = formatHexBytes(b[:], false)
		}
		raw := assertHexRoundTrip(t, want)
		if bpr := float64(len(raw)) / rows; bpr > 8.05 {
			t.Fatalf("bytes/row=%.3f want<=8.05", bpr)
		}
	})

	t.Run("rand_hi_mono_lo_all_8bytes_vary_large_stride", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(14, 15))
		want := make([]string, rows)
		var b [16]byte
		const stride = uint64(0x0102030405060708)
		cur := uint64(0xfffffffffffffe00)
		for i := range want {
			binary.BigEndian.PutUint64(b[0:8], rng.Uint64())
			binary.BigEndian.PutUint64(b[8:16], cur)
			cur += stride
			want[i] = formatHexBytes(b[:], false)
		}
		raw := assertHexRoundTrip(t, want)
		if bpr := float64(len(raw)) / rows; bpr > 8.05 {
			t.Fatalf("bytes/row=%.3f want<=8.05", bpr)
		}
	})

	t.Run("mono_hi_all_8bytes_vary_rand_lo", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(16, 17))
		want := make([]string, rows)
		var b [16]byte
		cur := uint64(0xfffffffffffffe00)
		for i := range want {
			binary.BigEndian.PutUint64(b[0:8], cur)
			binary.BigEndian.PutUint64(b[8:16], rng.Uint64())
			cur += 1
			want[i] = formatHexBytes(b[:], true)
		}
		raw := assertHexRoundTrip(t, want)
		if bpr := float64(len(raw)) / rows; bpr > 8.05 {
			t.Fatalf("bytes/row=%.3f want<=8.05", bpr)
		}
	})

	t.Run("rand_hi_mono_lo_variable_delta", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(18, 19))
		want := make([]string, rows)
		var b [16]byte
		cur := uint64(1_700_000_000_000)
		for i := range want {
			binary.BigEndian.PutUint64(b[0:8], rng.Uint64())
			binary.BigEndian.PutUint64(b[8:16], cur)
			cur += uint64(rng.IntN(4))
			want[i] = formatHexBytes(b[:], false)
		}
		raw := assertHexRoundTrip(t, want)
		if bpr := float64(len(raw)) / rows; bpr > 8.30 {
			t.Fatalf("bytes/row=%.3f want<=8.30", bpr)
		}
	})

	t.Run("rand_hi_mono_lo_delta_uvarint_with_jumps", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(20, 21))
		want := make([]string, rows)
		var b [16]byte
		cur := uint64(0x0011223344556677)
		for i := range want {
			binary.BigEndian.PutUint64(b[0:8], rng.Uint64())
			binary.BigEndian.PutUint64(b[8:16], cur)
			if i%500 == 250 {
				cur += 1_000_000_000
			} else {
				cur += 1
			}
			want[i] = formatHexBytes(b[:], false)
		}
		raw := assertHexRoundTrip(t, want)
		if bpr := float64(len(raw)) / rows; bpr > 9.05 {
			t.Fatalf("bytes/row=%.3f want<=9.05", bpr)
		}
		packed := compressor.EncodeAll(raw, nil)
		if pbpr := float64(len(packed)) / rows; pbpr > 8.35 {
			t.Fatalf("zstd bytes/row=%.3f want<=8.35", pbpr)
		}
	})

	t.Run("fixed_hi_rand_lo_and_rand_hi_fixed_lo", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(22, 23))
		for _, fixedHi := range []bool{true, false} {
			want := make([]string, rows)
			var b [16]byte
			const fixed = uint64(0xdeadbeefcafebabe)
			for i := range want {
				if fixedHi {
					binary.BigEndian.PutUint64(b[0:8], fixed)
					binary.BigEndian.PutUint64(b[8:16], rng.Uint64())
				} else {
					binary.BigEndian.PutUint64(b[0:8], rng.Uint64())
					binary.BigEndian.PutUint64(b[8:16], fixed)
				}
				want[i] = formatHexBytes(b[:], false)
			}
			raw := assertHexRoundTrip(t, want)
			if bpr := float64(len(raw)) / rows; bpr > 8.02 {
				t.Fatalf("fixedHi=%v bytes/row=%.3f want<=8.02", fixedHi, bpr)
			}
		}
	})

	t.Run("monotonic_128bit_carry_across_64bit", func(t *testing.T) {
		want := make([]string, rows)
		var b [16]byte
		hi := uint64(0x0000000000000000)
		lo := uint64(0xfffffffffffffc00)
		for i := range want {
			binary.BigEndian.PutUint64(b[0:8], hi)
			binary.BigEndian.PutUint64(b[8:16], lo)
			want[i] = formatHexBytes(b[:], false)
			lo++
			if lo == 0 {
				hi++
			}
		}
		raw := assertHexRoundTrip(t, want)
		if bpr := float64(len(raw)) / rows; bpr > 0.30 {
			t.Fatalf("bytes/row=%.3f want<=0.30", bpr)
		}
	})

	t.Run("uuidv7_and_ulid_like", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(30, 31))
		// UUIDv7: 48-bit ms timestamp + 80-bit random (with version 7 & variant bits).
		want := make([]string, rows)
		ts := uint64(1_766_680_000_000)
		var b [16]byte
		for i := range want {
			b[0] = byte(ts >> 40)
			b[1] = byte(ts >> 32)
			b[2] = byte(ts >> 24)
			b[3] = byte(ts >> 16)
			b[4] = byte(ts >> 8)
			b[5] = byte(ts)
			binary.BigEndian.PutUint64(b[8:16], rng.Uint64())
			b[6] = 0x70 | byte(rng.IntN(16))
			b[7] = byte(rng.IntN(256))
			b[8] = (b[8] & 0x3f) | 0x80
			want[i] = formatUUIDBytes(b[:], false)
			ts += uint64(rng.IntN(3))
		}
		raw := assertHexRoundTrip(t, want)
		if bpr := float64(len(raw)) / rows; bpr > 10.6 {
			t.Fatalf("uuidv7 bytes/row=%.3f want<=10.6", bpr)
		}

		// Monotonic ULID-like 32-char hex: 48-bit ms timestamp + monotonic 80-bit suffix.
		ts = uint64(1_766_680_000_000)
		seq := uint64(0x1122334455660000)
		for i := range want {
			b[0] = byte(ts >> 40)
			b[1] = byte(ts >> 32)
			b[2] = byte(ts >> 24)
			b[3] = byte(ts >> 16)
			b[4] = byte(ts >> 8)
			b[5] = byte(ts)
			b[6] = 0xab
			b[7] = 0xcd
			binary.BigEndian.PutUint64(b[8:16], seq)
			want[i] = formatHexBytes(b[:], false)
			if i%16 == 15 {
				ts++
			}
			seq++
		}
		raw = assertHexRoundTrip(t, want)
		if bpr := float64(len(raw)) / rows; bpr > 0.30 {
			t.Fatalf("ulid-monotonic bytes/row=%.3f want<=0.30", bpr)
		}
	})

	t.Run("objectid_24hex", func(t *testing.T) {
		want := make([]string, rows)
		var b [12]byte
		ts := uint32(0x694d0000)
		copy(b[4:9], []byte{0xde, 0xad, 0xbe, 0xef, 0x42})
		cnt := uint32(0x102030)
		for i := range want {
			binary.BigEndian.PutUint32(b[0:4], ts)
			b[9] = byte(cnt >> 16)
			b[10] = byte(cnt >> 8)
			b[11] = byte(cnt)
			want[i] = formatHexBytes(b[:], false)
			if i%64 == 63 {
				ts++
			}
			cnt++
		}
		raw := assertHexRoundTrip(t, want)
		if bpr := float64(len(raw)) / rows; bpr > 0.30 {
			t.Fatalf("objectid bytes/row=%.3f want<=0.30", bpr)
		}
	})

	t.Run("unordered_narrow_range_and_jittery_zigzag", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(40, 41))
		// Out-of-order narrow range in low 64 bits (exercises rangeBP).
		want := make([]string, rows)
		var b [16]byte
		for i := range want {
			binary.BigEndian.PutUint64(b[0:8], rng.Uint64())
			binary.BigEndian.PutUint64(b[8:16], 0x5500000000000000+uint64(rng.IntN(2048)))
			want[i] = formatHexBytes(b[:], false)
		}
		raw := assertHexRoundTrip(t, want)
		if bpr := float64(len(raw)) / rows; bpr > 9.50 {
			t.Fatalf("rangeBP bytes/row=%.3f want<=9.50", bpr)
		}

		// Jittery timestamps (+/- 15 around monotonic trend, exercises deltaZZ).
		base := uint64(0x0000018000001000)
		for i := range want {
			binary.BigEndian.PutUint64(b[0:8], rng.Uint64())
			jitter := int64(rng.IntN(31)) - 15
			binary.BigEndian.PutUint64(b[8:16], uint64(int64(base)+int64(i*4)+jitter))
			want[i] = formatHexBytes(b[:], false)
		}
		raw = assertHexRoundTrip(t, want)
		if bpr := float64(len(raw)) / rows; bpr > 9.10 {
			t.Fatalf("deltaZZ bytes/row=%.3f want<=9.10", bpr)
		}
	})

	t.Run("little_endian_and_decreasing_counters", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(50, 51))
		want := make([]string, rows)
		var b [16]byte
		// Little-endian +1 counter in low 8 bytes + random high 8 bytes.
		cur := uint64(0x0000000011223344)
		for i := range want {
			binary.BigEndian.PutUint64(b[0:8], rng.Uint64())
			binary.LittleEndian.PutUint64(b[8:16], cur)
			cur++
			want[i] = formatHexBytes(b[:], false)
		}
		raw := assertHexRoundTrip(t, want)
		if bpr := float64(len(raw)) / rows; bpr > 8.05 {
			t.Fatalf("LE stride bytes/row=%.3f want<=8.05", bpr)
		}

		// Decreasing big-endian counter (-1/row).
		cur = uint64(0x9988776655443322)
		for i := range want {
			binary.BigEndian.PutUint64(b[0:8], cur)
			binary.BigEndian.PutUint64(b[8:16], rng.Uint64())
			cur--
			want[i] = formatHexBytes(b[:], false)
		}
		raw = assertHexRoundTrip(t, want)
		if bpr := float64(len(raw)) / rows; bpr > 8.05 {
			t.Fatalf("decreasing stride bytes/row=%.3f want<=8.05", bpr)
		}
	})

	t.Run("leading_zeros_all_digits_and_late_alpha", func(t *testing.T) {
		// All digits with leading zeros (lossless!).
		want := make([]string, 256)
		for i := range want {
			want[i] = fmt.Sprintf("%016d", i)
		}
		assertHexRoundTrip(t, want)

		// Almost all digits, uppercase hex letter only on the very last row.
		want[len(want)-1] = "00000000000000AF"
		raw := assertHexRoundTrip(t, want)
		if raw[0]&hexFlagUpper == 0 {
			t.Fatal("expected uppercase flag when last row has uppercase hex")
		}
	})

	t.Run("constant_column_direct_call", func(t *testing.T) {
		want := make([]string, 64)
		for i := range want {
			want[i] = "0123456789abcdef0123456789abcdef"
		}
		raw := assertHexRoundTrip(t, want)
		if len(raw) > 32 {
			t.Fatalf("expected tiny constant encoding, got %d bytes", len(raw))
		}
	})

	t.Run("all_supported_widths", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(60, 61))
		for _, byteLen := range []int{4, 6, 8, 12, 16, 18, 20, 32, 64, 128, 255} {
			const n = 32
			want := make([]string, n)
			buf := make([]byte, byteLen)
			for i := range want {
				for j := range buf {
					buf[j] = byte(rng.Uint32())
				}
				// Make byte 0 constant to test mixed const+raw at every width including 255.
				buf[0] = 0x5a
				want[i] = formatHexBytes(buf, byteLen%2 == 1)
			}
			assertHexRoundTrip(t, want)
		}
	})

	t.Run("plain_36_char_hex_no_hyphens", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(70, 71))
		want := make([]string, 64)
		var b [18]byte
		for i := range want {
			for j := range b {
				b[j] = byte(rng.Uint32())
			}
			want[i] = formatHexBytes(b[:], false)
		}
		raw := assertHexRoundTrip(t, want)
		if raw[0]&hexFlagUUID != 0 {
			t.Fatal("36-char plain hex misclassified as UUID")
		}
	})

	t.Run("scattered_common_bytes", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(80, 81))
		want := make([]string, 512)
		var b [16]byte
		for i := range want {
			for j := range b {
				b[j] = byte(rng.Uint32())
			}
			b[0], b[1], b[5], b[10], b[15] = 0xaa, 0xbb, 0xcc, 0xdd, 0xee
			want[i] = formatHexBytes(b[:], false)
		}
		raw := assertHexRoundTrip(t, want)
		if bpr := float64(len(raw)) / 512; bpr > 11.2 {
			t.Fatalf("scattered common bytes/row=%.3f want<=11.2", bpr)
		}
	})

	t.Run("8byte_split_prefix_and_suffix", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(90, 91))
		// 16-char hex: 4-byte monotonic prefix + 4-byte random suffix.
		want := make([]string, rows)
		var b [8]byte
		for i := range want {
			binary.BigEndian.PutUint32(b[0:4], 0x10203040+uint32(i)*0x01010101)
			binary.BigEndian.PutUint32(b[4:8], rng.Uint32())
			want[i] = formatHexBytes(b[:], false)
		}
		raw := assertHexRoundTrip(t, want)
		if bpr := float64(len(raw)) / rows; bpr > 4.05 {
			t.Fatalf("8B split prefix bytes/row=%.3f want<=4.05", bpr)
		}

		// 16-char hex: 4-byte random prefix + 4-byte monotonic suffix.
		for i := range want {
			binary.BigEndian.PutUint32(b[0:4], rng.Uint32())
			binary.BigEndian.PutUint32(b[4:8], 0x10203040+uint32(i)*0x01010101)
			want[i] = formatHexBytes(b[:], false)
		}
		raw = assertHexRoundTrip(t, want)
		if bpr := float64(len(raw)) / rows; bpr > 4.05 {
			t.Fatalf("8B split suffix bytes/row=%.3f want<=4.05", bpr)
		}
	})
}

func TestHexRejectsIneligible(t *testing.T) {
	// Sparse column.
	var sparse colBuilder
	for i := 0; i < 64; i += 2 {
		sparse.add(i, fmt.Sprintf("%032x", i))
	}
	if sparse.hexValues(64) != nil {
		t.Fatal("accepted sparse column")
	}

	// Too few rows.
	for _, n := range []int{0, 1, 15} {
		vals := make([]string, n)
		for i := range vals {
			vals[i] = fmt.Sprintf("%032x", i)
		}
		c := buildHexCol(vals)
		if c.hexValues(n) != nil {
			t.Fatalf("accepted %d rows", n)
		}
	}

	// Mixed case within a row or across rows.
	cases := map[string][]string{
		"mixed_case_in_row": func() []string {
			s := make([]string, 32)
			for i := range s {
				s[i] = fmt.Sprintf("%031xA", i)
			}
			s[0] = "000000000000000000000000000000aA"
			return s
		}(),
		"mixed_case_across_rows_middle": func() []string {
			s := make([]string, 32)
			for i := range s {
				s[i] = fmt.Sprintf("abcd%028x", i)
			}
			s[17] = "ABCD0000000000000000000000000011"
			return s
		}(),
		"mixed_case_digits_then_both": func() []string {
			s := make([]string, 32)
			for i := range s {
				s[i] = fmt.Sprintf("%016d", i)
			}
			s[10] = "000000000000000a"
			s[20] = "000000000000000A"
			return s
		}(),
		"non_hex_char": func() []string {
			s := make([]string, 32)
			for i := range s {
				s[i] = fmt.Sprintf("%032x", i)
			}
			s[19] = "0000000000000000000000000000000g"
			return s
		}(),
		"odd_length": func() []string {
			s := make([]string, 32)
			for i := range s {
				s[i] = fmt.Sprintf("%015x", i)
			}
			return s
		}(),
		"too_short_6": func() []string {
			s := make([]string, 32)
			for i := range s {
				s[i] = fmt.Sprintf("%06x", i)
			}
			return s
		}(),
		"too_long_512": func() []string {
			s := make([]string, 32)
			for i := range s {
				s[i] = strings.Repeat("a", 510) + fmt.Sprintf("%02x", i)
			}
			return s
		}(),
		"variable_len_same_total_bytes": func() []string {
			s := make([]string, 32)
			for i := range s {
				if i == 10 {
					s[i] = strings.Repeat("a", 30)
				} else if i == 11 {
					s[i] = strings.Repeat("b", 34)
				} else {
					s[i] = fmt.Sprintf("%032x", i)
				}
			}
			return s
		}(),
		"mixed_uuid_and_plain36": func() []string {
			s := make([]string, 32)
			for i := range s {
				s[i] = fmt.Sprintf("%08x-1234-5678-9abc-def012345678", i)
			}
			s[15] = "0123456789abcdef0123456789abcdef0123"
			return s
		}(),
		"mixed_plain36_and_uuid": func() []string {
			s := make([]string, 32)
			for i := range s {
				s[i] = fmt.Sprintf("%036x", i)
			}
			s[15] = "01234567-1234-5678-9abc-def012345678"
			return s
		}(),
		"bad_uuid_hyphen_pos": func() []string {
			s := make([]string, 32)
			for i := range s {
				s[i] = fmt.Sprintf("%07x-12345-5678-9abc-def012345678", i)
			}
			return s
		}(),
		"0x_prefixed": func() []string {
			s := make([]string, 32)
			for i := range s {
				s[i] = fmt.Sprintf("0x%014x", i)
			}
			return s
		}(),
	}

	for name, vals := range cases {
		t.Run(name, func(t *testing.T) {
			c := buildHexCol(vals)
			if raw := c.hexValues(len(vals)); raw != nil {
				t.Fatalf("expected nil, got %d bytes", len(raw))
			}
		})
	}
}

func TestHexDecodeInvalidAndEdgeCases(t *testing.T) {
	// Valid rows=1 cases for rawAll, const, raw, stride, rangeBP.
	t.Run("rows1_valid_modes", func(t *testing.T) {
		rawAll := []byte{hexFormatVersion | hexFlagRawAll, 4, 0xde, 0xad, 0xbe, 0xef}
		col, err := decodeHexValues(rawAll, 1)
		requireOK(t, err)
		if col.values.At(0) != "deadbeef" {
			t.Fatalf("got %q", col.values.At(0))
		}

		constSeg := []byte{hexFormatVersion | hexFlagUpper, 4, 1, hexSegConst, 4, 0x01, 0x23, 0xab, 0xcd}
		col, err = decodeHexValues(constSeg, 1)
		requireOK(t, err)
		if col.values.At(0) != "0123ABCD" {
			t.Fatalf("got %q", col.values.At(0))
		}

		strideSeg := []byte{hexFormatVersion, 4, 1, hexSegStride, 4, 0xef, 0xbe, 0xad, 0xde, 1, 0, 0, 0}
		col, err = decodeHexValues(strideSeg, 1)
		requireOK(t, err)
		if col.values.At(0) != "deadbeef" {
			t.Fatalf("got %q", col.values.At(0))
		}

		rangeSeg := []byte{hexFormatVersion, 4, 1, hexSegRangeBP, 4, 0x00, 0x00, 0x00, 0x01, 4, 0x05}
		col, err = decodeHexValues(rangeSeg, 1)
		requireOK(t, err)
		if col.values.At(0) != "01000005" {
			t.Fatalf("got %q", col.values.At(0))
		}
	})

	badInputs := []struct {
		name string
		raw  []byte
		rows int
	}{
		{"rows_zero", []byte{hexFormatVersion | hexFlagRawAll, 4}, 0},
		{"rows_neg", []byte{hexFormatVersion | hexFlagRawAll, 4}, -1},
		{"rows_too_large", []byte{hexFormatVersion | hexFlagRawAll, 4}, maxBlockRows + 1},
		{"empty", nil, 1},
		{"one_byte", []byte{hexFormatVersion}, 1},
		{"bad_version_0", []byte{0 | hexFlagRawAll, 4, 0, 0, 0, 0}, 1},
		{"bad_version_2", []byte{2 | hexFlagRawAll, 4, 0, 0, 0, 0}, 1},
		{"reserved_header_bit", []byte{hexFormatVersion | hexFlagReserved | hexFlagRawAll, 4, 0, 0, 0, 0}, 1},
		{"byteLen_too_small", []byte{hexFormatVersion | hexFlagRawAll, 3, 0, 0, 0}, 1},
		{"uuid_wrong_byteLen", []byte{hexFormatVersion | hexFlagUUID | hexFlagRawAll, 8, 0, 0, 0, 0, 0, 0, 0, 0}, 1},
		{"rawAll_truncated", []byte{hexFormatVersion | hexFlagRawAll, 4, 1, 2, 3}, 1},
		{"rawAll_trailing", []byte{hexFormatVersion | hexFlagRawAll, 4, 1, 2, 3, 4, 5}, 1},
		{"seg_missing_count", []byte{hexFormatVersion, 4}, 1},
		{"seg_count_zero", []byte{hexFormatVersion, 4, 0}, 1},
		{"seg_count_exceeds_byteLen", []byte{hexFormatVersion, 4, 5}, 1},
		{"seg_reserved_tag_bits", []byte{hexFormatVersion, 4, 1, 0x10 | hexSegConst, 4, 0, 0, 0, 0}, 1},
		{"seg_unknown_kind_7", []byte{hexFormatVersion, 4, 1, 7, 4, 0, 0, 0, 0}, 1},
		{"seg_const_le_set", []byte{hexFormatVersion, 4, 1, hexSegConst | hexSegFlagLE, 4, 0, 0, 0, 0}, 1},
		{"seg_raw_le_set", []byte{hexFormatVersion, 4, 1, hexSegRaw | hexSegFlagLE, 4, 0, 0, 0, 0}, 1},
		{"seg_len_zero", []byte{hexFormatVersion, 4, 1, hexSegConst, 0}, 1},
		{"seg_undercover", []byte{hexFormatVersion, 4, 1, hexSegConst, 3, 1, 2, 3}, 1},
		{"seg_overcover", []byte{hexFormatVersion, 4, 2, hexSegConst, 3, 1, 2, 3, hexSegConst, 2, 4, 5}, 1},
		{"seg_trailing_byte", []byte{hexFormatVersion, 4, 1, hexSegConst, 4, 1, 2, 3, 4, 0}, 1},
		{"seg_stride_len_9", []byte{hexFormatVersion, 16, 1, hexSegStride, 9}, 2},
		{"deltaBP_rows1", []byte{hexFormatVersion, 4, 1, hexSegDeltaBP, 4, 0, 0, 0, 0, 0, 0, 0, 0, 1}, 1},
		{"deltaBP_width_zero", []byte{hexFormatVersion, 4, 1, hexSegDeltaBP, 4, 0, 0, 0, 0, 0, 0, 0, 0, 0}, 2},
		{"deltaBP_width_full", []byte{hexFormatVersion, 4, 1, hexSegDeltaBP, 4, 0, 0, 0, 0, 0, 0, 0, 0, 32, 0, 0, 0, 0}, 2},
		{"deltaBP_nonzero_pad", []byte{hexFormatVersion, 4, 1, hexSegDeltaBP, 4, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0x02}, 2},
		{"rangeBP_width_zero", []byte{hexFormatVersion, 4, 1, hexSegRangeBP, 4, 0, 0, 0, 0, 0}, 2},
		{"rangeBP_nonzero_pad", []byte{hexFormatVersion, 4, 1, hexSegRangeBP, 4, 0, 0, 0, 0, 1, 0x04}, 2},
		{"rangeBP_overflow_mask", []byte{hexFormatVersion, 4, 1, hexSegRangeBP, 4, 0xff, 0xff, 0xff, 0xff, 1, 0x01}, 1},
		{"deltaUV_rows1", []byte{hexFormatVersion, 4, 1, hexSegDeltaUV, 4, 0, 0, 0, 0, 0}, 1},
		{"deltaUV_overlong_len", []byte{hexFormatVersion, 4, 1, hexSegDeltaUV, 4, 0, 0, 0, 0, 0x81, 0x00, 1}, 2},
		{"deltaUV_overlong_delta", []byte{hexFormatVersion, 4, 1, hexSegDeltaUV, 4, 0, 0, 0, 0, 2, 0x80, 0x00}, 2},
		{"deltaUV_exceeds_mask", []byte{hexFormatVersion, 4, 1, hexSegDeltaUV, 4, 0, 0, 0, 0, 5, 0x80, 0x80, 0x80, 0x80, 0x10}, 2},
		{"deltaUV_trailing_inside", []byte{hexFormatVersion, 4, 1, hexSegDeltaUV, 4, 0, 0, 0, 0, 2, 1, 1}, 2},
		{"deltaZZ_overlong_delta", []byte{hexFormatVersion, 4, 1, hexSegDeltaZZ, 4, 0, 0, 0, 0, 2, 0x80, 0x00}, 2},
		{"deltaZZ_exceeds_mask", []byte{hexFormatVersion, 4, 1, hexSegDeltaZZ, 4, 0, 0, 0, 0, 5, 0x80, 0x80, 0x80, 0x80, 0x10}, 2},
	}

	for _, tc := range badInputs {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := decodeHexValues(tc.raw, tc.rows); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}

	// Deterministic corruption sweep: truncate or bit-flip every byte of valid encodings.
	t.Run("corruption_sweep", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(777, 888))
		const n = 32
		samples := [][]string{
			// rawAll
			func() []string {
				out := make([]string, n)
				var b [16]byte
				for i := range out {
					binary.BigEndian.PutUint64(b[0:8], rng.Uint64())
					binary.BigEndian.PutUint64(b[8:16], rng.Uint64())
					out[i] = formatUUIDBytes(b[:], false)
				}
				return out
			}(),
			// const + stride + raw
			func() []string {
				out := make([]string, n)
				var b [16]byte
				for i := range out {
					binary.BigEndian.PutUint64(b[0:8], 0x1020304000000000+uint64(i))
					binary.BigEndian.PutUint64(b[8:16], rng.Uint64())
					out[i] = formatHexBytes(b[:], true)
				}
				return out
			}(),
			// deltaBP + deltaUV + deltaZZ + rangeBP
			func() []string {
				out := make([]string, n)
				var b [16]byte
				cur := uint64(1000)
				for i := range out {
					binary.BigEndian.PutUint64(b[0:8], 0x55000000+uint64(rng.IntN(64)))
					binary.BigEndian.PutUint64(b[8:16], cur)
					if i == 15 {
						cur += 1_000_000
					} else {
						cur += uint64(rng.IntN(3))
					}
					out[i] = formatHexBytes(b[:], false)
				}
				return out
			}(),
		}
		for si, vals := range samples {
			c := buildHexCol(vals)
			encoded := c.hexValues(n)
			if encoded == nil {
				t.Fatalf("sample %d returned nil", si)
			}
			// Every truncation must fail cleanly.
			for cut := 0; cut < len(encoded); cut++ {
				if _, err := decodeHexValues(encoded[:cut], n); err == nil {
					t.Fatalf("sample %d truncation at %d accepted", si, cut)
				}
			}
			// Appending a trailing byte must fail cleanly.
			withTrail := append(append([]byte(nil), encoded...), 0)
			if _, err := decodeHexValues(withTrail, n); err == nil {
				t.Fatalf("sample %d trailing byte accepted", si)
			}
			// Flipping any byte must never panic and any accepted decode must stay canonical.
			mut := make([]byte, len(encoded))
			for pos := range encoded {
				copy(mut, encoded)
				mut[pos] ^= 0xff
				col, err := decodeHexValues(mut, n)
				if err != nil {
					continue
				}
				if len(col.values.raw) != n {
					t.Fatalf("sample %d pos %d bad row count", si, pos)
				}
			}
		}
	})
}

func FuzzDecodeHexValues(f *testing.F) {
	// Seed with real encodings covering every segment kind.
	rng := rand.New(rand.NewPCG(99, 100))
	addSeed := func(vals []string) {
		c := buildHexCol(vals)
		if raw := c.hexValues(len(vals)); raw != nil {
			f.Add(raw, uint16(len(vals)))
		}
	}
	const n = 32
	randHex := make([]string, n)
	randUUID := make([]string, n)
	strideHex := make([]string, n)
	deltaBPHex := make([]string, n)
	deltaUVHex := make([]string, n)
	deltaZZHex := make([]string, n)
	rangeBPHex := make([]string, n)
	constHex := make([]string, n)

	var b [16]byte
	curUV, curZZ := uint64(1000), uint64(1000)
	for i := range n {
		binary.BigEndian.PutUint64(b[0:8], rng.Uint64())
		binary.BigEndian.PutUint64(b[8:16], rng.Uint64())
		randHex[i] = formatHexBytes(b[:], false)
		randUUID[i] = formatUUIDBytes(b[:], true)

		binary.BigEndian.PutUint64(b[8:16], 0x1000+uint64(i))
		strideHex[i] = formatHexBytes(b[:], false)

		binary.BigEndian.PutUint64(b[8:16], 0x1000+uint64(i*2+i%2))
		deltaBPHex[i] = formatHexBytes(b[:], false)

		if i == 15 {
			curUV += 1_000_000
		} else {
			curUV++
		}
		binary.BigEndian.PutUint64(b[8:16], curUV)
		deltaUVHex[i] = formatHexBytes(b[:], false)

		if i%2 == 0 {
			curZZ += 5
		} else {
			curZZ -= 3
		}
		binary.BigEndian.PutUint64(b[8:16], curZZ)
		deltaZZHex[i] = formatHexBytes(b[:], false)

		binary.BigEndian.PutUint64(b[8:16], 0x55000000+uint64(rng.IntN(64)))
		rangeBPHex[i] = formatHexBytes(b[:], false)

		constHex[i] = "0123456789abcdef0123456789abcdef"
	}
	addSeed(randHex)
	addSeed(randUUID)
	addSeed(strideHex)
	addSeed(deltaBPHex)
	addSeed(deltaUVHex)
	addSeed(deltaZZHex)
	addSeed(rangeBPHex)
	addSeed(constHex)
	f.Add([]byte{hexFormatVersion | hexFlagRawAll, 4, 0, 1, 2, 3}, uint16(1))
	f.Add([]byte{hexFormatVersion, 4, 1, hexSegConst, 4, 0xff, 0x00, 0xaa, 0x55}, uint16(2))

	f.Fuzz(func(t *testing.T, raw []byte, rowsU16 uint16) {
		rows := int(rowsU16)
		col, err := decodeHexValues(raw, rows)
		if err != nil {
			return
		}
		if len(col.values.raw) != rows {
			t.Fatalf("rows mismatch: got %d want %d", len(col.values.raw), rows)
		}
		wantLen := len(col.values.At(0))
		isUUID := raw[0]&hexFlagUUID != 0
		upper := raw[0]&hexFlagUpper != 0
		var probe [maxHexBytes]byte
		for i := range rows {
			s := col.values.At(i)
			if len(s) != wantLen {
				t.Fatalf("row %d len=%d want=%d", i, len(s), wantLen)
			}
			var flags byte
			if isUUID {
				flags = decodeUUIDRow(probe[:16], []byte(s))
			} else {
				flags = decodeHexRow(probe[:wantLen/2], []byte(s))
			}
			if flags&hexLutInvalid != 0 {
				t.Fatalf("row %d invalid hex %q", i, s)
			}
			if upper && flags&hexLutLower != 0 {
				t.Fatalf("row %d lowercase in upper column: %q", i, s)
			}
			if !upper && flags&hexLutUpper != 0 {
				t.Fatalf("row %d uppercase in lower column: %q", i, s)
			}
		}
		if rows >= minHexRows {
			c := buildHexCol(col.values.raw)
			re := c.hexValues(rows)
			if re == nil {
				t.Fatalf("re-encode returned nil for valid decoded hex column (rows=%d len=%d)", rows, wantLen)
			}
			col2, err := decodeHexValues(re, rows)
			if err != nil {
				t.Fatalf("re-decode failed: %v", err)
			}
			for i := range rows {
				if col2.values.At(i) != col.values.At(i) {
					t.Fatalf("re-roundtrip mismatch at %d", i)
				}
			}
		}
	})
}

func BenchmarkHexCodec(b *testing.B) {
	const rows = 4096

	makeDataset := func(name string) (colBuilder, int64) {
		rng := rand.New(rand.NewPCG(12345, 67890))
		vals := make([]string, rows)
		var buf16 [16]byte
		var buf32 [32]byte
		switch name {
		case "random_hex32":
			for i := range vals {
				binary.BigEndian.PutUint64(buf16[0:8], rng.Uint64())
				binary.BigEndian.PutUint64(buf16[8:16], rng.Uint64())
				vals[i] = formatHexBytes(buf16[:], false)
			}
		case "random_uuid36":
			for i := range vals {
				binary.BigEndian.PutUint64(buf16[0:8], rng.Uint64())
				binary.BigEndian.PutUint64(buf16[8:16], rng.Uint64())
				buf16[6] = (buf16[6] & 0x0f) | 0x40
				buf16[8] = (buf16[8] & 0x3f) | 0x80
				vals[i] = formatUUIDBytes(buf16[:], false)
			}
		case "rand_hi_mono_lo_hex32":
			base := uint64(0x1122334455660000)
			for i := range vals {
				binary.BigEndian.PutUint64(buf16[0:8], rng.Uint64())
				binary.BigEndian.PutUint64(buf16[8:16], base+uint64(i))
				vals[i] = formatHexBytes(buf16[:], false)
			}
		case "rand_hi_delta_lo_hex32":
			cur := uint64(1_700_000_000_000)
			for i := range vals {
				binary.BigEndian.PutUint64(buf16[0:8], rng.Uint64())
				binary.BigEndian.PutUint64(buf16[8:16], cur)
				cur += uint64(rng.IntN(4))
				vals[i] = formatHexBytes(buf16[:], false)
			}
		case "mono_hi_rand_lo_hex32":
			base := uint64(0x0000abcd00001000)
			for i := range vals {
				binary.BigEndian.PutUint64(buf16[0:8], base+uint64(i))
				binary.BigEndian.PutUint64(buf16[8:16], rng.Uint64())
				vals[i] = formatHexBytes(buf16[:], false)
			}
		case "uuidv7":
			ts := uint64(1_766_680_000_000)
			for i := range vals {
				buf16[0] = byte(ts >> 40)
				buf16[1] = byte(ts >> 32)
				buf16[2] = byte(ts >> 24)
				buf16[3] = byte(ts >> 16)
				buf16[4] = byte(ts >> 8)
				buf16[5] = byte(ts)
				binary.BigEndian.PutUint64(buf16[8:16], rng.Uint64())
				buf16[6] = 0x70 | byte(rng.IntN(16))
				buf16[7] = byte(rng.IntN(256))
				buf16[8] = (buf16[8] & 0x3f) | 0x80
				vals[i] = formatUUIDBytes(buf16[:], false)
				ts += uint64(rng.IntN(3))
			}
		case "sha256_hex64":
			for i := range vals {
				for k := 0; k < 32; k += 8 {
					binary.BigEndian.PutUint64(buf32[k:k+8], rng.Uint64())
				}
				vals[i] = formatHexBytes(buf32[:], false)
			}
		}
		var textBytes int64
		for _, v := range vals {
			textBytes += int64(len(v))
		}
		return buildHexCol(vals), textBytes
	}

	for _, name := range []string{
		"random_hex32",
		"random_uuid36",
		"rand_hi_mono_lo_hex32",
		"rand_hi_delta_lo_hex32",
		"mono_hi_rand_lo_hex32",
		"uuidv7",
		"sha256_hex64",
	} {
		col, textBytes := makeDataset(name)
		encoded := col.hexValues(rows)
		if encoded == nil {
			b.Fatalf("dataset %s returned nil", name)
		}
		packed := compressor.EncodeAll(encoded, nil)
		zstdBytes := min(len(packed), len(encoded))

		b.Run(name+"/encode", func(b *testing.B) {
			b.SetBytes(textBytes)
			b.ReportAllocs()
			for b.Loop() {
				out := col.hexValues(rows)
				if len(out) == 0 {
					b.Fatal("nil")
				}
			}
			b.ReportMetric(float64(len(encoded))/rows, "rawB/row")
			b.ReportMetric(float64(zstdBytes)/rows, "zstdB/row")
		})

		b.Run(name+"/decode", func(b *testing.B) {
			b.SetBytes(textBytes)
			b.ReportAllocs()
			for b.Loop() {
				d, err := decodeHexValues(encoded, rows)
				if err != nil || len(d.values.raw) != rows {
					b.Fatal(err)
				}
			}
		})
	}

	// Early-reject microbenchmarks.
	b.Run("reject/varlen_messages", func(b *testing.B) {
		var c colBuilder
		for i := range rows {
			c.add(i, fmt.Sprintf("request completed status=200 id=%d", i))
		}
		b.ReportAllocs()
		for b.Loop() {
			if c.hexValues(rows) != nil {
				b.Fatal("accepted")
			}
		}
	})

	b.Run("reject/fixed32_nonhex", func(b *testing.B) {
		var c colBuilder
		for i := range rows {
			c.add(i, fmt.Sprintf("service-prod-us-east-1-node-%04d", i))
		}
		b.ReportAllocs()
		for b.Loop() {
			if c.hexValues(rows) != nil {
				b.Fatal("accepted")
			}
		}
	})

	b.Run("reject/sparse_hex32", func(b *testing.B) {
		var c colBuilder
		for i := 0; i < rows; i += 2 {
			c.add(i, fmt.Sprintf("%032x", i))
		}
		b.ReportAllocs()
		for b.Loop() {
			if c.hexValues(rows) != nil {
				b.Fatal("accepted")
			}
		}
	})
}
