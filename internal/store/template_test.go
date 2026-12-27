package store

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"
)

func tplBuildCol(values []string) colBuilder {
	var c colBuilder
	for i, v := range values {
		c.add(i, v)
	}
	return c
}

func tplVerifyRoundTrip(t *testing.T, name string, values []string) []byte {
	t.Helper()
	c := tplBuildCol(values)
	encoded := c.templateValues(len(values))
	if encoded == nil {
		t.Fatalf("%s: expected templateValues to succeed, got nil", name)
	}
	expanded, err := expandTemplateValues(encoded, len(values))
	if err != nil {
		t.Fatalf("%s: expandTemplateValues failed: %v", name, err)
	}
	if !bytes.Equal(expanded, c.data) {
		t.Fatalf("%s: expanded wire bytes differ from colBuilder.data (got %d bytes, want %d bytes)", name, len(expanded), len(c.data))
	}
	col, err := decodeValues(expanded, len(values))
	if err != nil {
		t.Fatalf("%s: decodeValues rejected expanded wire: %v", name, err)
	}
	for i, want := range values {
		if got := col.values.At(i); got != want {
			t.Fatalf("%s: row %d got %q, want %q", name, i, got, want)
		}
	}
	return encoded
}

// tplServiceMessages replicates the canonical 300k service generator distribution
// without hardcoding any codec rules for it.
func tplServiceMessages(n int) []string {
	msgs := []string{
		"GET /orders/%d HTTP/1.1 200",
		"Reserved item %d from local inventory",
		"Token refreshed for session %d",
		"Payment authorization completed for order %d",
		"Route matched /accounts/%d/profile",
		"Job %d finished in batch worker",
	}
	rng := rand.New(rand.NewPCG(20261225, 1))
	out := make([]string, n)
	for i := range n {
		x := rng.Uint32()
		user := (x / 17) % 50_000
		if i%37 == 0 {
			out[i] = fmt.Sprintf("upstream deadline exceeded on attempt %d", i%4+1)
		} else {
			out[i] = fmt.Sprintf(msgs[(x>>20)%uint32(len(msgs))], user)
		}
	}
	return out
}

func tplMixedURLMessages(n int) []string {
	rng := rand.New(rand.NewPCG(101, 202))
	statuses := []int{200, 201, 204, 301, 400, 404, 500, 503}
	out := make([]string, n)
	for i := range n {
		u := rng.IntN(200_000)
		ord := rng.IntN(50_000)
		st := statuses[rng.IntN(len(statuses))]
		ms := rng.IntN(1500)
		switch rng.IntN(4) {
		case 0:
			out[i] = fmt.Sprintf("GET /api/v2/users/%d/orders/%d?page=%d&limit=50 HTTP/1.1 %d %dms", u, ord, rng.IntN(20)+1, st, ms)
		case 1:
			out[i] = fmt.Sprintf("POST /api/v2/items/%06d/checkout?retry=%d HTTP/2 %d %d.%03dms", ord, rng.IntN(4), st, ms/10, ms%1000)
		case 2:
			out[i] = fmt.Sprintf("DELETE /api/v2/sessions/%d HTTP/1.1 %d %dms", u, st, ms)
		default:
			out[i] = fmt.Sprintf("GET /healthz/node-%02d HTTP/1.1 %d %dms", rng.IntN(16), st, rng.IntN(30))
		}
	}
	return out
}

func tplStackTraceMessages(n int) []string {
	rng := rand.New(rand.NewPCG(303, 404))
	out := make([]string, n)
	for i := range n {
		gid := 1000 + i
		line := 40 + rng.IntN(300)
		ms := 5 + rng.IntN(500)
		switch rng.IntN(3) {
		case 0:
			out[i] = fmt.Sprintf("goroutine %d [running]:\n\tmain.handleRequest(/srv/app/http.go:%d)\n\tmain.serve(/srv/app/server.go:88) elapsed=%dms", gid, line, ms)
		case 1:
			out[i] = fmt.Sprintf("panic: timeout after %dms on shard %03d\n\tat worker.Run(/srv/app/worker.go:%d)", ms, rng.IntN(64), line)
		default:
			out[i] = fmt.Sprintf("WARN retry %d/5 for job %d in /srv/app/queue.go:%d", rng.IntN(5)+1, rng.IntN(99999), line)
		}
	}
	return out
}

func TestTemplateCanonicalService300k(t *testing.T) {
	const totalRows = 300_000
	all := tplServiceMessages(totalRows)
	var rawTotal, rawZstdTotal, tplTotal, tplZstdTotal int
	for start := 0; start < totalRows; start += maxBlockRows {
		end := min(start+maxBlockRows, totalRows)
		batch := all[start:end]
		c := tplBuildCol(batch)
		rawTotal += len(c.data)
		rawZstdTotal += len(compressor.EncodeAll(c.data, nil))

		enc := c.templateValues(len(batch))
		if enc == nil {
			t.Fatalf("block %d..%d rejected by templateValues", start, end)
		}
		tplTotal += len(enc)
		packed := compressor.EncodeAll(enc, nil)
		tplZstdTotal += len(packed)

		// Verify decode on first, middle, and final (partial) blocks.
		if start == 0 || start == 10*maxBlockRows || end == totalRows {
			exp, err := expandTemplateValues(enc, len(batch))
			if err != nil {
				t.Fatalf("block %d..%d expand error: %v", start, end, err)
			}
			if !bytes.Equal(exp, c.data) {
				t.Fatalf("block %d..%d wire mismatch", start, end)
			}
			col, err := decodeValues(exp, len(batch))
			if err != nil {
				t.Fatalf("block %d..%d decodeValues error: %v", start, end, err)
			}
			for i, want := range batch {
				if got := col.values.At(i); got != want {
					t.Fatalf("block %d row %d: got %q, want %q", start, i, got, want)
				}
			}
		}
	}
	t.Logf("300k service _msg: raw=%d (%.2f MB), raw+zstd=%d (%.2f MB), tpl=%d (%.2f MB), tpl+zstd=%d (%.2f MB)",
		rawTotal, float64(rawTotal)/(1<<20),
		rawZstdTotal, float64(rawZstdTotal)/(1<<20),
		tplTotal, float64(tplTotal)/(1<<20),
		tplZstdTotal, float64(tplZstdTotal)/(1<<20),
	)
	if tplZstdTotal > 1<<20 {
		t.Fatalf("300k service tpl+zstd = %d bytes (> 1 MiB target)", tplZstdTotal)
	}
	if tplZstdTotal >= rawZstdTotal {
		t.Fatalf("expected tpl+zstd (%d) < raw+zstd (%d)", tplZstdTotal, rawZstdTotal)
	}
}

func TestTemplateWorkloadsAndCompression(t *testing.T) {
	cases := []struct {
		name   string
		values []string
	}{
		{"mixed_urls", tplMixedURLMessages(maxBlockRows)},
		{"stack_traces", tplStackTraceMessages(maxBlockRows)},
		{"single_template_monotonic", func() []string {
			out := make([]string, maxBlockRows)
			for i := range out {
				out[i] = fmt.Sprintf("Event sequence_number=%d processed successfully", 1_000_000+i*3)
			}
			return out
		}()},
		{"fixed_width_zeros", func() []string {
			out := make([]string, maxBlockRows)
			for i := range out {
				out[i] = fmt.Sprintf("2026-12-25T%02d:%02d:%02d.%03dZ shard-%04d ok", (i/3600)%24, (i/60)%60, i%60, i%1000, i%500)
			}
			return out
		}()},
		{"with_fallback_outliers", func() []string {
			rng := rand.New(rand.NewPCG(77, 88))
			out := tplServiceMessages(maxBlockRows)
			// Inject ~4% diverse outliers: huge numbers, >16 spans, unique strings, stack dumps.
			for i := 0; i < maxBlockRows; i += 25 {
				switch (i / 25) % 4 {
				case 0:
					out[i] = fmt.Sprintf("unique outlier %d: %s", i, strings.Repeat("xyz", 30+rng.IntN(40)))
				case 1:
					out[i] = "many spans: 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 " + strconv.Itoa(i)
				case 2:
					out[i] = fmt.Sprintf("raw-bytes-\x00-\xff-custom-%d", i)
				default:
					out[i] = fmt.Sprintf("one-off error #%d in module_%d_%d", i, rng.IntN(1000), rng.IntN(1000))
				}
			}
			return out
		}()},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			enc := tplVerifyRoundTrip(t, tc.name, tc.values)
			c := tplBuildCol(tc.values)
			rawZ := len(compressor.EncodeAll(c.data, nil))
			tplZ := len(compressor.EncodeAll(enc, nil))
			t.Logf("%s: raw=%d raw+zstd=%d tpl=%d tpl+zstd=%d (ratio %.2fx vs raw+zstd)",
				tc.name, len(c.data), rawZ, len(enc), tplZ, float64(rawZ)/float64(tplZ))
		})
	}
}

func TestTemplateLosslessEdgeCases(t *testing.T) {
	t.Run("exact_bytes_unicode_signs_zeros_overflow", func(t *testing.T) {
		const n = 512
		values := make([]string, n)
		hugeVals := []string{
			"0",
			"00",
			"000",
			"05",
			"5",
			"007",
			"18446744073709551615",      // math.MaxUint64
			"18446744073709551616",      // math.MaxUint64 + 1
			"018446744073709551615",     // 21 chars with leading zero
			"0000000000000000000000001", // 25 chars
			"9999999999999999999999999999999999999999",
		}
		for i := range n {
			switch i % 8 {
			case 0:
				// Mixed leading zeros & uint64 overflow in same slot -> downgrades to slotRaw/slotDict.
				values[i] = fmt.Sprintf("  Café\tΔ=%s (raw:\x00\xff\xfe)  ", hugeVals[i%len(hugeVals)])
			case 1:
				// Signed positive/negative/zero preserved verbatim.
				sign := "-"
				if i%16 == 1 {
					sign = "+"
				}
				values[i] = fmt.Sprintf("offset=%s%d delta=%s0", sign, i%100, sign)
			case 2:
				// Non-ASCII Unicode digits must remain literal, only ASCII digits parameterized.
				values[i] = fmt.Sprintf("日本語 ٠١٢٣ id=%d 🚀", 10000+i)
			case 3:
				// Exact uint64 boundary near math.MaxUint64.
				values[i] = fmt.Sprintf("max64=%d end", uint64(math.MaxUint64)-uint64(i))
			case 4:
				// Starts and ends with digits, no surrounding literals.
				values[i] = fmt.Sprintf("%05d:%d", i, i*7)
			case 5:
				// Row >= 128 bytes (tests multi-byte uvarint row length fixup on decode).
				values[i] = fmt.Sprintf("LONG_MESSAGE_PREFIX_%s_id=%d_SUFFIX_%s", strings.Repeat("AbCdEfGh", 16), i*13, strings.Repeat("zZ", 20))
			case 6:
				// 0-slot literal-only template mixed with templated rows.
				values[i] = "static literal message without any digits!"
			default:
				// Fixed-width 20-digit zero-padded uint64 (starts with non-leading-zero then leading-zero!).
				if i == 7 {
					values[i] = "pad20=10000000000000000000 ok"
				} else {
					values[i] = fmt.Sprintf("pad20=%020d ok", i)
				}
			}
		}
		tplVerifyRoundTrip(t, "edge_cases", values)
	})

	t.Run("mixed_zeros_after_fixed_width", func(t *testing.T) {
		// First 100 rows are fixed-width 2 ("10", "05", ...), then row 100 has "5" (breaks fixedWidth!).
		values := make([]string, 256)
		for i := range values {
			switch {
			case i == 0:
				values[i] = "item code=10 processed"
			case i < 100:
				values[i] = fmt.Sprintf("item code=%02d processed", i%100)
			case i == 100:
				values[i] = "item code=5 processed"
			case i == 101:
				values[i] = "item code=00005 processed"
			default:
				values[i] = fmt.Sprintf("item code=%d processed", i)
			}
		}
		tplVerifyRoundTrip(t, "mixed_zeros_after_fixed_width", values)
	})

	t.Run("mixed_zeros_after_canonical", func(t *testing.T) {
		// First 100 rows are canonical ("5", "10", ...), then row 100 has "05" (breaks canonical!).
		values := make([]string, 256)
		for i := range values {
			if i == 100 {
				values[i] = "item val=05 done"
			} else if i == 101 {
				values[i] = "item val=00 done"
			} else {
				values[i] = fmt.Sprintf("item val=%d done", i)
			}
		}
		tplVerifyRoundTrip(t, "mixed_zeros_after_canonical", values)
	})

	t.Run("empty_string_with_templated", func(t *testing.T) {
		values := make([]string, 128)
		for i := range values {
			if i%16 == 0 {
				values[i] = ""
			} else {
				values[i] = fmt.Sprintf("request completed for account %d", 50000+i)
			}
		}
		tplVerifyRoundTrip(t, "empty_string_with_templated", values)
	})

	t.Run("all_bit_widths_and_delta", func(t *testing.T) {
		for _, shift := range []uint{1, 2, 7, 8, 9, 15, 16, 17, 31, 32, 33, 56, 57, 58, 63, 64} {
			var span uint64
			if shift == 64 {
				span = math.MaxUint64
			} else {
				span = (uint64(1) << shift) - 1
			}
			rng := rand.New(rand.NewPCG(uint64(shift), 999))
			values := make([]string, 128)
			for i := range values {
				var v uint64
				switch i {
				case 0:
					v = 0
				case 1:
					v = span
				default:
					v = rng.Uint64() & span
				}
				values[i] = fmt.Sprintf("metric_width_%02d_payload_value=%d_end", shift, v)
			}
			tplVerifyRoundTrip(t, fmt.Sprintf("width_%d", shift), values)
		}
	})
}

func TestTemplateIneligible(t *testing.T) {
	t.Run("sparse", func(t *testing.T) {
		var c colBuilder
		for i := range 256 {
			if i == 100 {
				continue
			}
			c.add(i, fmt.Sprintf("GET /orders/%d HTTP/1.1 200", i))
		}
		if enc := c.templateValues(256); enc != nil {
			t.Fatal("expected nil for sparse column")
		}
	})

	t.Run("constant", func(t *testing.T) {
		values := make([]string, 256)
		for i := range values {
			values[i] = "GET /orders/12345 HTTP/1.1 200"
		}
		c := tplBuildCol(values)
		if enc := c.templateValues(len(values)); enc != nil {
			t.Fatal("expected nil for constant column")
		}
	})

	t.Run("too_few_rows", func(t *testing.T) {
		values := make([]string, 16)
		for i := range values {
			values[i] = fmt.Sprintf("GET /orders/%d HTTP/1.1 200", i)
		}
		c := tplBuildCol(values)
		if enc := c.templateValues(len(values)); enc != nil {
			t.Fatal("expected nil for <32 rows")
		}
	})

	t.Run("pure_non_numeric_strings", func(t *testing.T) {
		values := make([]string, 256)
		for i := range values {
			values[i] = []string{"info", "warn", "error", "debug"}[i%4]
		}
		c := tplBuildCol(values)
		if enc := c.templateValues(len(values)); enc != nil {
			t.Fatal("expected nil for pure non-numeric strings")
		}
	})

	t.Run("random_hex_trace_ids", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(55, 66))
		values := make([]string, maxBlockRows)
		for i := range values {
			values[i] = fmt.Sprintf("%016x%016x", rng.Uint64(), uint64(i))
		}
		c := tplBuildCol(values)
		if enc := c.templateValues(len(values)); enc != nil {
			t.Fatal("expected nil for random hex trace_ids")
		}
	})

	t.Run("excessive_distinct_patterns", func(t *testing.T) {
		values := make([]string, 1024)
		for i := range values {
			// Every row has a unique alphabetic tag.
			values[i] = fmt.Sprintf("msg_%c%c%c_%d", 'a'+(i/676)%26, 'a'+(i/26)%26, 'a'+i%26, i)
		}
		c := tplBuildCol(values)
		if enc := c.templateValues(len(values)); enc != nil {
			t.Fatal("expected nil for excessive distinct patterns")
		}
	})

	t.Run("bad_rows_arg", func(t *testing.T) {
		c := tplBuildCol(tplServiceMessages(64))
		if enc := c.templateValues(0); enc != nil {
			t.Fatal("expected nil for rows=0")
		}
		if enc := c.templateValues(maxBlockRows + 1); enc != nil {
			t.Fatal("expected nil for rows > maxBlockRows")
		}
		if enc := c.templateValues(63); enc != nil {
			t.Fatal("expected nil for mismatched rows")
		}
	})
}

func TestTemplateMaliciousAndCorruptDecode(t *testing.T) {
	// Generate a valid encoded column to mutate.
	values := tplServiceMessages(128)
	values[10] = "fallback outlier unique text with no digits"
	values[20] = "another fallback outlier unique text"
	c := tplBuildCol(values)
	valid := c.templateValues(len(values))
	if valid == nil {
		t.Fatal("setup failed")
	}

	// 1. Every truncated prefix must fail cleanly.
	for cut := range len(valid) {
		if _, err := expandTemplateValues(valid[:cut], len(values)); err == nil {
			t.Fatalf("accepted truncated input of length %d/%d", cut, len(valid))
		}
	}

	// 2. Trailing garbage must fail.
	if _, err := expandTemplateValues(append(bytes.Clone(valid), 0), len(values)); err == nil {
		t.Fatal("accepted trailing byte")
	}

	// 3. Invalid rows argument must fail.
	for _, badRows := range []int{-1, 0, maxBlockRows + 1, 1000000} {
		if _, err := expandTemplateValues(valid, badRows); err == nil {
			t.Fatalf("accepted bad rows=%d", badRows)
		}
	}

	// 4. Bad version or reserved header bits must fail.
	for _, badHdr := range []byte{0x00, 0x02, 0x21, 0x41, 0x81, 0xFF} {
		corrupt := bytes.Clone(valid)
		corrupt[0] = badHdr
		if _, err := expandTemplateValues(corrupt, len(values)); err == nil {
			t.Fatalf("accepted bad header 0x%02x", badHdr)
		}
	}

	// 5. Expansion bomb #1: 32KB template literal * 4096 rows = 128 MB > maxColumnSize.
	t.Run("literal_expansion_bomb", func(t *testing.T) {
		var bomb []byte
		bomb = append(bomb, tplFormatVersion)
		bomb = binary.AppendUvarint(bomb, 1) // 1 template
		bomb = binary.AppendUvarint(bomb, 0) // 0 slots
		lit := bytes.Repeat([]byte("A"), tplMaxDictBytes)
		bomb = binary.AppendUvarint(bomb, uint64(len(lit)))
		bomb = append(bomb, lit...)
		if _, err := expandTemplateValues(bomb, maxBlockRows); err == nil {
			t.Fatal("accepted 128MB literal expansion bomb")
		}
	})

	// 6. Expansion bomb #2: slotDict with empty entry 0 and 16KB entry 1, all rows select 1 -> 64 MB > maxColumnSize.
	t.Run("slot_dict_expansion_bomb", func(t *testing.T) {
		var bomb []byte
		bomb = append(bomb, tplFormatVersion)
		bomb = binary.AppendUvarint(bomb, 1) // 1 template
		bomb = binary.AppendUvarint(bomb, 1) // 1 slot
		bomb = binary.AppendUvarint(bomb, 0) // lit0 = ""
		bomb = binary.AppendUvarint(bomb, 0) // lit1 = ""
		// No template ID stream because numCodes == 1.
		bomb = append(bomb, tplSlotDict)
		bomb = binary.AppendUvarint(bomb, 2) // k = 2
		bomb = binary.AppendUvarint(bomb, 0) // dict[0] = "" (minDLen = 0!)
		big := bytes.Repeat([]byte("9"), 16<<10)
		bomb = binary.AppendUvarint(bomb, uint64(len(big)))
		bomb = append(bomb, big...)
		// 4096 codes of 1 bit each, all set to 1 -> 512 bytes of 0xFF.
		bomb = append(bomb, bytes.Repeat([]byte{0xFF}, maxBlockRows/8)...)
		if _, err := expandTemplateValues(bomb, maxBlockRows); err == nil {
			t.Fatal("accepted 64MB slotDict expansion bomb")
		}
	})

	// 7. Non-zero bitpack padding bits & out-of-range bitpack offset (> span).
	t.Run("bitpack_bounds_and_padding", func(t *testing.T) {
		// 3 rows, 1 template, 1 bitpack slot: lo=10, span=2 (width=2 -> 6 bits, 2 unused padding bits).
		makePayload := func(lo, span uint64, fw uint8, packed byte) []byte {
			var b []byte
			b = append(b, tplFormatVersion)
			b = binary.AppendUvarint(b, 1) // 1 template
			b = binary.AppendUvarint(b, 1) // 1 slot
			b = binary.AppendUvarint(b, 1)
			b = append(b, 'x')
			b = binary.AppendUvarint(b, 0)
			b = append(b, byte(tplSlotBitpack|(fw<<3)))
			b = binary.AppendUvarint(b, lo)
			b = binary.AppendUvarint(b, span)
			b = append(b, packed)
			return b
		}
		// Valid: values 0, 1, 2 -> bits 00_10_01_00 = 0x24.
		if _, err := expandTemplateValues(makePayload(10, 2, 0, 0x24), 3); err != nil {
			t.Fatalf("valid payload rejected: %v", err)
		}
		// Non-zero trailing padding bit (bit 6 set): 0x64.
		if _, err := expandTemplateValues(makePayload(10, 2, 0, 0x64), 3); err == nil {
			t.Fatal("accepted nonzero bitpack padding")
		}
		// Value 3 > span=2: bits 00_11_01_00 = 0x34.
		if _, err := expandTemplateValues(makePayload(10, 2, 0, 0x34), 3); err == nil {
			t.Fatal("accepted bitpack value > span")
		}
		// lo + span overflows uint64.
		if _, err := expandTemplateValues(makePayload(math.MaxUint64, 1, 0, 0x00), 3); err == nil {
			t.Fatal("accepted uint64 overflow lo+span")
		}
		// fixedWidth == 1 (invalid).
		if _, err := expandTemplateValues(makePayload(0, 2, 1, 0x24), 3); err == nil {
			t.Fatal("accepted fixedWidth=1")
		}
		// fixedWidth == 2 with hi=100 (>99).
		if _, err := expandTemplateValues(makePayload(98, 2, 2, 0x24), 3); err == nil {
			t.Fatal("accepted fixedWidth=2 with hi=100")
		}
	})

	// 8. Unused template or empty fallback stream when flag set.
	t.Run("unused_template_and_empty_fallback", func(t *testing.T) {
		var b []byte
		b = append(b, tplFormatVersion|tplFlagFallback)
		b = binary.AppendUvarint(b, 1) // 1 template, plus fallback -> numCodes=2 (1 bit/row)
		b = binary.AppendUvarint(b, 0) // 0 slots
		b = binary.AppendUvarint(b, 1)
		b = append(b, 'a')
		// 2 rows both code 1 (0 fallback rows despite tplFlagFallback!).
		b = append(b, 0x03)
		if _, err := expandTemplateValues(b, 2); err == nil {
			t.Fatal("accepted zero fallback rows with fallback flag")
		}
	})
}

func FuzzTemplateValues(f *testing.F) {
	// Seed with valid encoded payloads covering bitpack, delta, dict, raw, fixed-width, and fallback.
	mono := make([]string, 64)
	mixedZero := make([]string, 64)
	for i := range 64 {
		mono[i] = fmt.Sprintf("seq=%d pad=%04d", 100000+i*2, i)
		if i == 0 {
			mixedZero[i] = "val=05 id=18446744073709551616"
		} else {
			mixedZero[i] = fmt.Sprintf("val=%d id=99999999999999999999%d", i, i%3)
		}
	}
	withFb := tplServiceMessages(64)
	withFb[5] = "unique outlier without numbers"
	withFb[17] = "another outlier with \x00\xff bytes"

	for _, vals := range [][]string{
		tplServiceMessages(64),
		tplMixedURLMessages(64),
		tplStackTraceMessages(64),
		mono,
		mixedZero,
		withFb,
	} {
		c := tplBuildCol(vals)
		if enc := c.templateValues(len(vals)); enc != nil {
			f.Add(enc, uint16(len(vals)))
		}
	}
	f.Add([]byte{tplFormatVersion, 1, 0, 1, 'a'}, uint16(4))
	f.Add([]byte{tplFormatVersion | tplFlagFallback, 1, 0, 1, 'a', 0x02, 1, 'b'}, uint16(2))
	f.Add([]byte{}, uint16(1))

	f.Fuzz(func(t *testing.T, data []byte, rows uint16) {
		expanded, err := expandTemplateValues(data, int(rows))
		if err != nil {
			return
		}
		if len(expanded) > maxColumnSize {
			t.Fatalf("expanded size %d exceeds maxColumnSize %d", len(expanded), maxColumnSize)
		}
		col, err := decodeValues(expanded, int(rows))
		if err != nil {
			t.Fatalf("expandTemplateValues returned wire rejected by decodeValues: %v", err)
		}
		for i := range int(rows) {
			_ = col.values.At(i)
		}
	})
}

func BenchmarkTemplateCodec(b *testing.B) {
	datasets := []struct {
		name   string
		values []string
	}{
		{"service_4096", tplServiceMessages(maxBlockRows)},
		{"mixed_urls_4096", tplMixedURLMessages(maxBlockRows)},
		{"stack_traces_4096", tplStackTraceMessages(maxBlockRows)},
		{"trace_id_fallback_4096", func() []string {
			rng := rand.New(rand.NewPCG(11, 22))
			out := make([]string, maxBlockRows)
			for i := range out {
				out[i] = fmt.Sprintf("%016x%016x", rng.Uint64(), uint64(i))
			}
			return out
		}()},
	}

	for _, ds := range datasets {
		c := tplBuildCol(ds.values)
		rawZstd := compressor.EncodeAll(c.data, nil)
		rawPacked := c.data
		rawCompressed := false
		if len(rawZstd) < len(c.data) {
			rawPacked = rawZstd
			rawCompressed = true
		}

		tplRaw := c.templateValues(len(ds.values))
		var tplPacked []byte
		tplCompressed := false
		if tplRaw != nil {
			tplZ := compressor.EncodeAll(tplRaw, nil)
			if len(tplZ) < len(tplRaw) {
				tplPacked = tplZ
				tplCompressed = true
			} else {
				tplPacked = tplRaw
			}
		}

		b.Run(ds.name, func(b *testing.B) {
			b.Run("encode_raw_zstd", func(b *testing.B) {
				b.SetBytes(int64(len(c.data)))
				b.ReportMetric(float64(len(rawPacked)), "packed_B")
				b.ReportAllocs()
				for b.Loop() {
					_ = compressor.EncodeAll(c.data, nil)
				}
			})

			b.Run("encode_tpl_zstd", func(b *testing.B) {
				b.SetBytes(int64(len(c.data)))
				if tplPacked != nil {
					b.ReportMetric(float64(len(tplPacked)), "packed_B")
				} else {
					b.ReportMetric(float64(len(rawPacked)), "packed_B")
				}
				b.ReportAllocs()
				for b.Loop() {
					enc := c.templateValues(len(ds.values))
					if enc != nil {
						if len(enc) >= 64 {
							_ = compressor.EncodeAll(enc, nil)
						}
					} else {
						_ = compressor.EncodeAll(c.data, nil)
					}
				}
			})

			b.Run("decode_raw_zstd", func(b *testing.B) {
				b.SetBytes(int64(len(c.data)))
				b.ReportAllocs()
				for b.Loop() {
					raw := rawPacked
					if rawCompressed {
						var err error
						raw, err = decompressor.DecodeAll(rawPacked, make([]byte, 0, len(c.data)))
						if err != nil {
							b.Fatal(err)
						}
					}
					if _, err := decodeValues(raw, len(ds.values)); err != nil {
						b.Fatal(err)
					}
				}
			})

			if tplPacked != nil {
				b.Run("decode_tpl_zstd", func(b *testing.B) {
					b.SetBytes(int64(len(c.data)))
					b.ReportAllocs()
					for b.Loop() {
						raw := tplPacked
						if tplCompressed {
							var err error
							raw, err = decompressor.DecodeAll(tplPacked, make([]byte, 0, len(tplRaw)))
							if err != nil {
								b.Fatal(err)
							}
						}
						exp, err := expandTemplateValues(raw, len(ds.values))
						if err != nil {
							b.Fatal(err)
						}
						if _, err := decodeValues(exp, len(ds.values)); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		})
	}
}
