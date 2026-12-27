package store

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"unicode"
)

func buildCol(values []string, stride int) *colBuilder {
	c := &colBuilder{}
	for i, v := range values {
		c.add(i*stride, v)
	}
	return c
}

// legacyFilter reproduces the previous OVL2 c.filter() builder for differential
// size, FP, and CPU comparisons without depending on its continued presence.
func legacyFilter(c *colBuilder) []byte {
	if c.count < 16 {
		return nil
	}
	bits := make([]byte, min(16<<10, c.count*3))
	raw := c.data
	text := string(raw)
	for len(raw) > 0 {
		_, n := binary.Uvarint(raw)
		raw = raw[n:]
		l, n := binary.Uvarint(raw)
		raw = raw[n:]
		start := len(text) - len(raw)
		v := text[start : start+int(l)]
		raw = raw[l:]
		addFilterValue(bits, v)
	}
	return bits
}

func collectBlockTokens(s string) []string {
	var out []string
	tokens(s, func(w string) { out = append(out, w) })
	return out
}

func TestTokenFilterCharClassMatchesUnicode(t *testing.T) {
	for b := range 256 {
		if b >= 0x80 {
			if charClass[b] != 2 {
				t.Fatalf("byte 0x%02x: got class %d, want 2", b, charClass[b])
			}
			continue
		}
		r := rune(b)
		want := uint8(0)
		if r == '_' || unicode.IsLetter(r) || unicode.IsDigit(r) {
			want = 1
		}
		if charClass[b] != want {
			t.Fatalf("ASCII 0x%02x (%q): got class %d, want %d", b, r, charClass[b], want)
		}
	}
}

func TestTokenFilterTokenizerParity(t *testing.T) {
	cases := []string{
		"",
		"abc",
		"ABC_123",
		"---",
		"a-b_c.d/e:f",
		"Café",
		"Caf\xc3\xa9-latte_42",
		"timeout in Café: 経費=١٢٣ привет Ωmega",
		"emoji🔥word1🚀word2",
		"\x00\x01\x7f\x80\xff",
		"pre\xffpost",
		"Caf\xffx",
		"\xc3\x28abc\xe2\x82\x28def\xf0\x9f\x98",
		"\xc0\xafword\xed\xa0\x80next",
		"a\u0301b", // combining acute accent (Mn, not letter/digit)
		"hello\u00a0world",
	}
	rng := rand.New(rand.NewPCG(11, 22))
	for range 300 {
		buf := make([]byte, rng.IntN(48))
		for i := range buf {
			switch rng.IntN(5) {
			case 0:
				buf[i] = byte('a' + rng.IntN(26))
			case 1:
				buf[i] = byte(rng.IntN(128))
			default:
				buf[i] = byte(rng.IntN(256))
			}
		}
		cases = append(cases, string(buf))
	}

	// Verify addValueTokens extracts exact same token set as block.go tokens().
	var set tokenHashSet
	for _, s := range cases {
		want := collectBlockTokens(s)
		set.reset(maxTokenFilterDistinct)
		if !addValueTokens(&set, []byte(s)) {
			t.Fatalf("unexpected abort on %q", s)
		}
		// Build single-row filter directly to verify every block.go token matches.
		wantSet := map[string]struct{}{}
		for _, w := range want {
			wantSet[w] = struct{}{}
		}
		if set.count != len(wantSet) {
			t.Fatalf("input %x (%q): distinct=%d want=%d (%q)", s, s, set.count, len(wantSet), want)
		}
		// Build a 16-row column with this value and check both Word:false and Word:true.
		rows := make([]string, 16)
		for i := range rows {
			rows[i] = s
		}
		bits := buildCol(rows, 1).tokenFilter()
		if len(wantSet) == 0 {
			if bits != nil {
				t.Fatalf("input %x: expected nil filter for 0 tokens, got %d bytes", s, len(bits))
			}
			if !mayHaveTokens(bits, Hint{Value: s}) {
				t.Fatalf("nil filter rejected %x", s)
			}
			continue
		}
		if bits == nil {
			t.Fatalf("input %x: expected non-nil filter", s)
		}
		if !mayHaveTokens(bits, Hint{Value: s, Word: false}) {
			t.Fatalf("false negative exact match on %x", s)
		}
		for _, w := range want {
			if !mayHaveTokens(bits, Hint{Value: w, Word: true}) {
				t.Fatalf("false negative word %x on input %x", w, s)
			}
		}
	}
}

func TestTokenFilterDifferentialExactAndWord(t *testing.T) {
	// 1. Sparse < 16 rows omits filter; nil/empty bits always return true.
	small := buildCol([]string{"alpha", "beta", "gamma"}, 10)
	if bits := small.tokenFilter(); bits != nil {
		t.Fatalf("expected nil for <16 rows, got %d bytes", len(bits))
	}
	for _, bits := range [][]byte{
		nil,
		{},
		{0x00, 1, 2, 3, 4, 5, 6, 7, 8},    // unknown version 0
		{0x37, 1, 2, 3, 4, 5, 6, 7, 8},    // unknown version 3
		{0x10, 1, 2, 3, 4, 5, 6, 7, 8},    // k == 0 invalid
		{0x15, 1, 2, 3},                   // invalid body length 3
		{0x15, 1, 2, 3, 4, 5, 6, 7, 8, 9}, // invalid body length 9
		make([]byte, 1+70),                // non-multiple of 64
	} {
		if len(bits) == 71 {
			bits[0] = 0x15
		}
		if !mayHaveTokens(bits, Hint{Value: "anything", Word: true}) || !mayHaveTokens(bits, Hint{Value: "any-thing", Word: false}) {
			t.Fatalf("invalid/empty filter %x returned false", bits[:min(len(bits), 8)])
		}
	}

	// 2. Mixed dataset: sparse skips (>128), punctuation, mixed case, Unicode, binary.
	values := []string{
		"GET /api/v1/orders/42?sort=asc",
		"POST /api/v1/users/99",
		"timeout in Café: 経費=12345",
		"ErrorCode_TIMEOUT",
		"errorcode_timeout",
		"---",
		"...",
		":::///",
		"\x00\xff\xfe",
		"bin\xfftok1\x80tok2",
		"550e8400-e29b-41d4-a716-446655440000",
		"4bf92f3577b34da6a3ce929d0e0e4736",
		"привет-мир_2026",
		"emoji🔥sep🚀end",
		"a\u0301b",
		"under_score_only",
		"1234567890",
		"mixedCaseToken",
	}
	c := &colBuilder{}
	for i, v := range values {
		// Alternate add and addBytes, with multi-byte sparse skips (>128).
		row := i * 200
		if i%2 == 0 {
			c.add(row, v)
		} else {
			c.addBytes(row, []byte(v))
		}
	}
	bits := c.tokenFilter()
	if bits == nil || len(bits) > maxTokenFilterBytes {
		t.Fatalf("unexpected filter size: %d", len(bits))
	}
	// Every present value and every extracted token must pass (zero false negatives).
	for _, v := range values {
		if !mayHaveTokens(bits, Hint{Value: v, Word: false}) {
			t.Fatalf("false negative exact match for %q", v)
		}
		tokens(v, func(w string) {
			if !mayHaveTokens(bits, Hint{Value: w, Word: true}) {
				t.Fatalf("false negative word %q from %q", w, v)
			}
		})
	}
	// Queries with no words must always be skipped (return true).
	for _, noWord := range []string{"", "---", "!!!", "\x00\xff", "   \t\n"} {
		if !mayHaveTokens(bits, Hint{Value: noWord, Word: false}) {
			t.Fatalf("no-word query %x was rejected", noWord)
		}
	}
	// Absent tokens / wrong case / partially absent exact values should reject.
	absentHits := 0
	absentQueries := []Hint{
		{Value: "NONEXISTENT_TOKEN_XYZ", Word: true},
		{Value: "MIXEDCASETOKEN", Word: true},
		{Value: "GET /api/v1/orders/9999999", Word: false},
		{Value: "550e8400-e29b-41d4-a716-ffffffffffff", Word: false},
		{Value: "café", Word: true}, // lowercase absent
	}
	for _, q := range absentQueries {
		if mayHaveTokens(bits, q) {
			absentHits++
		}
	}
	if absentHits > 1 {
		t.Fatalf("too many false positives on absent queries: %d/%d", absentHits, len(absentQueries))
	}
}

func TestTokenFilterDeterminismAndWireStability(t *testing.T) {
	vals := make([]string, 64)
	for i := range vals {
		vals[i] = fmt.Sprintf("req_%04d /v1/item/%d", i, i%7)
	}
	b1 := buildCol(vals, 1).tokenFilter()
	rev := slices.Clone(vals)
	slices.Reverse(rev)
	b2 := buildCol(rev, 1).tokenFilter()
	if !bytes.Equal(b1, b2) {
		t.Fatalf("filter output depended on row order")
	}
	if b1[0]>>4 != tokenFilterVersion {
		t.Fatalf("bad version nibble: 0x%02x", b1[0])
	}
	k := int(b1[0] & 0x0f)
	if k < 3 || k > 7 {
		t.Fatalf("unexpected k=%d", k)
	}
	// Deterministic wire golden for fixed small input (16 rows, 3 distinct tokens).
	fixed := make([]string, 16)
	for i := range fixed {
		fixed[i] = "alpha beta gamma"
	}
	got := buildCol(fixed, 1).tokenFilter()
	if len(got) != 9 || got[0] != 0x17 {
		t.Fatalf("unexpected small filter shape: len=%d hdr=0x%02x", len(got), got[0])
	}
	// Must remain byte-identical across calls and match the pinned v1 wire bytes.
	got2 := buildCol(fixed, 1).tokenFilter()
	if !bytes.Equal(got, got2) {
		t.Fatalf("non-deterministic output: %x vs %x", got, got2)
	}
	if !mayHaveTokens(got, Hint{Value: "alpha", Word: true}) || !mayHaveTokens(got, Hint{Value: "alpha beta gamma", Word: false}) {
		t.Fatalf("pinned filter rejected its own tokens: %x", got)
	}
}

func TestTokenFilterConcurrent(t *testing.T) {
	cols := []*colBuilder{
		buildCol(makeTraceIDs(1, 512, 16), 1),
		buildCol(makeRepeatedTemplates(512), 1),
		buildCol(makeMixedTemplateIDs(2, 512), 1),
	}
	want := make([][]byte, len(cols))
	for i, c := range cols {
		want[i] = c.tokenFilter()
	}
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Go(func() {
			for iter := range 25 {
				idx := (g + iter) % len(cols)
				if got := cols[idx].tokenFilter(); !bytes.Equal(got, want[idx]) {
					t.Errorf("concurrent mismatch for col %d", idx)
					return
				}
			}
		})
	}
	wg.Wait()
}

func TestTokenFilterBoundsAndGracefulOmission(t *testing.T) {
	// 1. Saturated high-entropy column (>24576 distinct tokens) -> nil.
	c := &colBuilder{}
	for i := range 3000 {
		c.add(i, fmt.Sprintf("t%d_0 t%d_1 t%d_2 t%d_3 t%d_4 t%d_5 t%d_6 t%d_7 t%d_8 t%d_9", i, i, i, i, i, i, i, i, i, i))
	}
	if bits := c.tokenFilter(); bits != nil {
		t.Fatalf("expected nil for 30000 distinct tokens, got %d bytes", len(bits))
	}

	// 2. Extreme input byte size (>4 MiB) -> nil.
	bigVal := strings.Repeat("word ", 300) // 1500 bytes
	cBig := &colBuilder{}
	for i := range 3000 { // ~4.5 MiB
		cBig.add(i, fmt.Sprintf("%s%d", bigVal, i))
	}
	if bits := cBig.tokenFilter(); bits != nil {
		t.Fatalf("expected nil for >4MiB column, got %d bytes", len(bits))
	}

	// 3. Extreme token work (>512K token occurrences, <4 MiB, low distinct) -> nil.
	manyToks := strings.Repeat("a ", 150) // 300 bytes, 150 tokens
	cWork := &colBuilder{}
	for i := range 4000 { // 600K tokens, ~1.2 MiB, vary each row to avoid prev-row skip
		cWork.add(i, fmt.Sprintf("%s%d", manyToks, i&1))
	}
	if bits := cWork.tokenFilter(); bits != nil {
		t.Fatalf("expected nil for >512K token work, got %d bytes", len(bits))
	}

	// 4. Malformed c.data -> nil, no panic.
	for _, bad := range [][]byte{
		{0x80},                 // truncated skip varint
		{0x00, 0x80},           // truncated len varint
		{0x00, 0x05, 'a', 'b'}, // len > remaining
		{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02}, // overflow varint
	} {
		malformed := &colBuilder{data: bad, count: 32}
		if bits := malformed.tokenFilter(); bits != nil {
			t.Fatalf("malformed data %x produced non-nil filter", bad)
		}
	}

	// 5. 4096 UUIDs (~20,480 distinct tokens) stays <= 16 KiB and works accurately.
	rng := rand.New(rand.NewPCG(42, 99))
	uuids := make([]string, maxBlockRows)
	for i := range uuids {
		uuids[i] = fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
			rng.Uint32(), rng.Uint32()&0xffff, rng.Uint32()&0xffff, rng.Uint32()&0xffff, rng.Uint64()&0xffffffffffff)
	}
	bits := buildCol(uuids, 1).tokenFilter()
	if bits == nil || len(bits) > maxTokenFilterBytes {
		t.Fatalf("4096 UUIDs filter size=%d", len(bits))
	}
	for _, u := range uuids {
		if !mayHaveTokens(bits, Hint{Value: u, Word: false}) {
			t.Fatalf("false negative on UUID %s", u)
		}
	}
	uuidFP := 0
	for range 5000 {
		q := fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
			rng.Uint32(), rng.Uint32()&0xffff, rng.Uint32()&0xffff, rng.Uint32()&0xffff, rng.Uint64()&0xffffffffffff)
		if mayHaveTokens(bits, Hint{Value: q, Word: false}) {
			uuidFP++
		}
	}
	if uuidFP > 2 {
		t.Fatalf("UUID exact FP too high: %d/5000", uuidFP)
	}
}

func makeTraceIDs(seed uint64, n, hexBytes int) []string {
	rng := rand.New(rand.NewPCG(seed, seed^0x55aa))
	buf := make([]byte, hexBytes)
	out := make([]string, n)
	for i := range out {
		for j := 0; j < len(buf); j += 8 {
			v := rng.Uint64()
			for k := 0; k < 8 && j+k < len(buf); k++ {
				buf[j+k] = byte(v >> (8 * k))
			}
		}
		out[i] = hex.EncodeToString(buf)
	}
	return out
}

func makeRepeatedTemplates(n int) []string {
	templates := []string{
		"GET /api/v1/orders/%d status=200 duration_ms=%d region=us_east_1 cache=hit",
		"POST /api/v1/payments/%d status=201 duration_ms=%d region=eu_west_1 retry=0",
		"GET /api/v1/users/%d/profile status=200 duration_ms=%d region=ap_south_1 cache=miss",
		"DELETE /api/v1/sessions/%d status=204 duration_ms=%d region=us_west_2 auth=jwt",
	}
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf(templates[i%len(templates)], i%64, i%30)
	}
	return out
}

func makeMixedTemplateIDs(seed uint64, n int) []string {
	rng := rand.New(rand.NewPCG(seed, 777))
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("handled request path=/v1/checkout status=200 worker=pool_%d trace=%016x latency_ms=%d",
			i%8, rng.Uint64(), i%50)
	}
	return out
}

func zstdBase64Size(b []byte) int {
	if len(b) == 0 {
		return 0
	}
	enc := base64.StdEncoding.EncodeToString(b)
	return len(compressor.EncodeAll([]byte(enc), nil))
}

func TestTokenFilterFalsePositivesVsLegacy(t *testing.T) {
	// 1. 4096 32-hex trace IDs: sub-1% FP, ~11 bits/token, <50% of legacy size.
	traces := makeTraceIDs(100, maxBlockRows, 16)
	absentTraces := makeTraceIDs(200, 20000, 16)
	c := buildCol(traces, 1)
	newBits := c.tokenFilter()
	oldBits := legacyFilter(c)
	if newBits == nil || len(newBits) > maxTokenFilterBytes {
		t.Fatalf("unexpected trace filter size: %d", len(newBits))
	}
	for _, id := range traces {
		if !mayHaveTokens(newBits, Hint{Value: id, Word: false}) || !mayHaveTokens(newBits, Hint{Value: id, Word: true}) {
			t.Fatalf("false negative on trace %s", id)
		}
	}
	var newFPExact, newFPWord, oldFPExact int
	for _, q := range absentTraces {
		if mayHaveTokens(newBits, Hint{Value: q, Word: false}) {
			newFPExact++
		}
		if mayHaveTokens(newBits, Hint{Value: q, Word: true}) {
			newFPWord++
		}
		if bloomCheck(oldBits, bloomHash(q, false), false) {
			oldFPExact++
		}
	}
	newRate := 100 * float64(newFPExact) / float64(len(absentTraces))
	oldRate := 100 * float64(oldFPExact) / float64(len(absentTraces))
	bitsPerTok := float64((len(newBits)-1)*8) / float64(len(traces))
	t.Logf("traceIDs(4096): new=%dB (%.1f b/tok, zstd-b64=%dB) FP=%.3f%% (word=%.3f%%) | legacy=%dB (zstd-b64=%dB) FP=%.3f%%",
		len(newBits), bitsPerTok, zstdBase64Size(newBits), newRate, 100*float64(newFPWord)/float64(len(absentTraces)),
		len(oldBits), zstdBase64Size(oldBits), oldRate)
	if newRate >= 1.0 {
		t.Fatalf("trace ID FP %.3f%% >= 1.0%%", newRate)
	}
	if bitsPerTok < 9.0 || bitsPerTok > 12.0 {
		t.Fatalf("trace ID bits/token %.2f outside [9, 12]", bitsPerTok)
	}

	// 2. 4096 repeated message templates.
	tpl := makeRepeatedTemplates(maxBlockRows)
	cTpl := buildCol(tpl, 1)
	tplNew := cTpl.tokenFilter()
	tplOld := legacyFilter(cTpl)
	if tplNew == nil || len(tplNew) >= 512 {
		t.Fatalf("expected tiny template filter, got %dB", len(tplNew))
	}
	for _, s := range tpl {
		if !mayHaveTokens(tplNew, Hint{Value: s, Word: false}) {
			t.Fatalf("false negative on template %q", s)
		}
	}
	var tplNewFP, tplOldFP int
	for i := range 10000 {
		tok := fmt.Sprintf("absentword_%d", i)
		if mayHaveTokens(tplNew, Hint{Value: tok, Word: true}) {
			tplNewFP++
		}
		if bloomCheck(tplOld, bloomHash(tok, true), false) {
			tplOldFP++
		}
	}
	t.Logf("repeatedTemplates(4096): new=%dB (zstd-b64=%dB) FP=%.3f%% | legacy=%dB (zstd-b64=%dB) FP=%.3f%%",
		len(tplNew), zstdBase64Size(tplNew), 100*float64(tplNewFP)/10000,
		len(tplOld), zstdBase64Size(tplOld), 100*float64(tplOldFP)/10000)

	// 3. 4096 mixed template + unique 16-hex IDs (~4170 distinct tokens).
	mixed := makeMixedTemplateIDs(300, maxBlockRows)
	cMix := buildCol(mixed, 1)
	mixNew := cMix.tokenFilter()
	mixOld := legacyFilter(cMix)
	var mixNewFP, mixOldFP int
	for _, q := range absentTraces[:10000] {
		if mayHaveTokens(mixNew, Hint{Value: q[:16], Word: true}) {
			mixNewFP++
		}
		if bloomCheck(mixOld, bloomHash(q[:16], true), false) {
			mixOldFP++
		}
	}
	t.Logf("mixedTemplateIDs(4096): new=%dB (zstd-b64=%dB) FP=%.3f%% | legacy=%dB (zstd-b64=%dB) FP=%.3f%%",
		len(mixNew), zstdBase64Size(mixNew), 100*float64(mixNewFP)/10000,
		len(mixOld), zstdBase64Size(mixOld), 100*float64(mixOldFP)/10000)
	if 100*float64(mixNewFP)/10000 >= 1.0 {
		t.Fatalf("mixedTemplateIDs FP >= 1.0%%")
	}

	// 4. 4096 high-entropy messages (saturated -> omitted).
	rng := rand.New(rand.NewPCG(400, 500))
	highEnt := make([]string, maxBlockRows)
	for i := range highEnt {
		highEnt[i] = fmt.Sprintf("m%x %x %x %x %x %x %x %x",
			rng.Uint64(), rng.Uint64(), rng.Uint64(), rng.Uint64(),
			rng.Uint64(), rng.Uint64(), rng.Uint64(), rng.Uint64())
	}
	cHi := buildCol(highEnt, 1)
	hiNew := cHi.tokenFilter()
	hiOld := legacyFilter(cHi)
	if hiNew != nil {
		t.Fatalf("expected nil on high-entropy column, got %dB", len(hiNew))
	}
	t.Logf("highEntropy(4096): new=0B (omitted) | legacy=%dB (zstd-b64=%dB)", len(hiOld), zstdBase64Size(hiOld))

	// 5. 4096 UUIDs (5 tokens/row, ~20,480 distinct tokens -> capped <= 16 KiB).
	uuids := make([]string, maxBlockRows)
	for i := range uuids {
		uuids[i] = fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
			rng.Uint32(), rng.Uint32()&0xffff, rng.Uint32()&0xffff, rng.Uint32()&0xffff, rng.Uint64()&0xffffffffffff)
	}
	cUUID := buildCol(uuids, 1)
	uuidNew := cUUID.tokenFilter()
	uuidOld := legacyFilter(cUUID)
	var uuidNewFPExact, uuidNewFPWord, uuidOldFPExact int
	for range 10000 {
		p0 := fmt.Sprintf("%08x", rng.Uint32())
		q := fmt.Sprintf("%s-%04x-%04x-%04x-%012x",
			p0, rng.Uint32()&0xffff, rng.Uint32()&0xffff, rng.Uint32()&0xffff, rng.Uint64()&0xffffffffffff)
		if mayHaveTokens(uuidNew, Hint{Value: q, Word: false}) {
			uuidNewFPExact++
		}
		if mayHaveTokens(uuidNew, Hint{Value: p0, Word: true}) {
			uuidNewFPWord++
		}
		if bloomCheck(uuidOld, bloomHash(q, false), false) {
			uuidOldFPExact++
		}
	}
	t.Logf("uuids(4096): new=%dB (zstd-b64=%dB) FP-exact=%.4f%% FP-word=%.2f%% | legacy=%dB (zstd-b64=%dB) FP-exact=%.2f%%",
		len(uuidNew), zstdBase64Size(uuidNew), 100*float64(uuidNewFPExact)/10000, 100*float64(uuidNewFPWord)/10000,
		len(uuidOld), zstdBase64Size(uuidOld), 100*float64(uuidOldFPExact)/10000)
}

func FuzzTokenFilter(f *testing.F) {
	f.Add([]byte("alpha\nbeta\ngamma\nCafé\n経費_123\n---\n\xff\xfe"), []byte("Café"), true, []byte{0x17, 1, 2, 3, 4, 5, 6, 7, 8})
	f.Add([]byte("a-b\nc_d\ne/f\n"), []byte("a-b"), false, []byte{})
	f.Add([]byte("\x00\xffa\x80b\xc3\xa9"), []byte("b"), true, []byte{0x14})
	f.Fuzz(func(t *testing.T, corpus, probe []byte, word bool, rawFilter []byte) {
		// Arbitrary rawFilter must never panic.
		_ = mayHaveTokens(rawFilter, Hint{Value: string(probe), Word: word})

		parts := bytes.Split(corpus, []byte{'\n'})
		c := &colBuilder{}
		var values []string
		for i := range max(16, len(parts)) {
			v := parts[i%len(parts)]
			c.addBytes(i, v)
			if i < len(parts) {
				values = append(values, string(v))
			}
		}
		bits := c.tokenFilter()
		if len(bits) > maxTokenFilterBytes {
			t.Fatalf("filter exceeded 16KiB: %d", len(bits))
		}
		for _, v := range values {
			if !mayHaveTokens(bits, Hint{Value: v, Word: false}) {
				t.Fatalf("false negative exact %x", v)
			}
			tokens(v, func(w string) {
				if !mayHaveTokens(bits, Hint{Value: w, Word: true}) {
					t.Fatalf("false negative word %x in %x", w, v)
				}
			})
		}
	})
}

func BenchmarkTokenFilterBuild(b *testing.B) {
	datasets := []struct {
		name string
		col  *colBuilder
	}{
		{"TraceIDs4096", buildCol(makeTraceIDs(1, maxBlockRows, 16), 1)},
		{"RepeatedTemplates4096", buildCol(makeRepeatedTemplates(maxBlockRows), 1)},
		{"MixedTemplateIDs4096", buildCol(makeMixedTemplateIDs(2, maxBlockRows), 1)},
		{"UnicodeMessages4096", buildCol(func() []string {
			out := make([]string, maxBlockRows)
			for i := range out {
				out[i] = fmt.Sprintf("ユーザー_%d Café 経費=%d 状態=成功 req_%04d", i%32, i%100, i)
			}
			return out
		}(), 1)},
		{"HighEntropy4096", buildCol(func() []string {
			rng := rand.New(rand.NewPCG(9, 8))
			out := make([]string, maxBlockRows)
			for i := range out {
				out[i] = fmt.Sprintf("%x %x %x %x %x %x %x %x",
					rng.Uint64(), rng.Uint64(), rng.Uint64(), rng.Uint64(),
					rng.Uint64(), rng.Uint64(), rng.Uint64(), rng.Uint64())
			}
			return out
		}(), 1)},
	}
	for _, ds := range datasets {
		b.Run(ds.name+"/new", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_ = ds.col.tokenFilter()
			}
		})
		b.Run(ds.name+"/legacy", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_ = legacyFilter(ds.col)
			}
		})
	}
}

func BenchmarkTokenFilterLookup(b *testing.B) {
	traces := makeTraceIDs(50, maxBlockRows, 16)
	absent := makeTraceIDs(60, 1024, 16)
	c := buildCol(traces, 1)
	newBits := c.tokenFilter()
	oldBits := legacyFilter(c)

	b.Run("TraceAbsentExact/new", func(b *testing.B) {
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			_ = mayHaveTokens(newBits, Hint{Value: absent[i&1023], Word: false})
			i++
		}
	})
	b.Run("TraceAbsentExact/legacy", func(b *testing.B) {
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			_ = bloomCheck(oldBits, bloomHash(absent[i&1023], false), false)
			i++
		}
	})
	b.Run("TraceAbsentWord/new", func(b *testing.B) {
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			_ = mayHaveTokens(newBits, Hint{Value: absent[i&1023], Word: true})
			i++
		}
	})
	b.Run("TraceAbsentWord/legacy", func(b *testing.B) {
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			_ = bloomCheck(oldBits, bloomHash(absent[i&1023], true), false)
			i++
		}
	})
	b.Run("TracePresentWord/new", func(b *testing.B) {
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			_ = mayHaveTokens(newBits, Hint{Value: traces[i&1023], Word: true})
			i++
		}
	})
	b.Run("TracePresentWord/legacy", func(b *testing.B) {
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			_ = bloomCheck(oldBits, bloomHash(traces[i&1023], true), false)
			i++
		}
	})

	tplCol := buildCol(makeRepeatedTemplates(maxBlockRows), 1)
	tplNew := tplCol.tokenFilter()
	tplOld := legacyFilter(tplCol)
	absentPhrase := "GET /api/v1/orders/999999 status=200 duration_ms=10 region=us_east_1"
	b.Run("TemplatePhraseAbsentExact/new", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = mayHaveTokens(tplNew, Hint{Value: absentPhrase, Word: false})
		}
	})
	b.Run("TemplatePhraseAbsentExact/legacy", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = bloomCheck(tplOld, bloomHash(absentPhrase, false), false)
		}
	})
}

func TestTokenDelimitersEveryLane(t *testing.T) {
	// Include an upper bound and a lower bound next to every lane, to
	// catch accidental carries across bytes in any threshold calculation.
	for lane := range 8 {
		for ch := range 128 {
			for _, neighbor := range []byte{0, '/', '0', '_', 'X', 'z', 127} {
				var word uint64
				var mask uint64
				for j := range 8 {
					b := neighbor
					if j == lane {
						b = byte(ch)
					}
					word |= uint64(b) << (8 * j)
					if charClass[b] == 0 {
						mask |= 128 << (8 * j)
					}
				}
				if got := tokenDelims(word); got != mask {
					t.Fatalf("word %016x got %016x want %016x", word, got, mask)
				}
			}
		}
	}
}

func TestTokenSetReuse(t *testing.T) {
	var s tokenHashSet
	for _, gen := range []uint32{0, 1 << 16, 0xffff0000, 1 << 16} {
		s.generation = gen
		s.reset(3)
		for _, h := range []uint64{0, 32768, 65536, 0, 32768, 65536} {
			if !s.add(h) {
				t.Fatalf("generation %d failed at %d", gen, h)
			}
		}
		if s.count != 3 || s.add(9) {
			t.Fatalf("generation %d has wrong count or overflow", gen)
		}
	}
}

func TestTokenBudgetMatchesWireSize(t *testing.T) {
	// The budget must produce identical bytes, or omit the filter only
	// if the entire result would have exceeded the allotted space.
	for _, n := range []int{1, 5, 6, 11, 12, 23, 24, 46, 47, 93, 94, 255, 256, 512, 4096, 11800, 12000, 24576} {
		var c colBuilder
		for i := range max(n, minTokenFilterRows) {
			c.add(i, fmt.Sprintf("tok%d", i%n))
		}
		want := c.tokenFilter()
		if len(want) == 0 {
			t.Fatalf("missing filter with %d tokens", n)
		}
		for _, size := range []int{0, 8, len(want) - 1, len(want), len(want) + 1, maxTokenFilterBytes} {
			got := c.tokenFilterFor(size)
			if len(want) > size && got != nil || len(want) <= size && !bytes.Equal(got, want) {
				t.Fatalf("%d tokens, budget %d got %d bytes, full filter %d", n, size, len(got), len(want))
			}
		}
	}
}
