package textscan

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"
)

// buildRows concatenates rows into a flat text string and monotone ends slice
// starting at 0 without any separator sentinel.
func buildRows(rows []string) (string, []uint32) {
	var total int
	for _, r := range rows {
		total += len(r)
	}
	var b strings.Builder
	b.Grow(total)
	ends := make([]uint32, len(rows)+1)
	for i, r := range rows {
		ends[i] = uint32(b.Len())
		b.WriteString(r)
	}
	ends[len(rows)] = uint32(b.Len())
	return b.String(), ends
}

func refCandidates(text string, ends []uint32, start, end int, needle string) []int {
	var want []int
	for r := start; r < end; r++ {
		if strings.Contains(text[ends[r]:ends[r+1]], needle) {
			want = append(want, r)
		}
	}
	return want
}

func collectCandidates(t *testing.T, ctx context.Context, text string, ends []uint32, start, end int, needle string) ([]int, error) {
	t.Helper()
	var got []int
	err := Candidates(ctx, text, ends, start, end, needle, func(row int) {
		if len(got) > 0 && row <= got[len(got)-1] {
			t.Fatalf("visit called out of strictly ascending order: prev=%d cur=%d", got[len(got)-1], row)
		}
		if row < start || row >= end {
			t.Fatalf("visit called with out-of-range row %d not in [%d,%d)", row, start, end)
		}
		got = append(got, row)
	})
	return got, err
}

func TestCandidatesEdgeCases(t *testing.T) {
	tests := []struct {
		name   string
		rows   []string
		start  int
		end    int
		needle string
	}{
		{
			name:   "empty_rows",
			rows:   nil,
			start:  0,
			end:    0,
			needle: "abc",
		},
		{
			name:   "empty_subrange",
			rows:   []string{"abc", "def"},
			start:  1,
			end:    1,
			needle: "abc",
		},
		{
			name:   "reversed_subrange",
			rows:   []string{"abc", "def"},
			start:  2,
			end:    1,
			needle: "abc",
		},
		{
			name:   "empty_needle",
			rows:   []string{"", "a", "", "bc"},
			start:  0,
			end:    4,
			needle: "",
		},
		{
			name:   "duplicate_offsets_all_empty",
			rows:   []string{"", "", "", ""},
			start:  0,
			end:    4,
			needle: "a",
		},
		{
			name:   "duplicate_offsets_leading_middle_trailing",
			rows:   []string{"", "", "alpha", "", "", "beta", "", "alpha", ""},
			start:  0,
			end:    9,
			needle: "alpha",
		},
		{
			name:   "duplicate_offsets_single_byte",
			rows:   []string{"", "", "x", "", "y", "", "x", ""},
			start:  0,
			end:    8,
			needle: "x",
		},
		{
			name:   "boundary_crossing_must_not_match",
			rows:   []string{"abc", "def", "abcdef", "ab", "cdef", "abcde", "f"},
			start:  0,
			end:    7,
			needle: "cde",
		},
		{
			name:   "overlapping_boundary_crossing_then_valid",
			rows:   []string{"xab", "abab", "ab", "ab", "abab", "ba", "bab"},
			start:  0,
			end:    7,
			needle: "bab",
		},
		{
			name:   "overlapping_same_row_visit_once",
			rows:   []string{"aaaaaa", "abababab", "aa", "aba"},
			start:  0,
			end:    4,
			needle: "aba",
		},
		{
			name:   "exact_row_equals_needle",
			rows:   []string{"exact", "exact", "exac", "xact"},
			start:  0,
			end:    4,
			needle: "exact",
		},
		{
			name:   "subrange_ignores_outside_rows",
			rows:   []string{"needle", "miss", "has needle here", "miss", "needle"},
			start:  1,
			end:    4,
			needle: "needle",
		},
		{
			name:   "subrange_with_boundary_at_start_and_end",
			rows:   []string{"foo", "bar", "foobar", "foo", "bar"},
			start:  1,
			end:    4,
			needle: "foobar",
		},
		{
			name:   "binary_nul_and_invalid_utf8",
			rows:   []string{"\x00\xff\xfe\x80", "\x00\x00\xff", "\xff\xfe\x80\x00", "plain", "\x80\xff\xfe\x80"},
			start:  0,
			end:    5,
			needle: "\xff\xfe\x80",
		},
		{
			name:   "unicode_cjk_cyrillic_emoji_case_sensitive",
			rows:   []string{"経費 精算", "経", "費", "ошибка подключения", "Ошибка подключения", "café 🚀 résumé", "🚀"},
			start:  0,
			end:    7,
			needle: "経費",
		},
		{
			name:   "unicode_emoji",
			rows:   []string{"hello 🚀 world", "🚀", "no emoji", "a\xf0\x9f", "\x9a\x80b"},
			start:  0,
			end:    5,
			needle: "🚀",
		},
		{
			name:   "two_byte_needle",
			rows:   []string{"a", "b", "ab", "ba", "aab", "abb", "b", "a"},
			start:  0,
			end:    8,
			needle: "ab",
		},
		{
			name:   "swar_borrow_false_positive_2byte",
			rows:   []string{strings.Repeat("acba", 16), strings.Repeat("bccd", 16), "real ca here", strings.Repeat("bc", 1), "xxxx"},
			start:  0,
			end:    5,
			needle: "ca",
		},
		{
			name:   "swar_borrow_false_positive_bc",
			rows:   []string{strings.Repeat("bccc", 16), strings.Repeat("cccb", 16), "has bc inside"},
			start:  0,
			end:    3,
			needle: "bc",
		},
		{
			name:   "all_same_byte_needle",
			rows:   []string{"aaa", "aaaa", "aa", "aa", "aaaaa", "baaaab"},
			start:  0,
			end:    6,
			needle: "aaaa",
		},
		{
			name:   "needle_longer_than_all_rows",
			rows:   []string{"abcd", "efgh", "ijkl", "mnop"},
			start:  0,
			end:    4,
			needle: "abcdefgh",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			text, ends := buildRows(tc.rows)
			want := refCandidates(text, ends, tc.start, tc.end, tc.needle)
			got, err := collectCandidates(t, context.Background(), text, ends, tc.start, tc.end, tc.needle)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("got %v, want %v", got, want)
			}
		})
	}

	// Nil context should also work safely.
	text, ends := buildRows([]string{"one", "two", "three"})
	got, err := collectCandidates(t, nil, text, ends, 0, 3, "two")
	if err != nil || !slices.Equal(got, []int{1}) {
		t.Fatalf("nil ctx: got %v, err=%v; want [1], nil", got, err)
	}
}

func TestCandidatesContextCancellation(t *testing.T) {
	t.Run("already_canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		text, ends := buildRows([]string{"hello", "world"})
		called := false
		err := Candidates(ctx, text, ends, 0, 2, "hello", func(int) { called = true })
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if called {
			t.Fatalf("visit should not be called when ctx is already canceled")
		}
	})

	t.Run("canceled_during_dense_visits", func(t *testing.T) {
		rows := make([]string, 20000)
		for i := range rows {
			rows[i] = "match this row please"
		}
		text, ends := buildRows(rows)
		ctx, cancel := context.WithCancel(context.Background())
		visited := 0
		err := Candidates(ctx, text, ends, 0, len(rows), "match", func(int) {
			visited++
			if visited == 100 {
				cancel()
			}
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if visited >= len(rows) {
			t.Fatalf("expected early stop on cancellation, visited all %d rows", visited)
		}
	})

	t.Run("canceled_during_large_sparse_scan", func(t *testing.T) {
		// Create > 2 MiB with a single match near the start that cancels ctx,
		// followed by sparse non-matching chunks.
		rows := make([]string, 30000)
		rows[0] = "trigger_cancel_here"
		filler := strings.Repeat("abcdefghij0123456789", 5) // 100 bytes
		for i := 1; i < len(rows); i++ {
			rows[i] = filler
		}
		text, ends := buildRows(rows)
		ctx, cancel := context.WithCancel(context.Background())
		err := Candidates(ctx, text, ends, 0, len(rows), "trigger_cancel", func(int) {
			cancel()
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
	})

	t.Run("canceled_single_byte_dense", func(t *testing.T) {
		rows := make([]string, 20000)
		for i := range rows {
			rows[i] = "x"
		}
		text, ends := buildRows(rows)
		ctx, cancel := context.WithCancel(context.Background())
		visited := 0
		err := Candidates(ctx, text, ends, 0, len(rows), "x", func(int) {
			visited++
			if visited == 50 {
				cancel()
			}
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if visited >= len(rows) {
			t.Fatalf("expected early stop, visited=%d", visited)
		}
	})
}

// TestAllModesDifferential forces each internal search mode (IndexByte, SWAR,
// Two-Way) independently on identical randomized cases to verify exact parity
// with strings.Index in every mode.
func TestAllModesDifferential(t *testing.T) {
	rng := rand.New(rand.NewPCG(20261225, 1337))
	alphabets := []string{
		"ab",
		"abc",
		"abcd01",
		"etaoinshrdlu0123456789 /:=-\"",
		"\x00\x01\x02\xfe\xffab",
	}

	for _, alpha := range alphabets {
		for trial := range 250 {
			n := rng.IntN(400) + 1
			buf := make([]byte, n)
			for i := range buf {
				buf[i] = alpha[rng.IntN(len(alpha))]
			}
			text := string(buf)

			mLen := rng.IntN(min(32, n)) + 2
			if mLen > n {
				mLen = n
			}
			var needle string
			if trial%2 == 0 {
				// Substring taken from text so matches occur frequently.
				s := rng.IntN(n - mLen + 1)
				needle = text[s : s+mLen]
			} else {
				nb := make([]byte, mLen)
				for i := range nb {
					nb[i] = alpha[rng.IntN(len(alpha))]
				}
				needle = string(nb)
			}

			pos := rng.IntN(n - mLen + 1)
			maxStart := pos + rng.IntN(n-mLen-pos+1)

			want := -1
			if idx := strings.Index(text[pos:maxStart+mLen], needle); idx >= 0 {
				want = pos + idx
			}

			// Mode 1: IndexByte (adaptive)
			var m1 matcher
			m1.init(needle)
			if got := m1.find(text, pos, maxStart); got != want {
				t.Fatalf("adaptive mismatch: alpha=%q needle=%q pos=%d maxStart=%d got=%d want=%d", alpha, needle, pos, maxStart, got, want)
			}

			// Mode 2: SWAR forced (when needle has >= 2 distinct bytes)
			var m2 matcher
			m2.init(needle)
			if m2.b1 != m2.b2 {
				m2.prepareSWAR()
				m2.mode = modeSWAR
				if got := m2.findSWAR(text, pos, maxStart); got != want {
					t.Fatalf("SWAR mismatch: alpha=%q needle=%q pos=%d maxStart=%d got=%d want=%d", alpha, needle, pos, maxStart, got, want)
				}
			}

			// Mode 3: Two-Way forced
			var m3 matcher
			m3.init(needle)
			m3.initTwoWay()
			m3.mode = modeTwoWay
			if got := m3.findTwoWay(text, pos, maxStart); got != want {
				t.Fatalf("TwoWay mismatch: alpha=%q needle=%q pos=%d maxStart=%d got=%d want=%d (crit=%d period=%d periodic=%v)",
					alpha, needle, pos, maxStart, got, want, m3.crit, m3.period, m3.isPeriodic)
			}
		}
	}
}

func TestCandidatesDifferentialRandomized(t *testing.T) {
	rng := rand.New(rand.NewPCG(42, 99999))
	alphabets := []string{
		"a",
		"ab",
		"abc",
		"abcXYZ0123 /:_-\n",
		"\x00\x01\x7f\x80\xc3\xa9\xe7\xb5\x8c\xff",
	}

	for trial := range 600 {
		alpha := alphabets[trial%len(alphabets)]
		numRows := rng.IntN(120) + 1
		rows := make([]string, numRows)
		for i := range rows {
			// Include frequent empty rows (duplicate offsets).
			if rng.IntN(5) == 0 {
				rows[i] = ""
				continue
			}
			rLen := rng.IntN(40) + 1
			b := make([]byte, rLen)
			for j := range b {
				b[j] = alpha[rng.IntN(len(alpha))]
			}
			rows[i] = string(b)
		}

		// Occasionally inject a long block to exercise chunking, resampling, and SWAR.
		if trial%30 == 0 {
			big := make([]byte, 2048)
			for j := range big {
				big[j] = alpha[rng.IntN(len(alpha))]
			}
			rows[rng.IntN(numRows)] = string(big)
		}

		text, ends := buildRows(rows)
		start := rng.IntN(numRows + 1)
		end := start + rng.IntN(numRows-start+1)

		var needle string
		if len(text) > 0 && rng.IntN(3) != 0 {
			nLen := rng.IntN(min(24, len(text))) + 1
			off := rng.IntN(len(text) - nLen + 1)
			needle = text[off : off+nLen]
		} else {
			nLen := rng.IntN(10)
			nb := make([]byte, nLen)
			for j := range nb {
				nb[j] = alpha[rng.IntN(len(alpha))]
			}
			needle = string(nb)
		}

		want := refCandidates(text, ends, start, end, needle)
		got, err := collectCandidates(t, context.Background(), text, ends, start, end, needle)
		if err != nil {
			t.Fatalf("trial %d err: %v", trial, err)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("trial %d mismatch: start=%d end=%d needle=%q got=%v want=%v", trial, start, end, needle, got, want)
		}
	}
}

func TestCandidatesAdversarialWorstCase(t *testing.T) {
	// Each adversarial case must finish in linear time (well under 500ms even
	// on slow CI; on M6 each runs in a few milliseconds) and match exactly.
	cases := []struct {
		name  string
		build func() (string, []uint32, string, []int)
	}{
		{
			name: "repetitive_aaa_miss_long_needle",
			build: func() (string, []uint32, string, []int) {
				row := strings.Repeat("a", 4096)
				rows := make([]string, 256) // 1 MiB
				for i := range rows {
					rows[i] = row
				}
				needle := strings.Repeat("a", 1000) + "b"
				rows[200] = strings.Repeat("a", 1500) + "b" + strings.Repeat("a", 500)
				text, ends := buildRows(rows)
				return text, ends, needle, []int{200}
			},
		},
		{
			name: "repetitive_abab_periodic_needle",
			build: func() (string, []uint32, string, []int) {
				row := strings.Repeat("ab", 2048)
				rows := make([]string, 256) // 1 MiB
				for i := range rows {
					rows[i] = row
				}
				needle := strings.Repeat("ab", 400) + "ba"
				rows[123] = strings.Repeat("ab", 500) + "ba" + strings.Repeat("ab", 100)
				text, ends := buildRows(rows)
				return text, ends, needle, []int{123}
			},
		},
		{
			name: "static_rarity_trap_all_z",
			build: func() (string, []uint32, string, []int) {
				row := strings.Repeat("z", 4096)
				rows := make([]string, 256) // 1 MiB
				for i := range rows {
					rows[i] = row
				}
				needle := "zzzzzzzzzzza" // 'z' is statically rarest, 'a' is absent!
				rows[255] = strings.Repeat("z", 500) + "a"
				text, ends := buildRows(rows)
				return text, ends, needle, []int{255}
			},
		},
		{
			name: "static_rarity_trap_binary_nul",
			build: func() (string, []uint32, string, []int) {
				row := strings.Repeat("\x00", 4096)
				rows := make([]string, 256) // 1 MiB
				for i := range rows {
					rows[i] = row
				}
				needle := "\x00\x00\x00\x00\x00\x00\x00\x00e"
				rows[42] = strings.Repeat("\x00", 20) + "e" + strings.Repeat("\x00", 20)
				text, ends := buildRows(rows)
				return text, ends, needle, []int{42}
			},
		},
		{
			name: "boundary_crossing_flood_1byte_rows",
			build: func() (string, []uint32, string, []int) {
				// 200k 1-byte "a" rows + 1 matching row at end, with 1000-byte "a...a" needle.
				rows := make([]string, 200_001)
				for i := 0; i < 200_000; i++ {
					rows[i] = "a"
				}
				needle := strings.Repeat("a", 1000)
				rows[200_000] = needle
				text, ends := buildRows(rows)
				return text, ends, needle, []int{200_000}
			},
		},
		{
			name: "boundary_crossing_flood_long_rows",
			build: func() (string, []uint32, string, []int) {
				// Every row has length >= len(needle) and creates a fake match across
				// EVERY row boundary, with no valid match inside any row except the last.
				needle := strings.Repeat("a", 500)
				half := strings.Repeat("a", 499)
				row := half + "b" + half     // length 999 >= 500; boundary has 998 'a's!
				rows := make([]string, 1001) // ~1 MiB
				for i := 0; i < 1000; i++ {
					rows[i] = row
				}
				rows[1000] = "x" + needle + "y"
				text, ends := buildRows(rows)
				return text, ends, needle, []int{1000}
			},
		},
		{
			name: "chunk_boundary_spanning_match",
			build: func() (string, []uint32, string, []int) {
				// Put a match straddling the exact ctxCheckBytes (512 KiB) boundary.
				prefix := strings.Repeat("a", ctxCheckBytes-5)
				row := prefix + "TARGET_ACROSS_CHUNK" + strings.Repeat("b", 100)
				text, ends := buildRows([]string{row})
				return text, ends, "TARGET_ACROSS_CHUNK", []int{0}
			},
		},
		{
			name: "needle_larger_than_chunk",
			build: func() (string, []uint32, string, []int) {
				needle := strings.Repeat("xy", 300_000) + "Z" // > 512 KiB
				rows := []string{
					strings.Repeat("xy", 400_000),
					"prefix" + needle + "suffix",
				}
				text, ends := buildRows(rows)
				return text, ends, needle, []int{1}
			},
		},
		{
			name: "fibonacci_word_periodic_structure",
			build: func() (string, []uint32, string, []int) {
				a, b := "a", "ab"
				for len(b) < 20000 {
					a, b = b, b+a
				}
				rows := []string{b, b, b[:len(b)-1] + "c"}
				needle := a + "c"
				text, ends := buildRows(rows)
				want := refCandidates(text, ends, 0, len(rows), needle)
				return text, ends, needle, want
			},
		},
		{
			name: "mid_scan_distribution_shift",
			build: func() (string, []uint32, string, []int) {
				// First half has 'z' frequently (triggering resample to 'q', which is
				// absent in the first half), then second half floods 'q' to exercise
				// post-resample transition from IndexByte -> SWAR -> Two-Way.
				var rows []string
				for range 20 {
					rows = append(rows, strings.Repeat("z", 4096))
				}
				for range 20 {
					rows = append(rows, strings.Repeat("q", 4096))
				}
				needle := "zzzzqqqqzzzzqqqqzzzzqqqqzzzzqqqqX"
				rows = append(rows, "prefix"+needle+"suffix")
				text, ends := buildRows(rows)
				return text, ends, needle, []int{len(rows) - 1}
			},
		},
		{
			name: "all_same_byte_common_needle_fallback",
			build: func() (string, []uint32, string, []int) {
				row := strings.Repeat("e", 100) + "x"
				rows := make([]string, 2000)
				for i := range rows {
					rows[i] = row
				}
				needle := strings.Repeat("e", 120)
				rows[1999] = strings.Repeat("e", 150)
				text, ends := buildRows(rows)
				return text, ends, needle, []int{1999}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			text, ends, needle, want := tc.build()
			t0 := time.Now()
			got, err := collectCandidates(t, context.Background(), text, ends, 0, len(ends)-1, needle)
			elapsed := time.Since(t0)
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("got %v, want %v", got, want)
			}
			if elapsed > 2*time.Second {
				t.Fatalf("adversarial case took %v (possible superlinear blowup)", elapsed)
			}
		})
	}
}

func FuzzCandidates(f *testing.F) {
	f.Add("hello\nworld\nhello world", uint8(3), "world", 0, 3)
	f.Add("ababababab", uint8(5), "baba", 0, 5)
	f.Add("\x00\xff\xfe\x00\xff", uint8(4), "\xff\xfe", 0, 4)
	f.Add("経費精算テスト", uint8(3), "経費", 0, 3)
	f.Add("aaaaaaaaaa", uint8(5), "aaa", 1, 4)
	f.Add("", uint8(3), "x", 0, 3)
	f.Add("abcdef", uint8(6), "cde", 0, 6)
	f.Add("zzzzzzza", uint8(2), "zzza", 0, 2)

	f.Fuzz(func(t *testing.T, raw string, rowCount uint8, needle string, start, end int) {
		nRows := int(rowCount)%32 + 1
		ends := make([]uint32, nRows+1)
		// Partition raw into nRows monotone slices (including empty rows).
		pos := 0
		for i := 0; i < nRows; i++ {
			ends[i] = uint32(pos)
			if pos < len(raw) {
				// Deterministic split derived from bytes and index.
				step := (int(raw[pos]) + i) % (len(raw) - pos + 1)
				if i == nRows-1 {
					pos = len(raw)
				} else {
					pos += step
				}
			}
		}
		ends[nRows] = uint32(pos)

		if start < 0 {
			start = -start
		}
		if end < 0 {
			end = -end
		}
		start %= nRows + 1
		end %= nRows + 1
		if start > end {
			start, end = end, start
		}

		want := refCandidates(raw, ends, start, end, needle)
		got, err := collectCandidates(t, context.Background(), raw, ends, start, end, needle)
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("mismatch for needle=%q start=%d end=%d ends=%v: got=%v want=%v",
				needle, start, end, ends, got, want)
		}
	})
}

// ---------- Benchmarks ----------

type benchDataset struct {
	name string
	text string
	ends []uint32
	rows int
}

func genMixedLogs10MB() benchDataset {
	rng := rand.New(rand.NewPCG(20261225, 4242))
	var rows []string
	var total int
	const targetBytes = 10 << 20 // 10 MiB

	for i := 0; total < targetBytes; i++ {
		x := rng.Uint32()
		user := x % 100000
		var s string
		switch {
		case i%4000 == 0:
			s = fmt.Sprintf(`{"level":"error","err":"connection reset by peer","upstream":"10.2.%d.%d:8080","trace":"%016x","retry":%d}`, x%255, (x>>8)%255, rng.Uint64(), i%5)
		case i%1500 == 0:
			s = fmt.Sprintf("https://checkout.internal.example.org/api/v2/orders/%d/payments/capture?currency=EUR&idempotency_key=%016x", user, rng.Uint64())
		case i%500 == 0:
			s = fmt.Sprintf("panic: runtime error: invalid memory address or nil pointer dereference\n\tgithub.com/acme/svc/api.(*Server).HandleOrder(0xc000%04x, %d)\n\t/src/api/server.go:214 +0x1a4\n\tnet/http.HandlerFunc.ServeHTTP(0x%08x)", x%65535, user, x)
		case i%100 == 0:
			s = fmt.Sprintf(`{"ts":"2026-12-25T10:00:00Z","msg":"upstream deadline exceeded on attempt %d","order_id":%d,"trace":"%016x","region":"eu-central"}`, i%4+1, user, rng.Uint64())
		case i%20 == 0:
			s = fmt.Sprintf("エラー: 経費 精算 タイムアウト 注文 %d — café résumé — ошибка узла %d", user, x%500)
		case i%17 == 0:
			s = "" // missing/empty row (duplicate offset)
		case i%3 == 0:
			s = fmt.Sprintf("GET /api/v1/catalog/%d/items?sort=price&locale=en_US HTTP/1.1 200 %dms agent=web-frontend/%d.%d", user, 5+x%400, x%5, (x>>4)%20)
		default:
			s = fmt.Sprintf("Payment authorization completed for order %d in session %012x (attempt %d, local inventory reserved)", user, rng.Uint64()&0xffffffffffff, x%3+1)
		}
		rows = append(rows, s)
		total += len(s)
	}
	text, ends := buildRows(rows)
	return benchDataset{name: "mixed_10MB", text: text, ends: ends, rows: len(rows)}
}

func BenchmarkCandidates10MB(b *testing.B) {
	ds := genMixedLogs10MB()

	queries := []struct {
		name   string
		needle string
	}{
		{"sparse_absent_phrase", "nonexistent_rare_error_xyz"},
		{"sparse_conn_reset", "connection reset by peer"},
		{"sparse_url_capture", "/payments/capture?currency=EUR"},
		{"sparse_long_panic_gt32", "invalid memory address or nil pointer dereference"},
		{"sparse_stack_frame", "(*Server).HandleOrder"},
		{"medium_deadline_exceeded", "deadline exceeded"},
		{"unicode_jp_keihi", "経費 精算"},
		{"unicode_ru_oshibka", "ошибка узла"},
		{"common_order", "order"},
		{"common_200", "200"},
		{"common_http", "HTTP/1.1"},
		{"single_byte_rare", "Q"},
		{"single_byte_common", "/"},
	}

	ctx := context.Background()
	for _, q := range queries {
		// Verify exact match count before benchmarking.
		wantCount := 0
		for r := 0; r < ds.rows; r++ {
			if strings.Contains(ds.text[ds.ends[r]:ds.ends[r+1]], q.needle) {
				wantCount++
			}
		}
		gotCount := 0
		if err := Candidates(ctx, ds.text, ds.ends, 0, ds.rows, q.needle, func(int) { gotCount++ }); err != nil {
			b.Fatalf("%s: err %v", q.name, err)
		}
		if gotCount != wantCount {
			b.Fatalf("%s: got %d want %d", q.name, gotCount, wantCount)
		}

		b.Run(q.name+"/textscan", func(b *testing.B) {
			b.SetBytes(int64(len(ds.text)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				hits := 0
				if err := Candidates(ctx, ds.text, ds.ends, 0, ds.rows, q.needle, func(int) { hits++ }); err != nil {
					b.Fatal(err)
				}
				if hits != wantCount {
					b.Fatalf("hits=%d want=%d", hits, wantCount)
				}
			}
		})

		b.Run(q.name+"/per_row_contains", func(b *testing.B) {
			b.SetBytes(int64(len(ds.text)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				hits := 0
				for r := 0; r < ds.rows; r++ {
					if strings.Contains(ds.text[ds.ends[r]:ds.ends[r+1]], q.needle) {
						hits++
					}
				}
				if hits != wantCount {
					b.Fatalf("hits=%d want=%d", hits, wantCount)
				}
			}
		})
	}
}

func BenchmarkAdversarial10MB(b *testing.B) {
	ctx := context.Background()

	// 10 MiB repetitive 'a' with long needle "aaa...ab"
	rowA := strings.Repeat("a", 4096)
	rowsA := make([]string, 2560)
	for i := range rowsA {
		rowsA[i] = rowA
	}
	textA, endsA := buildRows(rowsA)
	needleA := strings.Repeat("a", 200) + "b"

	b.Run("repetitive_aaa_miss/textscan", func(b *testing.B) {
		b.SetBytes(int64(len(textA)))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = Candidates(ctx, textA, endsA, 0, len(rowsA), needleA, func(int) {})
		}
	})
	b.Run("repetitive_aaa_miss/per_row_contains", func(b *testing.B) {
		b.SetBytes(int64(len(textA)))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for r := 0; r < len(rowsA); r++ {
				_ = strings.Contains(textA[endsA[r]:endsA[r+1]], needleA)
			}
		}
	})

	// 10 MiB repetitive "ab" with periodic needle "abab...ba"
	rowAB := strings.Repeat("ab", 2048)
	rowsAB := make([]string, 2560)
	for i := range rowsAB {
		rowsAB[i] = rowAB
	}
	textAB, endsAB := buildRows(rowsAB)
	needleAB := strings.Repeat("ab", 100) + "ba"

	b.Run("repetitive_abab_miss/textscan", func(b *testing.B) {
		b.SetBytes(int64(len(textAB)))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = Candidates(ctx, textAB, endsAB, 0, len(rowsAB), needleAB, func(int) {})
		}
	})
	b.Run("repetitive_abab_miss/per_row_contains", func(b *testing.B) {
		b.SetBytes(int64(len(textAB)))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for r := 0; r < len(rowsAB); r++ {
				_ = strings.Contains(textAB[endsAB[r]:endsAB[r+1]], needleAB)
			}
		}
	})
}
