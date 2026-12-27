package predicate

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

func TestTemplatePredicateProof(t *testing.T) {
	// The compiled matcher is also the row oracle. Exercise digit-word
	// boundaries, punctuation, quoted strings, template exceptions and
	// Unicode. A regex prefix by itself is not evidence of invariance.
	tenant := logdata.Tenant{Account: 33}
	db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true, CacheBytes: 8 << 20, CacheMisses: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	start := time.Now().Add(-time.Minute).UnixNano()
	rows := make([]logdata.Row, 4096)
	msg := []string{"GET /cart/%d approval needed", "api%d deadline exceeded", "deadline exceeded%d", "λ %dλ /http", "樓宇 λ.запись #%d", "order.%d/deadline exceeded"}
	for i := range rows {
		text := fmt.Sprintf(msg[i%len(msg)], i)
		if i%47 == 0 {
			text = fmt.Sprintf("trace "+strings.Repeat("0", 32)+"%d failure", i)
		}
		if i == 24 {
			text = "deadline exceeded"
		}
		if i == 115 {
			text = "api " + strings.Repeat("123.", 24) + "!"
		}
		at := start + int64(i)
		rows[i] = logdata.Row{Time: at, Fields: map[string]string{"_time": logdata.FormatTime(at), "_stream": "{}", "_stream_id": logdata.StreamID(tenant, "{}"), "_msg": text}}
	}
	if err = db.Write(t.Context(), tenant, rows); err != nil {
		t.Fatal(err)
	}
	if err = db.Flush(); err != nil {
		t.Fatal(err)
	}
	var stats store.ScanStats
	err = db.Scan(t.Context(), tenant, store.ScanOptions{Details: true, Stats: &stats}, func([]logdata.Row) error { return nil })
	if err != nil || !slices.ContainsFunc(stats.Columns, func(c store.ColumnStats) bool { return c.Name == "_msg" && c.Kind == "template" }) {
		t.Fatal("fixture not templated", err, stats)
	}
	for _, tc := range []struct {
		expr  string
		proof bool
	}{
		{"\"deadline exceeded\"", true}, {"_msg:=\"deadline exceeded\"", true}, {"api", true}, {"λ", true}, {"\"樓宇 λ.запись\"", true}, {"\".\"", true},
		{"\"api1\"", false}, {"\"deadline exceeded2\"", false}, {"~\"api[13]\"", false}, {"i(GET)", false}, {"\"api\"*", false}, {"*eadline*", false},
		{"failure", true}, {"\"cart\"", true}, {"_msg:=\"!\"", true},
	} {
		f := mustCompile(t, tc.expr, ql.Env{})
		if len(f.ScanTests) != 1 || f.ScanTests[0].DigitInvariant != tc.proof {
			t.Fatalf("proof %s %+v", tc.expr, f.ScanTests)
		}
		for range 2 {
			var got, want []int
			for i, r := range rows {
				if f.Match(r) {
					want = append(want, i)
				}
			}
			err = db.ScanBlocks(t.Context(), tenant, store.ScanOptions{Hints: f.Hints}, func(b *store.ColumnBlock) error {
				s, e := b.SelectTime(0, 0)
				if e != nil {
					return e
				}
				s, e = b.Match(s, f.ScanTests)
				if e != nil {
					return e
				}
				v, e := b.Column("_msg")
				if e != nil {
					return e
				}
				for k := range s.Len() {
					i := s.At(k)
					if v.At(i) != rows[i].Fields["_msg"] {
						t.Fatalf("projection exposed a template at %d", i)
					}
					got = append(got, i)
				}
				return nil
			})
			if err != nil || !slices.Equal(got, want) {
				t.Fatalf("%s: %d vs %d, %v", tc.expr, len(got), len(want), err)
			}
		}
	}
}
