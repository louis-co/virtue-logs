package store

import (
	"fmt"
	"strings"
	"sync"
	"testing"
)

func buildLiteralBlock(t testing.TB, n int, cached bool) *ColumnBlock {
	t.Helper()
	var c colBuilder
	for i := range n {
		if i%37 != 0 {
			c.add(i, fmt.Sprintf("tracé-%016x-%08d%.*s", i*33, i, i%7, "suffix"))
		}
	}
	d, err := decodeValues(c.data, n)
	requireOK(t, err)
	if d.values.text == nil {
		t.Fatal("not a text column")
	}
	if cached {
		d.reserveMasks()
	}
	return &ColumnBlock{ctx: t.Context(), loaded: &loadedColumns{n: 1, name: [2]string{"event"}, v: [2]Vector{d.values}}}
}

func TestLiteralIndex(t *testing.T) {
	for _, n := range []int{127, 128, 131, 1024, 4096} {
		b := buildLiteralBlock(t, n, true)
		v := b.loaded.v[0]
		if (n >= 128) != (v.literals != nil) {
			t.Fatal(n)
		}
		if v.literals == nil {
			continue
		}
		if v.literals.words != nil {
			t.Fatal("eager allocation")
		}
		var wg sync.WaitGroup
		for offset := range 8 {
			wg.Go(func() {
				for i := offset; i < n; i += 8 {
					if s := v.At(i); s != "" && !v.literals.possible(v.text, s) {
						t.Errorf("missed %q", s)
					}
				}
			})
		}
		wg.Wait()
		for _, term := range []ColumnTest{
			{Field: "event", Literal: v.At(1), StringExact: true, Accept: func(s string) bool { return s == v.At(1) }},
			{Field: "event", Literal: "tracé-", Accept: func(s string) bool { return strings.HasPrefix(s, "tracé-") }},
			{Field: "event", StringExact: true, Accept: func(s string) bool { return s == "" }},
			{Field: "event", Literal: "no such value", StringExact: true, Accept: func(s string) bool { return s == "no such value" }},
		} {
			for _, sel := range []Selection{{end: n}, {start: 3, end: n - 2}, {indices: []int{0, 1, 37, 91, 93}, end: 5}} {
				var want int
				for i := range sel.Len() {
					if term.Accept(v.At(sel.At(i))) {
						want++
					}
				}
				got, err := b.CountMatches(sel, []ColumnTest{term})
				if err != nil || got != want {
					t.Fatalf("%d rows, %q: got %d want %d, %v", n, term.Literal, got, want, err)
				}
			}
		}
	}
}
