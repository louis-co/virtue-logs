package store

import (
	"bytes"
	"fmt"
	"maps"
	"os"
	"slices"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func streamRows(n int, unique bool) []logdata.Row {
	rows := make([]logdata.Row, n)
	for i := range rows {
		r := testRow(tenantA, testTime.UnixNano()+int64(i), fmt.Sprintf("event %d", i))
		r.Fields["app"] = []string{"web", "search", "api"}[i%3]
		host := i % 16
		if unique {
			host = i
		}
		r.Fields["host.id"] = fmt.Sprintf("host-%06d", host)
		r.Fields["env"] = "prod"
		r.Fields["_stream"] = logdata.Stream(r.Fields, []string{"host.id", "app", "env"})
		r.Fields["_stream_id"] = logdata.StreamID(tenantA, r.Fields["_stream"])
		rows[i] = r
	}
	return rows
}

func TestLabelProofRejectsShadowing(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(map[string]string)
	}{
		{"shadow", func(f map[string]string) { f["app"] = "unrelated" }},
		{"missing", func(f map[string]string) { delete(f, "host.id") }},
		{"sparse", func(f map[string]string) { f["_stream"] = logdata.Stream(f, []string{"app", "host.id"}) }},
		{"escaped", func(f map[string]string) {
			f["app"] = "a\"b"
			f["_stream"] = logdata.Stream(f, []string{"app", "env", "host.id"})
		}},
		{"separator", func(f map[string]string) {
			f["app"] = "x\",different=\"injected"
			f["_stream"] = "{app=\"" + f["app"] + "\",env=\"prod\",host.id=\"" + f["host.id"] + "\"}"
		}},
		{"invalid", func(f map[string]string) { f["_stream"] = "{not canonical}" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := streamRows(512, false)
			tc.edit(rows[len(rows)-1].Fields)
			w, err := createPart(t.TempDir())
			requireOK(t, err)
			defer w.abort()
			requireOK(t, w.append(tenantA, rows))
			if len(w.blocks[0].labels) > 0 {
				t.Fatal("accepted a changed label")
			}
		})
	}
}

func TestDerivedStreamProjection(t *testing.T) {
	for _, unique := range []bool{false, true} {
		t.Run(fmt.Sprint(unique), func(t *testing.T) {
			dir := t.TempDir()
			o := testOptions()
			o.CacheBytes, o.CacheMisses = 8<<20, 1
			db := openTest(t, dir, o)
			rows := streamRows(8192, unique)
			for i := 0; i < len(rows); i += 4096 {
				requireOK(t, db.Write(t.Context(), tenantA, rows[i:i+4096]))
				requireOK(t, db.Flush())
			}
			p := db.days["20261225"]
			_, err := db.rewrite(t.Context(), p, p.parts, nil, nil, true)
			requireOK(t, err)
			requireOK(t, db.Close())
			db = openTest(t, dir, o)
			p = db.days["20261225"]
			for _, pkg := range p.parts {
				raw, err := os.ReadFile(pkg.path)
				requireOK(t, err)
				_, err = VerifyPart(t.Context(), bytes.NewReader(raw), int64(len(raw)), p.day)
				requireOK(t, err)
				for _, b := range pkg.blocks {
					if !slices.Equal(b.labels, []string{"app", "env", "host.id"}) || indexColumn(t, b, "_stream").codec != indexStream {
						t.Fatal("lost derivation", b.labels)
					}
				}
			}
			for _, cols := range [][]string{nil, {"_stream"}, {"_stream_id"}, {"_stream", "app"}, {"host.id", "_time"}} {
				opts := ScanOptions{Columns: cols}
				got := readTest(t, db, tenantA, opts)
				if len(got) != len(rows) {
					t.Fatal(len(got))
				}
				for i, r := range rows {
					want := maps.Clone(r.Fields)
					if cols != nil {
						maps.DeleteFunc(want, func(k, v string) bool { return !slices.Contains(cols, k) })
					}
					if !maps.Equal(got[i].Fields, want) {
						t.Fatalf("projection %v row %d: %#v vs %#v", cols, i, got[i].Fields, want)
					}
				}
				n := 0
				err = db.ScanBlocks(t.Context(), tenantA, opts, func(b *ColumnBlock) error {
					s, err := b.SelectTime(0, 0)
					if err != nil {
						return err
					}
					visible, err := b.Rows(s, cols, false)
					if err != nil {
						return err
					}
					for _, r := range visible {
						if !maps.Equal(r.Fields, got[n].Fields) {
							t.Fatalf("column projection row %d: %v vs %v", n, r, got[n])
						}
						n++
					}
					return nil
				})
				requireOK(t, err)
				if n != len(rows) {
					t.Fatal(n)
				}
			}
			err = db.ScanBlocks(t.Context(), tenantA, ScanOptions{}, func(b *ColumnBlock) error {
				test := ColumnTest{Field: "_stream", Accept: func(string) bool { t.Fatal("unnecessary stream reconstruction"); return false }, Labels: []ColumnTest{
					{Field: "app", Accept: func(s string) bool { return s == "api" }},
					{Field: "_msg", Accept: func(s string) bool { return s == "" }},
				}}
				s, err := b.SelectTime(0, 0)
				if err != nil {
					return err
				}
				s, err = b.Match(s, []ColumnTest{test})
				if err != nil {
					return err
				}
				if s.Len() < 1365 || s.Len() > 1366 {
					t.Fatal(s.Len())
				}
				return nil
			})
			requireOK(t, err)
		})
	}
}
