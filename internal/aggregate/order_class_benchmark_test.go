package aggregate

import (
	"fmt"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

// Include compiled reduction and warm column selection, excluding ingest
// and the first column decoding. Check both extrema on every pass.
func BenchmarkDictionaryURLExtrema(b *testing.B) {
	address := func(i int) string { return fmt.Sprintf("https://www.example.invalid/page/%03d", i) }
	rows := make([]logdata.Row, 2048)
	for i := range rows {
		rows[i] = makeRow(testBaseTime.UnixNano()+int64(i), map[string]string{"url": address(i * 73 % 128)})
	}
	db := openTestStore(b, rows, nil, nil)
	lo, hi := address(0), address(127)
	run := func() {
		st, err := Compile("stats min(url) lo, max(url) hi", ql.Env{})
		if err != nil || st.ConsumeColumns == nil {
			b.Fatal("compile column reducer", err)
		}
		err = db.ScanBlocks(b.Context(), testTenant, store.ScanOptions{}, func(block *store.ColumnBlock) error {
			s, err := block.SelectTime(0, 0)
			if err != nil {
				return err
			}
			return st.ConsumeColumns(block, s)
		})
		if err != nil {
			b.Fatal(err)
		}
		got, err := st.Finish()
		if err != nil || len(got) != 1 || got[0].Fields["lo"] != lo || got[0].Fields["hi"] != hi {
			b.Fatalf("extrema %v, error %v", got, err)
		}
	}
	err := db.ScanBlocks(b.Context(), testTenant, store.ScanOptions{}, func(block *store.ColumnBlock) error {
		v, err := block.Column("url")
		if err != nil {
			return err
		}
		if v.Codes() == nil {
			return fmt.Errorf("expected dictionary for url")
		}
		return nil
	})
	if err != nil {
		b.Fatal(err)
	}
	run()
	b.ReportAllocs()
	for b.Loop() {
		run()
	}
}
