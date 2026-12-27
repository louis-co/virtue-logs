package search

import (
	"reflect"
	"testing"

	"github.com/louis-co/open-vlogs/internal/ql"
)

func BenchmarkOrderedColumns(b *testing.B) {
	for _, mode := range []struct {
		name  string
		cache int64
	}{{"cached", 32 << 20}, {"decode", -1}} {
		b.Run(mode.name, func(b *testing.B) {
			db := benchColumnData(b, "service", 8192, mode.cache)
			for _, tc := range []struct{ name, q string }{
				{"earliest", "service:* | first 10 (_time) | keep service"},
				{"latest", "level:=info | sort by (_time) desc | limit 100"},
				{"numeric", "* | first 10 (duration_ms desc)"},
				{"projected", "* | sort (duration_ms) desc | limit 10 | keep seq"},
				{"labels", "* | first 10 (service) | keep user_id"},
				{"monotone", "* | last 10 (seq)"},
				{"mixed", "* | first 10 (duration_ms desc,service) | keep seq"},
			} {
				b.Run(tc.name, func(b *testing.B) {
					req := Request{Tenant: customer, Now: fixed, Query: tc.q}
					run := func(src Source) (ql.Result, uint64) {
						p, err := Compile(b.Context(), src, req)
						if err != nil {
							b.Fatal(err)
						}
						result, err := p.Collect()
						if err != nil {
							b.Fatal(err)
						}
						return result, p.Stats.ValuesRead
					}
					want, _ := run(originalRows{db})
					warm, _ := run(db)
					if !reflect.DeepEqual(want, warm) {
						b.Fatal("different page", tc.q)
					}
					var got ql.Result
					var values uint64
					b.ReportAllocs()
					for b.Loop() {
						got, values = run(db)
					}
					if !reflect.DeepEqual(got, want) {
						b.Fatal("changed page", tc.q)
					}
					b.ReportMetric(float64(values), "values/op")
				})
			}
		})
	}
}
