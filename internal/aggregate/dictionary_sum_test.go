package aggregate_test

import (
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/store"
)

func alignedRows(start int64, n int, vals []string, misalign bool) []ql.Row {
	rows := timeRows(start, n)
	for i, r := range rows {
		j := i % 4
		if misalign && i%41 == 40 {
			j = 3 - j
		}
		v := vals[j]
		if v == "" {
			delete(r.Fields, "slot")
		} else {
			r.Fields["slot"] = v
		}
	}
	return rows
}

func writeAligned(t testing.TB, db *store.DB, rows []ql.Row, packed bool) {
	t.Helper()
	var err error
	if packed {
		err = db.WritePacked(t.Context(), timeTenant, packTimeRows(rows))
	} else {
		err = db.WriteStrict(t.Context(), timeTenant, rows)
	}
	if err != nil {
		t.Fatal(err)
	}
}

func TestNumericDictionarySums(t *testing.T) {
	now := time.Unix(0, 0).UTC()
	for i, tc := range []struct {
		nums     []string
		mismatch bool
	}{
		{[]string{"1", "2", "3", "4"}, false},
		{[]string{"-1", "1_000", "65535", "-65535"}, false},
		{[]string{"1", "invalid", "3", "4"}, false},
		{[]string{"", "1", "-1", "bad"}, false},
		{[]string{"01", "2", "3", "4"}, true},
		{[]string{"3.25", "0.1", "3.5", "0.01"}, false},
		{[]string{"9007199254740992", "-1", "1", "-9007199254740992"}, false},
		{[]string{"9999999999", "-0", "1ms", "4KiB"}, true},
	} {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			db := timeStore(t, now)
			// Establish non-integral and boundary totals in a preceding
			// block so a later aligned one must fall back before any write.
			for _, prefix := range []bool{false, true} {
				if prefix {
					writeAligned(t, db, alignedRows(-int64(15*time.Hour), 103, []string{"4", "0.125", "9007199254740992", "0.1"}, false), false)
					if err := db.Flush(); err != nil {
						t.Fatal(err)
					}
				}
				writeAligned(t, db, alignedRows(int64(time.Hour), 4103, tc.nums, tc.mismatch), false)
				if err := db.Flush(); err != nil {
					t.Fatal(err)
				}
				writeAligned(t, db, alignedRows(0, 999, tc.nums, tc.mismatch), true)
				for _, q := range []string{
					"* | stats by (app) count() n, sum(slot) units, avg(slot) a, rate_sum(slot) rate, count(slot) valid",
					"* | stats sum(slot) total, avg(slot) mean",
					"status:=success | stats by (app) count() n, sum(slot) units, avg(slot) mean",
					"* | stats by (slot) sum(slot) total",
				} {
					assertTimeQuery(t, db, search.Request{Query: q, Now: now})
				}
			}
		})
	}
}

func BenchmarkNumericDictionarySums(b *testing.B) {
	now := time.Unix(0, 0).UTC()
	for _, tc := range []struct {
		name, query string
		mismatch    bool
	}{
		{"aligned", "* | by (app) count() n, sum(slot) total", false},
		{"unrelated", "* | by (app) count() n, sum(slot) total", true},
		{"ungrouped", "* | stats sum(slot) total, avg(slot) mean", false},
		{"sparse", "status:=success | by (app) count() n, sum(slot) total", false},
	} {
		db := timeStore(b, now)
		for i := range 4 {
			writeAligned(b, db, alignedRows(int64(time.Duration(i*8)*time.Hour), 4096, []string{"1", "2", "3", "4"}, tc.mismatch), false)
		}
		if err := db.Flush(); err != nil {
			b.Fatal(err)
		}
		req := search.Request{Query: tc.query, Now: now}
		want := assertTimeQuery(b, db, req)
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			var got ql.Result
			for b.Loop() {
				got, _ = timeQuery(b, db, req)
			}
			if !reflect.DeepEqual(got, want) {
				b.Fatal("different sums")
			}
		})
	}
}
