package aggregate

import (
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

func TestSameOrderClass(t *testing.T) {
	// Empty values do not change the order class. Distinct values with
	// mixed comparison rules must keep their original row order.
	classes := [][]string{
		{"1", "-1", "+004", "-9223372036854775808", "9223372036854775807"},
		{"9223372036854775808", "18446744073709551615"},
		{"1_000", "-0.5", "1.5KiB", "2h3m", "0x2p1", "+Inf", "+9223372036854775808", "18446744073709551616"},
		{"2026-12-01T00:00:00Z", "2026-12-01T00:00:00.000000001Z", "2026-12-01T02:00:00+02:00"},
		{"127.0.0.1", "::1", "fe80::1%en0", "2001:db8::abc"},
		{"https://example.invalid/03?q=1", "host2", "host0002", "1.2.3", "NaN", "2026-12-01", "数字"},
	}
	for i, group := range classes {
		for _, anchor := range group {
			var base ql.OrderClass
			if !sameOrderClass(&base, "") || base != 0 || !sameOrderClass(&base, anchor) || base == 0 {
				t.Fatalf("cannot select class for %q", anchor)
			}
			before := base
			for j, other := range classes {
				for _, value := range other {
					if !sameOrderClass(&base, "") || sameOrderClass(&base, value) != (i == j) || base != before {
						t.Fatalf("eligibility changed for anchor %q and %q", anchor, value)
					}
				}
			}
		}
	}
}

func TestOrderClassDictionaryExtrema(t *testing.T) {
	// The repeated "0" in the mixed column changes the minimum versus
	// processing only first appearances of "0", "-" and "+1".
	rows := make([]logdata.Row, 512)
	for i := range rows {
		rows[i] = makeRow(testBaseTime.UnixNano()+int64(i), map[string]string{
			"mixed":  [...]string{"0", "-", "+1", "0"}[i%4],
			"node":   [...]string{"host002", "host2", "host110", "host0110"}[i%4],
			"ip":     [...]string{"2001:db8:8::ff", "2001:db8:8::100", "2001:db8:8::1"}[i%3],
			"amount": [...]string{"0.000", "0.0", "25.255", "25.2550"}[i%4],
			"stamp":  [...]string{"2026-01-02T01:00:00+01:00", "2026-01-02T00:00:00Z", "2026-01-02T00:00:00.000000001Z"}[i%3],
		})
	}
	db := openTestStore(t, rows, nil, nil)
	checked := 0
	err := db.ScanBlocks(t.Context(), testTenant, store.ScanOptions{}, func(b *store.ColumnBlock) error {
		for _, field := range []string{"mixed", "node", "ip", "amount", "stamp"} {
			v, err := b.Column(field)
			if err != nil {
				return err
			}
			if v.Codes() == nil {
				t.Errorf("%s fixture must exercise a real dictionary", field)
			}
		}
		checked++
		return nil
	})
	if err != nil || checked == 0 {
		t.Fatalf("read %d blocks, error %v", checked, err)
	}
	const query = "stats min(mixed) mix, min(node) a, max(node) b, min(ip) c, max(ip) d, min(amount) e, max(amount) f, min(stamp) g, max(stamp) h"
	got, _, _ := runColumnVsRow(t, db, query, ql.Env{}, 0, 0, nil)
	if len(got) != 1 {
		t.Fatalf("got %d output rows", len(got))
	}
	checkFields(t, got[0], map[string]string{
		"mix": "0", "a": "host002", "b": "host110", "c": "2001:db8:8::1", "d": "2001:db8:8::100", "e": "0.000", "f": "25.255",
		"g": "2026-01-02T01:00:00+01:00", "h": "2026-01-02T00:00:00.000000001Z",
	})
	runColumnVsRow(t, db, query, ql.Env{}, testBaseTime.UnixNano()+1, testBaseTime.UnixNano()+401, nil)
	runColumnVsRow(t, db, query, ql.Env{}, 0, 0, []store.ColumnTest{{Field: "node", Accept: func(s string) bool { return s != "host002" }}})
}
