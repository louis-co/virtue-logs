package search

import (
	"math"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func TestDeleteCutoff(t *testing.T) {
	f := setup(t)
	ns := fixed.UnixNano()
	const second = int64(time.Second)
	for _, tc := range []struct {
		query string
		want  [6]bool
	}{
		{"*", [6]bool{true, true, true, true, true, false}},
		{"_time:1s", [6]bool{false, true, true, true, false, false}},
		{"_time:[now-1s,now]", [6]bool{false, true, true, true, true, false}},
		{"_time:(now-1s,now)", [6]bool{false, false, true, true, false, false}},
		{"_time:>=now", [6]bool{false, false, false, false, true, false}},
		{"_time:>now", [6]bool{}},
		{"_time:>now or _msg:=log", [6]bool{true, true, true, true, true, false}},
		{"app:in(level:=error | fields app)", [6]bool{true, true, true, true, true, false}},
	} {
		t.Run(tc.query, func(t *testing.T) {
			if _, err := CompileDelete(t.Context(), nil, customer, tc.query, fixed); err != nil {
				t.Fatalf("syntax validation: %v", err)
			}
			match, err := CompileDelete(t.Context(), f.db, customer, tc.query, fixed)
			if err != nil {
				t.Fatal(err)
			}
			for i, delta := range []int64{-second - 1, -second, -second + 1, -1, 0, 1} {
				r := logdata.Row{Time: ns + delta, Fields: map[string]string{"_time": logdata.FormatTime(ns + delta), "_msg": "log", "app": "cart"}}
				if got := match(r); got != tc.want[i] {
					t.Fatalf("delta %dns got %t, want %t", delta, got, tc.want[i])
				}
			}
		})
	}
	for _, bad := range []string{"", "* | count()", "options(ignore_global_time_filter=true) *", "options(time_offset=-1h) *", "app:in(* | bad_pipe | fields app)"} {
		if _, err := CompileDelete(t.Context(), nil, customer, bad, fixed); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
	for _, stamp := range []time.Time{{}, time.Unix(0, 0), time.Unix(0, -1)} {
		if _, err := CompileDelete(t.Context(), nil, customer, "*", stamp); err == nil {
			t.Errorf("accepted invalid cutoff %v", stamp)
		}
	}
	match, err := CompileDelete(t.Context(), f.db, customer, "*", time.Unix(0, math.MaxInt64))
	if err != nil || !match(logdata.Row{Time: math.MaxInt64, Fields: map[string]string{}}) {
		t.Fatalf("maximum timestamp cutoff overflowed: %v", err)
	}
}
