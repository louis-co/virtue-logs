package search

import (
	"strings"
	"testing"
	"time"
)

func TestAdditionalFilterClock(t *testing.T) {
	f := setup(t)
	const at = "2026-06-01T12:00:20Z"
	for _, tc := range []struct{ q, extra, want, exclude string }{
		{"_time:10s", "*", "Error queued", "upstream error"},
		{"*", "_time:40s", "upstream error", "Error queued"},
		{"*", "app:in(_time:40s | fields app)", "upstream error", "Error queued"},
		{"options(time_offset=10s) *", "_time:[2026-06-01T12:00:15Z,2026-06-01T12:00:16Z)", "12:00:25Z", "recovered order"},
	} {
		got := f.query(t, tc.q+" | fields _time,_msg", "time", at, "extra_filters", tc.extra)
		if !strings.Contains(got, tc.want) || strings.Contains(got, tc.exclude) {
			t.Errorf("%q %q: %s", tc.q, tc.extra, got)
		}
	}
}

func TestExtraTimeEnforcesPolicyAndDuration(t *testing.T) {
	f := setup(t)
	req := Request{Tenant: customer, Query: "* | stats rate() r", Now: fixed, filterTime: fixed.Add(-time.Minute),
		Start: fixed.Add(-2 * time.Minute).UnixNano(), End: fixed.UnixNano(),
		Extra:  []string{"_time:90s", "_time:[2026-06-01T12:00:00Z,2026-06-01T12:01:00Z)"},
		Policy: []string{"_time:35s"},
	}
	p, err := Compile(t.Context(), f.db, req)
	if err != nil {
		t.Fatal(err)
	}
	if p.Scan.Start != fixed.Add(-90*time.Second).UnixNano() || p.Scan.End != fixed.Add(-time.Minute).UnixNano() || p.env.End-p.env.Start != int64(30*time.Second) {
		t.Fatalf("incorrect window %d..%d", p.env.Start, p.env.End)
	}
	res, err := p.Collect()
	rows := res.Rows
	if err != nil || len(rows) != 1 || rows[0].Fields["r"] != "0" {
		t.Fatalf("policy didn't restrict historical query: %v, %v", rows, err)
	}
	req.MaxTimeRange = time.Minute
	if _, err := Compile(t.Context(), f.db, req); err == nil || !strings.Contains(err.Error(), "maximum time range") {
		t.Fatalf("extra filter bypassed HTTP time budget: %v", err)
	}
}
