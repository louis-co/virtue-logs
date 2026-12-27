package retention

import (
	"strings"
	"testing"
	"time"
)

func TestParse(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want time.Duration
	}{
		{"2", 62 * day}, {"2M", 62 * day}, {"62d", 62 * day},
		{"0.5", 15*day + 12*time.Hour}, {".5M", 15*day + 12*time.Hour},
		{"1.5M", 46*day + 12*time.Hour}, {"1e-1M", 3*day + 144*time.Minute},
		{"0.0323", day + 112320*time.Millisecond},
		{"0.03225806451612903M", day}, {"1d", day}, {"24h", day}, {"86400s", day}, {"1.5w", 10*day + 12*time.Hour},
		{"1d12h", 36 * time.Hour}, {"1Y", 365 * day},
		{"1178M", 36518 * day}, {"36525d", 36525 * day},
	} {
		got, err := Parse(tc.raw)
		if err != nil || got != tc.want {
			t.Errorf("Parse(%q) = %v, %v, want %v", tc.raw, got, err, tc.want)
		}
	}
}

func TestInvalidPeriodLeavesSettingIntact(t *testing.T) {
	for _, raw := range []string{
		"", "0", "0M", "0d", "0.032M", "23h59m59s", "-1", "-1M", "-24h",
		"36526d", "36525d1s", "1179", "1200M", "1201M", "1e300", "1e500M",
		"NaN", "NaNM", "+Inf", "-InfM", "M", "2MM", "2M1d", "1d2M", "1440m", "bad",
		"1d ", " 2M", "1440m ", "24h1ns", "+1d", "1_0d", "0.03225806451612902M",
	} {
		d := 7 * day
		if err := Set(&d)(raw); err == nil || d != 7*day {
			t.Errorf("Set(%q) left %v, error %v", raw, d, err)
		}
	}
	if _, err := Parse("2m"); err == nil || !strings.Contains(err.Error(), "uppercase M") {
		t.Errorf("missing month suffix guidance: %v", err)
	}
}
