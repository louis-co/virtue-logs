package main

import (
	"strings"
	"testing"
	"time"
)

func TestRetentionPeriod(t *testing.T) {
	const day = 24 * time.Hour
	defaults, err := parseOptions()
	if err != nil || defaults.storage.Retention != 7*day {
		t.Fatalf("default retention = %v, error %v", defaults.storage.Retention, err)
	}
	for _, raw := range []string{"2", "2M", "62d"} {
		o, err := parseOptions("-retentionPeriod="+raw, "-futureRetention=36h", "-maxBackfillAge=30m")
		if err != nil || o.storage.Retention != 62*day || o.config.Flags["retentionPeriod"] != raw {
			t.Errorf("period %q, retention %v, reported %q, error %v", raw, o.storage.Retention, o.config.Flags["retentionPeriod"], err)
		}
		if o.storage.Future != 36*time.Hour || o.storage.MaxBackfillAge != 30*time.Minute {
			t.Error("retention parsing affected unrelated duration flags")
		}
	}
	for _, raw := range []string{"", "0", "0M", "0d", "23h", "NaN", "36526d", "1201M", "2m"} {
		if _, err := parseOptions("-retentionPeriod=" + raw); err == nil || !strings.Contains(err.Error(), "retentionPeriod") {
			t.Errorf("period %q, expected flag error, got %v", raw, err)
		}
	}
}

func TestRetentionPeriodFromEnv(t *testing.T) {
	args := []string{"-envflag.enable", "-envflag.prefix=OVTEST_MONTHS_"}
	t.Setenv("OVTEST_MONTHS_retentionPeriod", "0.5M")
	o, err := parseOptions(args...)
	if err != nil || o.storage.Retention != 372*time.Hour {
		t.Fatalf("fractional retention = %v, error %v", o.storage.Retention, err)
	}
	t.Setenv("OVTEST_MONTHS_retentionPeriod", "0")
	if _, err := parseOptions(args...); err == nil {
		t.Fatal("accepted explicit zero from environment")
	}
}
