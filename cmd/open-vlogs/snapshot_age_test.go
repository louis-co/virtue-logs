package main

import (
	"testing"
	"time"
)

func TestSnapshotCleanupAge(t *testing.T) {
	defaults, err := parseOptions()
	if err != nil || defaults.storage.SnapshotsMaxAgeSet || defaults.storage.SnapshotsMaxAge != 0 {
		t.Fatalf("omitted age must use the store default, got %v, set %v, error %v", defaults.storage.SnapshotsMaxAge, defaults.storage.SnapshotsMaxAgeSet, err)
	}
	for raw, want := range map[string]time.Duration{"0": 0, "0s": 0, "2h": 2 * time.Hour, "5d": 120 * time.Hour} {
		o, err := parseOptions("-snapshotsMaxAge=" + raw)
		if err != nil || !o.storage.SnapshotsMaxAgeSet || o.storage.SnapshotsMaxAge != want || o.config.Flags["snapshotsMaxAge"] != raw {
			t.Errorf("age %q returned %v, set %v, reported %q, error %v", raw, o.storage.SnapshotsMaxAge, o.storage.SnapshotsMaxAgeSet, o.config.Flags["snapshotsMaxAge"], err)
		}
	}
	for _, raw := range []string{"", "-1s", "bad"} {
		if _, err := parseOptions("-snapshotsMaxAge=" + raw); err == nil {
			t.Errorf("accepted invalid snapshot age %q", raw)
		}
	}
	t.Setenv("OVTEST_AGE_snapshotsMaxAge", "0")
	args := []string{"-envflag.enable", "-envflag.prefix=OVTEST_AGE_"}
	o, err := parseOptions(args...)
	if err != nil || !o.storage.SnapshotsMaxAgeSet || o.storage.SnapshotsMaxAge != 0 {
		t.Fatalf("failed to disable snapshot cleanup via environment, error %v", err)
	}
	o, err = parseOptions(append(args, "-snapshotsMaxAge=6h")...)
	if err != nil || !o.storage.SnapshotsMaxAgeSet || o.storage.SnapshotsMaxAge != 6*time.Hour {
		t.Fatalf("explicit age did not override the environment, error %v", err)
	}
}
