package operations_test

import (
	"testing"
	"time"
)

func (e engine) retentionMonths(t *testing.T) {
	for _, tc := range []struct {
		flag   string
		period time.Duration
	}{
		{"2", 62 * day}, {"2M", 62 * day}, {"62d", 62 * day},
		{"0.5", 15*day + 12*time.Hour}, {"1.5M", 46*day + 12*time.Hour},
	} {
		t.Run(tc.flag, func(t *testing.T) {
			// Seed both sides of the new window before restarting. A 30-day
			// month would silently remove the 61-day-old partition for 2M.
			dir := t.TempDir()
			s := e.start(t, dir, "-retentionPeriod=70d")
			cutoff := time.Now().UTC().Add(-tc.period)
			survivor := id(cutoff.Add(day), "archive", "survivor", 0)
			expired := id(cutoff.Add(-2*day), "archive", "expired", 0)
			s.insert(t, primary, survivor, expired)
			s.post(t, "force_flush")
			verifyEvents(t, s.query(t, primary, "*"), []event{survivor, expired}, false)
			s.stop(t)

			s = e.start(t, dir, "-retentionPeriod="+tc.flag)
			verifyEvents(t, s.query(t, primary, "*"), []event{survivor}, false)
			// Partition cleanup uses UTC dates. Admission checks the exact
			// duration, including fractional days, independently of cleanup.
			inside := id(cutoff.Add(5*time.Minute), "archive", "inside", 0)
			outside := id(cutoff.Add(-5*time.Minute), "archive", "outside", 0)
			s.insert(t, primary, inside, outside)
			s.post(t, "force_flush")
			verifyEvents(t, s.query(t, primary, "*"), []event{survivor, inside}, false)
		})
	}
}
