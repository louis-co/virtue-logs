package operations_test

import (
	"slices"
	"testing"
	"time"
)

func (e engine) admission(t *testing.T) {
	dir := t.TempDir()
	s := e.start(t, dir, "-retentionPeriod=2d", "-futureRetention=1d", "-logNewStreams", "-inmemoryDataFlushInterval=1s", "-delete.enable")
	now := time.Now().UTC()
	row := func(kind string, age time.Duration) event { return id(now.Add(age), "permanent", kind, 0) }
	keep := []event{row("retained", -2*day+5*time.Minute), row("current", 0), row("permitted", day-5*time.Minute)}
	rows := append(slices.Clone(keep), row("expired", -2*day-5*time.Minute), row("too-early", -4*day), row("far-future", 3*day))
	// The released binary may accept an event just beyond the configured
	// future horizon on the same UTC date. Record the exact visible result.
	edge := row("edge", day+5*time.Minute)
	rows = append(rows, edge)
	s.insert(t, primary, rows...)
	s.post(t, "force_flush")
	got := s.query(t, primary, "*")
	edgeAccepted := slices.ContainsFunc(got, func(r event) bool { return r["kind"] == "edge" })
	if edgeAccepted && e.reference {
		keep = append(keep, edge)
	}
	verifyEvents(t, got, keep, false)
	const old, future = "too_small_timestamp", "too_big_timestamp"
	poll(t, "timestamp counters", func() bool {
		m := s.metric(t)
		return m.sum("vl_rows_dropped_total", `reason="`+old+`"`) == 2 &&
			m.sum("vl_rows_dropped_total", `reason="`+future+`"`) == len(rows)-len(keep)-2 &&
			m.sum("vl_rows_ingested_total", `type="jsonline"`) == len(rows)
	})
	poll(t, "persistent stream logging", func() bool { return s.logs.streamLines("permanent") > 0 })
	t.Logf("accepted %d of %d submitted rows, future horizon + 5m accepted=%t, drop labels %s and %s", len(got), len(rows), edgeAccepted, old, future)
	// Check a single-row filter separately from the multi-row days in
	// Lifecycle. Count any metadata-only records independently.
	const filter = "kind:current"
	if len(s.query(t, primary, filter)) != 1 {
		t.Fatal("unexpected single-event preview")
	}
	s.runDelete(t, filter)
	poll(t, "single-event deletion", func() bool { return len(s.active(t)) == 0 })
	if len(s.query(t, primary, filter)) != 0 {
		t.Fatal("removed event is still visible")
	}
	remaining := slices.DeleteFunc(keep, func(row event) bool { return row["kind"] == "current" })
	markers := verifyEvents(t, s.query(t, primary, "*"), remaining, e.reference)
	t.Logf("single-event deletion left %d metadata-only markers", markers)
	s.stop(t)
}

func (e engine) backfill(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().UTC()
	s := e.start(t, dir, "-retentionPeriod=7d", "-inmemoryDataFlushInterval=1s")
	older := id(now.Add(-4*day), "checkout", "archived", 0)
	current := id(now, "checkout", "current", 0)
	s.insert(t, primary, older, current)
	s.post(t, "force_flush")
	verifyEvents(t, s.query(t, primary, "*"), []event{older, current}, false)
	s.stop(t)
	// Lower the retention on a disposable database only. The current-day
	// row must remain while the four-day-old partition expires.
	s = e.start(t, dir, "-retentionPeriod=1d", "-maxBackfillAge=1h", "-inmemoryDataFlushInterval=1s")
	poll(t, "expired partition removal", func() bool { return slices.Equal(s.list(t, "partition/list"), []string{now.Format("20060102")}) })
	verifyEvents(t, s.query(t, primary, "*"), []event{current}, false)
	recent := id(now.Add(-55*time.Minute), "checkout", "inside", 0)
	late := id(now.Add(-65*time.Minute), "checkout", "outside", 0)
	s.insert(t, primary, recent, late)
	s.post(t, "force_flush")
	verifyEvents(t, s.query(t, primary, "*"), []event{current, recent}, false)
	t.Log("shorter retention removed the four-day-old partition, 1h backfill accepted 55m and rejected 65m")
}
