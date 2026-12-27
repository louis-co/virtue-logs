package operations_test

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func (e engine) retentionLimits(t *testing.T) {
	dir := t.TempDir()
	s := e.start(t, dir)
	var days []string
	var rows []event
	start := time.Now().UTC().Truncate(day).Add(-4*day + 12*time.Hour)
	for i := range 4 {
		at := start.Add(time.Duration(i) * day)
		days = append(days, at.Format("20060102"))
		rows = append(rows, id(at, "retention", "keep", i))
	}
	s.insert(t, primary, rows...)
	s.post(t, "force_flush")
	s.checkList(t, "partition/list", days)
	paths := s.list(t, snapshot+"create?partition_prefix="+days[3])
	if len(paths) != 1 {
		t.Fatalf("expected one snapshot, got %d", len(paths))
	}
	s.stop(t)
	old := ageSnapshot(t, s.root, paths[0], time.Now().UTC().Add(-6*day))

	s = e.start(t, dir, "-retention.maxDiskUsagePercent=1", "-snapshotsMaxAge=0")
	s.checkList(t, "partition/list", days)
	verifyEvents(t, s.query(t, primary, "*"), rows, false)
	s.checkList(t, snapshot+"list", []string{old})
	// The release sends the empty array as text/plain for zero age.
	for _, query := range []string{"", "?max_age=0", "?max_age=0s"} {
		r := s.post(t, snapshot+"delete_stale"+query)
		if r.media != "text/plain" || string(r.data) != "[]" {
			t.Fatalf("zero snapshot age %q returned %q, %q", query, r.media, r.data)
		}
	}
	s.checkList(t, snapshot+"list", []string{old})
	s.checkList(t, snapshot+"delete_stale?max_age=1d", []string{old})
	s.checkList(t, snapshot+"list", nil)
	s.stop(t)

	// Raise the write guard above available capacity without filling the disk.
	s = e.start(t, dir, "-retention.maxDiskUsagePercent=1", "-storage.minFreeDiskSpaceBytes=4611686018427387904")
	poll(t, "low-space write guard", func() bool {
		return s.metric(t).sum("vl_storage_is_read_only") == 1
	})
	wantStatus := 503
	if e.reference && e.apiVersion == "v1.56.0" {
		wantStatus = 429
	}
	s.call(t, "POST", "/insert/jsonline", primary, "application/stream+json", []byte(`{"_msg":"low space"}`), wantStatus)
	s.checkList(t, "partition/list", days)
	verifyEvents(t, s.query(t, primary, "*"), rows, false)
	s.stop(t)

	s = e.start(t, dir, "-retention.maxDiskSpaceUsageBytes=1")
	poll(t, "byte cap eviction", func() bool {
		return slices.Equal(s.list(t, "partition/list"), days[2:])
	})
	verifyEvents(t, s.query(t, primary, "*"), rows[2:], false)
	t.Logf("1%% kept four days, low space rejected writes with HTTP %d and preserved reads, one byte kept two days, only positive cleanup removed the six-day-old snapshot", wantStatus)
}

// Age both the directory and its timestamp prefix while the disposable
// server is stopped. Keep all file operations confined to its storage root.
func ageSnapshot(t *testing.T, dir, path string, at time.Time) string {
	t.Helper()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	rel, err := filepath.Rel(dir, path)
	if err != nil || !filepath.IsLocal(rel) {
		t.Fatal("unexpected snapshot path")
	}
	stamp, suffix, ok := strings.Cut(filepath.Base(rel), "-")
	if !ok || len(stamp) != 14 || suffix == "" {
		t.Fatal("unexpected snapshot name")
	}
	old := filepath.Join(filepath.Dir(rel), at.Format("20060102150405")+"-"+suffix)
	if err := root.Rename(rel, old); err != nil {
		t.Fatal(err)
	}
	if err := root.Chtimes(old, at, at); err != nil {
		t.Fatal(err)
	}
	return filepath.Join(dir, old)
}
