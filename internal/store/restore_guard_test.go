package store

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func TestRestoreGuardMidnightAndRetry(t *testing.T) {
	dir := t.TempDir()
	now := testTime.UTC().Truncate(dayLength).Add(dayLength - time.Second)
	opts := Options{DisableBackground: true, Now: func() time.Time { return now }}
	db := openTest(t, dir, opts)
	requireOK(t, db.Write(t.Context(), tenantA, []logdata.Row{testRow(tenantA, now.Add(-7*dayLength).UnixNano(), "boundary")}))
	requireOK(t, db.Close())
	marker := filepath.Join(dir, RestoreMarker)
	requireOK(t, os.WriteFile(marker, nil, 0600))

	db, ready, err := OpenForServer(dir, opts)
	requireOK(t, err)
	if ready == nil {
		t.Fatal("missing guard for a currently safe store")
	}
	now = now.Add(time.Second)
	if err := ready(t.Context()); err == nil || !strings.Contains(err.Error(), "-retentionPeriod") {
		t.Fatalf("crossed UTC midnight during startup: %v", err)
	}
	requireOK(t, db.Close())
	if _, _, err := OpenForServer(dir, opts); err == nil || !strings.Contains(err.Error(), "-retentionPeriod") {
		t.Fatalf("retry lost the guard: %v", err)
	}
	opts.Retention = 14 * dayLength
	opts.MaxBytes = 1 // the two newest days are protected from capacity eviction
	db, ready, err = OpenForServer(dir, opts)
	requireOK(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := ready(ctx); err != context.Canceled {
		t.Fatalf("interrupted activation: %v", err)
	}
	requireOK(t, db.Close())
	db, ready, err = OpenForServer(dir, opts)
	requireOK(t, err)
	defer db.Close()
	if ready == nil {
		t.Fatal("interrupted startup consumed the guard")
	}
	requireOK(t, ready(t.Context()))
	if _, err := os.Lstat(marker); !os.IsNotExist(err) || db.Status().Rows != 1 {
		t.Fatalf("successful retry: marker error %v, status %+v", err, db.Status())
	}
}

func TestRestoreGuardDiskLimits(t *testing.T) {
	db := openTest(t, t.TempDir(), testOptions())
	for i := range 3 {
		row := testRow(tenantA, testTime.Add(-time.Duration(i)*dayLength).UnixNano(), "stored")
		requireOK(t, db.Write(t.Context(), tenantA, []logdata.Row{row}))
		if i == 0 {
			requireOK(t, db.Flush())
		}
	}
	st := db.Status()
	if st.PartBytes == 0 || st.WALBytes == 0 {
		t.Fatal("need both part and WAL bytes")
	}
	capacity := st.Bytes * 100
	db.space = func() (int64, int64, error) { return 0, capacity, nil }
	db.opts.MaxBytes = st.Bytes
	requireOK(t, db.checkRestoreRetention())
	db.opts.MaxBytes--
	if err := db.checkRestoreRetention(); err == nil {
		t.Fatal("accepted a byte cap below active usage")
	}
	db.opts.MaxBytes, db.opts.MaxPercent = 0, 1
	requireOK(t, db.checkRestoreRetention())
	capacity -= 100
	if err := db.checkRestoreRetention(); err == nil {
		t.Fatal("accepted a percentage cap below active usage")
	}
	capacity = 0
	if err := db.checkRestoreRetention(); err == nil {
		t.Fatal("accepted unknown capacity")
	}
}

func TestRestoreGuardInvalidMarker(t *testing.T) {
	dir := t.TempDir()
	requireOK(t, os.Symlink("absent", filepath.Join(dir, RestoreMarker)))
	if _, _, err := OpenForServer(dir, testOptions()); err == nil || !strings.Contains(err.Error(), "invalid restore marker") {
		t.Fatalf("dangling marker: %v", err)
	}
}
