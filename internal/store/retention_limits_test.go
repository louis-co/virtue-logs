package store

import (
	"errors"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func TestDiskLimitUsesPartitionBytes(t *testing.T) {
	opts := testOptions()
	opts.MaxPercent = 1
	opts.MinFreeBytes = 10
	db := openTest(t, t.TempDir(), opts)
	// Vary the reported filesystem, never the actual free space.
	var free, capacity int64 = 1 << 20, 1 << 30
	db.space = func() (int64, int64, error) { return free, capacity, nil }
	row := func(age int) logdata.Row {
		return testRow(tenantA, testTime.Add(-time.Duration(age)*dayLength).UnixNano(), "stored")
	}
	requireOK(t, db.Write(t.Context(), tenantA, []logdata.Row{row(2), row(1)}))
	requireOK(t, db.Flush())
	requireOK(t, db.Write(t.Context(), tenantA, []logdata.Row{row(0)}))
	three := db.Status()
	if three.WALBytes == 0 || three.PartBytes == 0 {
		t.Fatal("expected both live WAL and part data")
	}
	requireOK(t, db.Write(t.Context(), tenantA, []logdata.Row{row(4), row(5)}))
	all := db.Status()
	check := func(want []string) {
		t.Helper()
		requireOK(t, db.Cleanup())
		if got := db.Status().Partitions; !slices.Equal(got, want) {
			t.Fatalf("free %d, capacity %d: got %v, want %v", free, capacity, got, want)
		}
	}
	// Unrelated files have consumed over 99% of this volume. Low free
	// space must stop writes without causing partition eviction.
	free = 1
	check(all.Partitions)
	if !db.Status().ReadOnly || !db.ReadOnly() {
		t.Fatal("low free space did not make the store read-only")
	}
	if err := db.Write(t.Context(), tenantA, []logdata.Row{row(0)}); !errors.Is(err, ErrLowSpace) {
		t.Fatalf("expected low-space error, got %v", err)
	}
	if got := len(readTest(t, db, tenantA, ScanOptions{})); got != 5 {
		t.Fatalf("expected five readable rows, got %d", got)
	}
	// An unknown capacity must never be interpreted as a zero-byte cap.
	capacity, free = 0, 0
	check(all.Partitions)

	// On a smaller volume all but the database bytes can be free, yet
	// only the newest three days fit. Equality must retain the third day.
	capacity = three.Bytes * 100
	free = capacity - all.Bytes
	check(three.Partitions)
	free = capacity - three.Bytes
	check(three.Partitions)
	capacity -= 100
	free = capacity - three.Bytes
	check(three.Partitions[1:])
	capacity, free = 100, 1
	check(three.Partitions[1:])
}

func TestInvalidDiskPercent(t *testing.T) {
	for _, percent := range []float64{math.NaN(), math.Inf(1), math.Inf(-1), -1, 100.01} {
		opts := testOptions()
		opts.MaxPercent = percent
		if db, err := Open(t.TempDir(), opts); err == nil {
			db.Close()
			t.Fatalf("accepted invalid disk limit %g", percent)
		}
	}
}

func TestDiskLimitsMutuallyExclusive(t *testing.T) {
	opts := testOptions()
	opts.MaxBytes, opts.MaxPercent = 1, 1
	if db, err := Open(t.TempDir(), opts); err == nil {
		db.Close()
		t.Fatal("accepted both disk caps")
	}
}

func TestSnapshotAgeOnReopen(t *testing.T) {
	for _, tc := range []struct {
		name      string
		set       bool
		age, want time.Duration
		keep      bool
	}{
		{"default", false, 0, 3 * dayLength, false},
		{"disabled", true, 0, 0, true},
		{"embedded positive", false, 7 * dayLength, 7 * dayLength, true},
		{"explicit positive", true, dayLength, dayLength, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := testOptions()
			db := openTest(t, dir, opts)
			requireOK(t, db.Write(t.Context(), tenantA, []logdata.Row{testRow(tenantA, testTime.UnixNano(), "saved")}))
			created, err := db.Snapshot("")
			requireOK(t, err)
			if len(created) != 1 {
				t.Fatal("expected a snapshot")
			}
			requireOK(t, db.Close())

			opts.Now = func() time.Time { return testTime.Add(6 * dayLength) }
			opts.SnapshotsMaxAge, opts.SnapshotsMaxAgeSet = tc.age, tc.set
			db = openTest(t, dir, opts)
			if got := db.SnapshotsMaxAge(); got != tc.want {
				t.Fatalf("age %s, want %s", got, tc.want)
			}
			removed, err := db.DeleteStaleSnapshots(0)
			requireOK(t, err)
			if removed == nil || len(removed) != 0 {
				t.Fatalf("expected non-nil empty result, got %#v", removed)
			}
			if _, err := db.DeleteStaleSnapshots(-time.Second); err == nil {
				t.Fatal("negative snapshot age accepted")
			}
			requireOK(t, db.Cleanup())
			got, err := db.Snapshots()
			requireOK(t, err)
			if !tc.keep {
				if len(got) != 0 {
					t.Fatal("automatic expiry left a stale snapshot")
				}
				return
			}
			if !slices.Equal(got, created) {
				t.Fatal("automatic cleanup removed a protected snapshot")
			}
			removed, err = db.DeleteStaleSnapshots(dayLength)
			requireOK(t, err)
			if !slices.Equal(removed, created) {
				t.Fatal("manual cleanup did not report the stale snapshot")
			}
		})
	}
}
