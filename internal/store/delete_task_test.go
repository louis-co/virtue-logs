package store

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func TestBoundedDeleteDurableID(t *testing.T) {
	root := t.TempDir()
	db, err := Open(root, testOptions())
	requireOK(t, err)
	defer func() {
		if db != nil {
			requireOK(t, db.Close())
		}
	}()
	midnight := testTime.UTC().Truncate(24 * time.Hour).UnixNano()
	write := func(ten logdata.Tenant, ns int64, message string) {
		requireOK(t, db.WriteStrict(t.Context(), ten, []logdata.Row{testRow(ten, ns, message)}))
	}
	// Two parts entirely outside the interval in the same UTC days.
	write(tenantA, midnight-2, "before")
	write(tenantA, midnight+1, "after")
	requireOK(t, db.Flush())
	identity := func(day string) string { return db.days[day].parts[0].path }
	older, newer := identity("20261224"), identity("20261225")
	write(tenantA, midnight-1, "yes")
	write(tenantA, midnight, "yes")
	write(tenantA, midnight, "yes")
	write(tenantA, midnight, "no")
	write(tenantB, midnight, "yes")
	write(tenantA, midnight-int64(48*time.Hour), "older")
	task := DeleteTask{ID: 9, Tenant: tenantA, Start: midnight - 1, End: midnight + 1, Match: func(row logdata.Row) bool {
		if row.Time < midnight-1 || row.Time >= midnight+1 {
			t.Fatal("predicate received out-of-scope row")
		}
		return row.Fields["_msg"] == "yes"
	}}
	n, err := db.RunDeleteTask(t.Context(), task)
	requireOK(t, err)
	if n != 3 || db.Status().Pending != 1 {
		t.Fatalf("removed %d pending %d", n, db.Status().Pending)
	}
	for day, partPath := range map[string]string{"20261224": older, "20261225": newer} {
		if !slices.ContainsFunc(db.days[day].parts, func(a *part) bool { return a.path == partPath }) {
			t.Fatal("rewrote nonoverlapping part")
		}
	}
	if len(readTest(t, db, tenantA, ScanOptions{})) != 4 || len(readTest(t, db, tenantB, ScanOptions{})) != 1 {
		t.Fatal("wrong rows after delete")
	}
	write(tenantA, midnight, "yes")
	requireOK(t, db.Close())
	db, err = Open(root, testOptions())
	requireOK(t, err)
	for _, id := range []int64{8, 9} {
		task.ID = id
		if _, err = db.RunDeleteTask(t.Context(), task); !errors.Is(err, ErrDeleteReplay) {
			t.Fatal("accepted replay")
		}
	}
	if len(readTest(t, db, tenantA, ScanOptions{})) != 5 {
		t.Fatal("replay removed new arrival")
	}
	task.ID = 10
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = db.RunDeleteTask(ctx, task); !errors.Is(err, context.Canceled) {
		t.Fatal("ignored canceled task")
	}
	n, err = db.RunDeleteTask(t.Context(), task)
	requireOK(t, err)
	if n != 1 {
		t.Fatal(n)
	}
}

func TestBoundedDeleteCorruptCheckpoint(t *testing.T) {
	root := t.TempDir()
	db := openTest(t, root, testOptions())
	ns := testTime.UnixNano()
	task := DeleteTask{ID: 15, Tenant: tenantA, Start: ns, End: ns + 1, Match: func(logdata.Row) bool { return true }}
	n, err := db.RunDeleteTask(t.Context(), task)
	requireOK(t, err)
	if n != 0 {
		t.Fatal(n)
	}
	requireOK(t, db.Write(t.Context(), tenantA, []logdata.Row{testRow(tenantA, ns, "keep")}))
	path := filepath.Join(root, deleteCheckpoint)
	valid, err := os.ReadFile(path)
	requireOK(t, err)
	bad := slices.Clone(valid)
	bad[9] ^= 1
	task.ID++
	for _, b := range [][]byte{nil, bad, valid[:12], append(valid, 0)} {
		requireOK(t, os.WriteFile(path, b, 0600))
		if _, err := db.RunDeleteTask(t.Context(), task); err == nil {
			t.Fatal("accepted corrupt state")
		}
		if len(readTest(t, db, tenantA, ScanOptions{})) != 1 || db.Status().Pending != 1 {
			t.Fatal("mutation after corrupt state")
		}
	}
}
