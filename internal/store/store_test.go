package store

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

var testTime = time.Date(2026, 12, 25, 12, 0, 0, 123456789, time.UTC)
var tenantA = logdata.Tenant{Account: 5, Project: 1}
var tenantB = logdata.Tenant{Account: 5, Project: 2}

func testOptions() Options {
	return Options{DisableBackground: true, Now: func() time.Time { return testTime }}
}
func testRow(t logdata.Tenant, ts int64, msg string) logdata.Row {
	stream := `{app="cart"}`
	return logdata.Row{Time: ts, Fields: map[string]string{"_time": logdata.FormatTime(ts), "_msg": msg, "app": "cart", "_stream": stream, "_stream_id": logdata.StreamID(t, stream)}}
}
func requireOK(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func openTest(t testing.TB, root string, o Options) *DB {
	t.Helper()
	db, err := Open(root, o)
	requireOK(t, err)
	t.Cleanup(func() { requireOK(t, db.Close()) })
	return db
}
func readTest(t testing.TB, db *DB, tenant logdata.Tenant, opts ScanOptions) []logdata.Row {
	t.Helper()
	var result []logdata.Row
	requireOK(t, db.Scan(t.Context(), tenant, opts, func(rows []logdata.Row) error { result = append(result, rows...); return nil }))
	return result
}

func TestStoreRoundTrip(t *testing.T) {
	root := t.TempDir()
	db := openTest(t, root, testOptions())
	if db2, err := Open(root, testOptions()); err == nil {
		db2.Close()
		t.Fatal("double open accepted")
	}
	ts := testTime.UnixNano()
	expected := make([]logdata.Row, 10000)
	for i := range expected {
		r := testRow(tenantA, ts+int64(i), fmt.Sprintf("approved order %d", i))
		if i%13 == 0 {
			r.Fields["coupon"] = "gift"
		}
		if i == 3305 {
			r.Fields["trace"] = "abc1"
			r.Fields["_msg"] = "timeout in Café"
		}
		if i == 9999 {
			for n := range 500 {
				r.Fields[fmt.Sprintf("x%d", n)] = "p"
			}
		}
		expected[i] = r
	}
	input := slices.Clone(expected)
	slices.Reverse(input)
	requireOK(t, db.Write(t.Context(), tenantA, input))
	requireOK(t, db.Write(t.Context(), tenantB, []logdata.Row{testRow(tenantB, ts, "different")}))
	hot := readTest(t, db, tenantA, ScanOptions{Start: ts + 700, End: ts + 701})
	if len(hot) != 1 {
		t.Fatal(len(hot))
	}
	hot[0].Fields["app"] = "not a mutation"
	requireOK(t, db.Flush())
	if db.Status().Rows != 10001 || db.Status().Pending != 0 {
		t.Fatal(db.Status())
	}
	requireOK(t, db.Close())
	db = openTest(t, root, testOptions())
	var allStats, smallStats ScanStats
	got := readTest(t, db, tenantA, ScanOptions{Stats: &allStats})
	if len(got) != len(expected) {
		t.Fatal(len(got))
	}
	for i, r := range got {
		if r.Time != expected[i].Time || !maps.Equal(r.Fields, expected[i].Fields) {
			t.Fatalf("%d: %#v want %#v", i, r, expected[i])
		}
	}
	projected := readTest(t, db, tenantA, ScanOptions{Columns: []string{"_msg"}, Stats: &smallStats, Hints: []Hint{{Field: "_msg", Value: "Café", Word: true}, {Field: "trace", Value: "abc1"}}})
	if smallStats.BlocksRead != 1 || smallStats.BlocksSkipped < 2 || smallStats.BytesRead >= allStats.BytesRead || !slices.ContainsFunc(projected, func(r logdata.Row) bool { return len(r.Fields) == 1 && r.Fields["_msg"] == "timeout in Café" }) {
		t.Fatalf("skipping failed: %+v %+v", smallStats, allStats)
	}
	tenants, err := db.Tenants(t.Context(), ts+800, ts+801)
	requireOK(t, err)
	if !slices.Equal(tenants, []logdata.Tenant{tenantA}) {
		t.Fatal(tenants)
	}
	if n := len(readTest(t, db, tenantB, ScanOptions{})); n != 1 {
		t.Fatal(n)
	}
}

func TestWALCrashRecovery(t *testing.T) {
	if root := os.Getenv("OPEN_VLOGS_TEST_CHILD_DIR"); root != "" {
		db, err := Open(root, testOptions())
		requireOK(t, err)
		requireOK(t, db.Write(t.Context(), tenantA, []logdata.Row{testRow(tenantA, testTime.UnixNano(), "crash")}))
		os.Exit(0) // bypass Close and background flush
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestWALCrashRecovery$")
	cmd.Env = append(os.Environ(), "OPEN_VLOGS_TEST_CHILD_DIR="+dir)
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, b)
	}
	path := filepath.Join(dir, "partitions", "20261225", "active.wal")
	original, err := os.ReadFile(path)
	requireOK(t, err)
	requireOK(t, os.WriteFile(path, append(slices.Clone(original), original[:20]...), 0600))
	db := openTest(t, dir, testOptions())
	rows := readTest(t, db, tenantA, ScanOptions{})
	if len(rows) != 1 || rows[0].Fields["_msg"] != "crash" {
		t.Fatal(rows)
	}
	requireOK(t, db.Close())
	// Simulate a crash after publishing the manifest but before WAL truncation.
	requireOK(t, os.WriteFile(path, original, 0600))
	db = openTest(t, dir, testOptions())
	if db.Status().Rows != 1 {
		t.Fatal("duplicate replay", db.Status())
	}
	requireOK(t, db.Close())
	original[len(original)-1] ^= 1
	requireOK(t, os.WriteFile(path, original, 0600))
	if d, err := Open(dir, testOptions()); err == nil {
		d.Close()
		t.Fatal("accepted a corrupt complete WAL frame")
	}
}

func TestMergeSnapshotRestoreAndDelete(t *testing.T) {
	db := openTest(t, t.TempDir(), testOptions())
	for i := 0; i < 3; i++ {
		for _, tenant := range []logdata.Tenant{tenantA, tenantB} {
			requireOK(t, db.Write(t.Context(), tenant, []logdata.Row{testRow(tenant, testTime.UnixNano()+int64(i), fmt.Sprintf("v%d", i))}))
		}
		requireOK(t, db.Flush())
	}
	paths, err := db.Snapshot("202612")
	requireOK(t, err)
	if len(paths) != 1 {
		t.Fatal(paths)
	}
	if db.Status().Parts != 3 {
		t.Fatal(db.Status())
	}
	requireOK(t, db.Merge(t.Context(), ""))
	if db.Status().Parts != 1 {
		t.Fatal(db.Status())
	}
	// Run a delete from inside a reader to prove old parts remain pinned.
	once := sync.Once{}
	hits := 0
	requireOK(t, db.Scan(t.Context(), tenantA, ScanOptions{}, func(rows []logdata.Row) error {
		hits += len(rows)
		once.Do(func() {
			n, err := db.Delete(t.Context(), tenantA, func(r logdata.Row) bool { return r.Fields["_msg"] == "v0" })
			requireOK(t, err)
			if n != 1 {
				t.Errorf("deleted %d", n)
			}
		})
		return nil
	}))
	if hits != 3 || len(readTest(t, db, tenantA, ScanOptions{})) != 2 || len(readTest(t, db, tenantB, ScanOptions{})) != 3 {
		t.Fatal(hits, db.Status())
	}
	requireOK(t, db.Detach("20261225"))
	if db.Status().Rows != 0 {
		t.Fatal(db.Status())
	}
	if err := db.Write(t.Context(), tenantA, []logdata.Row{testRow(tenantA, testTime.UnixNano(), "reject")}); !errors.Is(err, ErrDetached) {
		t.Fatal(err)
	}
	requireOK(t, db.Attach("20261225"))
	if db.Status().Rows != 5 {
		t.Fatal(db.Status())
	}
	restore := t.TempDir()
	requireOK(t, os.MkdirAll(filepath.Join(restore, "partitions"), 0700))
	requireOK(t, os.CopyFS(filepath.Join(restore, "partitions", "20261225"), os.DirFS(paths[0])))
	restored := openTest(t, restore, testOptions())
	if restored.Status().Rows != 6 {
		t.Fatal(restored.Status())
	}
	if err := db.DeleteSnapshot(paths[0] + "/.."); err == nil {
		t.Fatal("unsafe snapshot deletion")
	}
	requireOK(t, db.DeleteSnapshot(paths[0]))
	if _, err := os.Stat(paths[0]); !os.IsNotExist(err) {
		t.Fatal(err)
	}
}

func TestRetentionAndDiskPressure(t *testing.T) {
	now := testTime
	opts := testOptions()
	opts.Now = func() time.Time { return now }
	opts.Retention = 4 * dayLength
	opts.MaxBytes = 1
	db := openTest(t, t.TempDir(), opts)
	var rows []logdata.Row
	for _, dt := range []time.Duration{-4*dayLength - 1, -4 * dayLength, -3 * dayLength, -dayLength, 0, 2 * dayLength, 2*dayLength + 1} {
		rows = append(rows, testRow(tenantA, now.Add(dt).UnixNano(), "r"))
	}
	requireOK(t, db.Write(t.Context(), tenantA, rows))
	s := db.Status()
	if s.Expired != 1 || s.Future != 1 || s.Rows != 5 {
		t.Fatal(s)
	}
	requireOK(t, db.Cleanup())
	if s = db.Status(); s.Rows != 2 {
		t.Fatal(s)
	}
	now = now.Add(8 * dayLength)
	requireOK(t, db.Cleanup())
	if db.Status().Rows != 0 {
		t.Fatal(db.Status())
	}
	opts.MinFreeBytes = math.MaxInt64
	db = openTest(t, t.TempDir(), opts)
	if err := db.Write(t.Context(), tenantA, []logdata.Row{testRow(tenantA, now.UnixNano(), "no space")}); !errors.Is(err, ErrLowSpace) {
		t.Fatal(err)
	}
	if !db.Status().ReadOnly {
		t.Fatal(db.Status())
	}
}

func TestTailBoundaryAndLag(t *testing.T) {
	db := openTest(t, t.TempDir(), testOptions())
	write := func(tenant logdata.Tenant) {
		requireOK(t, db.Write(t.Context(), tenant, []logdata.Row{testRow(tenant, testTime.UnixNano(), "same")}))
	}
	write(tenantA)
	tail, err := db.OpenTail(tenantA)
	requireOK(t, err)
	defer tail.Close()
	write(tenantA)
	write(tenantB)
	write(tenantA)
	history := 0
	requireOK(t, tail.History(t.Context(), ScanOptions{}, func(rows []logdata.Row) error { history += len(rows); return nil }))
	if history != 1 || len(tail.Updates()) != 2 {
		t.Fatal(history, len(tail.Updates()))
	}
	for range 65 {
		write(tenantA)
	}
	if !errors.Is(tail.Err(), ErrTailLag) {
		t.Fatal("silent subscriber lag")
	}
}

func TestConcurrentReadersFlushAndCompaction(t *testing.T) {
	db := openTest(t, t.TempDir(), testOptions())
	ctx := t.Context()
	var wg sync.WaitGroup
	for i := range 3 {
		wg.Go(func() {
			for n := range 12 {
				row := testRow(tenantA, testTime.UnixNano()+int64(i*12+n), "test")
				if err := db.Write(ctx, tenantA, []logdata.Row{row}); err != nil {
					t.Error(err)
					return
				}
				if err := db.Flush(); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	for range 3 {
		wg.Go(func() {
			last := 0
			for range 60 {
				count := 0
				err := db.Scan(ctx, tenantA, ScanOptions{}, func(r []logdata.Row) error { count += len(r); return nil })
				if err != nil || count < last {
					t.Errorf("rows went from %d to %d: %v", last, count, err)
					return
				}
				last = count
				_ = db.Status()
			}
		})
	}
	wg.Wait()
	if db.Status().Rows != 36 {
		t.Fatal(db.Status())
	}
}

func TestDamagedColumnReported(t *testing.T) {
	d := openTest(t, t.TempDir(), testOptions())
	requireOK(t, d.Write(t.Context(), tenantA, []logdata.Row{testRow(tenantA, testTime.UnixNano(), "a"), testRow(tenantA, testTime.UnixNano()+1, "b")}))
	requireOK(t, d.Flush())
	a := d.days["20261225"].parts[0]
	f, err := os.OpenFile(a.path, os.O_RDWR, 0600)
	requireOK(t, err)
	_, err = f.WriteAt([]byte{0xfe}, 0)
	requireOK(t, err)
	requireOK(t, f.Close())
	err = d.Scan(t.Context(), tenantA, ScanOptions{}, func(rows []logdata.Row) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatal(err)
	}
}

func TestParallelReadersAndEarlyExit(t *testing.T) {
	db := openTest(t, t.TempDir(), testOptions())
	for i := range 7 {
		requireOK(t, db.Write(t.Context(), tenantA, []logdata.Row{testRow(tenantA, testTime.UnixNano()+int64(i), "test")}))
		requireOK(t, db.Flush())
	}
	var stats ScanStats
	got := readTest(t, db, tenantA, ScanOptions{Reverse: true, Parallelism: 4, Details: true, Stats: &stats})
	if len(got) != 7 || stats.BlocksRead != 7 || stats.RowsRead != 7 || stats.TimestampBytes == 0 || len(stats.Columns) == 0 {
		t.Fatal(len(got), stats)
	}
	for i, r := range got {
		if r.Time != testTime.UnixNano()+int64(6-i) {
			t.Fatal(i, r)
		}
	}
	stop := errors.New("no more rows")
	err := db.Scan(t.Context(), tenantA, ScanOptions{Parallelism: 8}, func(rows []logdata.Row) error { return stop })
	if !errors.Is(err, stop) {
		t.Fatal(err)
	}
}
