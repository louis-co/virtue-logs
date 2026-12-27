package store

import (
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// Hold all the part read slots to deterministically pause the merge at
// its first input. Returning without resuming simulates a mid-merge crash.
func pauseSmallMerge(t *testing.T, db *DB) func() {
	t.Helper()
	for i := range 13 {
		requireOK(t, db.Write(t.Context(), tenantA, []logdata.Row{testRow(tenantA, testTime.UnixNano()+int64(i), fmt.Sprintf("before %d", i))}))
		if i != 12 {
			requireOK(t, db.Flush())
		}
	}
	for range cap(db.reads.active) {
		requireOK(t, db.reads.acquire(t.Context()))
	}
	resume := func() {
		for range cap(db.reads.active) {
			db.reads.release()
		}
	}
	done := make(chan error, 1)
	go func() { done <- db.Flush() }()
	deadline := time.After(10 * time.Second)
	for db.activeMerges.Load() == 0 {
		select {
		case err := <-done:
			resume()
			t.Fatalf("merge did not wait for read slot: %v", err)
		case <-deadline:
			resume()
			t.Fatal("merge did not start")
		case <-time.After(time.Millisecond):
		}
	}
	return func() {
		resume()
		select {
		case err := <-done:
			requireOK(t, err)
		case <-time.After(10 * time.Second):
			t.Fatal("merge did not finish")
		}
	}
}

// Check both sides of publication. A checkpoint appended by the snapshot
// must survive, and a later acknowledged transaction must still replay.
func TestWALDuringCompaction(t *testing.T) {
	if root := os.Getenv("OPEN_VLOGS_TEST_MERGE_DIR"); root != "" {
		db, err := Open(root, testOptions())
		requireOK(t, err)
		finish := pauseSmallMerge(t, db)
		result := make(chan error, 1)
		go func() {
			write := func(i int, msg string) error {
				return db.WriteStrict(t.Context(), tenantA, []logdata.Row{testRow(tenantA, testTime.UnixNano()+int64(i), msg)})
			}
			err := write(13, "concurrent checkpoint")
			if err == nil {
				_, err = db.Snapshot("20261225")
			}
			if err == nil {
				err = write(14, "in WAL only")
			}
			result <- err
		}()
		select {
		case err := <-result:
			requireOK(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("writer blocked by the merge")
		}
		if os.Getenv("OPEN_VLOGS_TEST_MERGE_DONE") == "yes" {
			finish()
			p := db.days["20261225"]
			if len(p.parts) != 7 || p.sealed != 14 || p.seq != 15 {
				t.Fatalf("published state %d parts, sealed=%d latest=%d", len(p.parts), p.sealed, p.seq)
			}
		}
		os.Exit(0)
	}
	for _, publish := range []string{"no", "yes"} {
		t.Run("published="+publish, func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestWALDuringCompaction$", "-test.timeout=30s")
			cmd.Env = append(os.Environ(), "OPEN_VLOGS_TEST_MERGE_DIR="+dir, "OPEN_VLOGS_TEST_MERGE_DONE="+publish)
			if b, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("%v %s", err, b)
			}
			db := openTest(t, dir, testOptions())
			got := readTest(t, db, tenantA, ScanOptions{})
			if len(got) != 15 {
				t.Fatalf("recovered %d of 15 rows", len(got))
			}
			seen := map[string]int{}
			for _, r := range got {
				seen[r.Fields["_msg"]]++
			}
			for i := range 13 {
				if seen[fmt.Sprintf("before %d", i)] != 1 {
					t.Fatalf("row %d: %v", i, seen)
				}
			}
			if seen["concurrent checkpoint"] != 1 || seen["in WAL only"] != 1 {
				t.Fatalf("recovered %v", seen)
			}
		})
	}
}

func TestRetirementWhileCompacting(t *testing.T) {
	for _, op := range []string{"detach", "delete", "merge", "close"} {
		t.Run(op, func(t *testing.T) {
			db := openTest(t, t.TempDir(), testOptions())
			finish := pauseSmallMerge(t, db)
			done := make(chan error, 1)
			go func() {
				switch op {
				case "detach":
					done <- db.Detach("20261225")
				case "delete":
					n, err := db.Delete(t.Context(), tenantA, func(logdata.Row) bool { return true })
					if err == nil && n != 13 {
						err = fmt.Errorf("deleted %d rows", n)
					}
					done <- err
				case "merge":
					done <- db.Merge(t.Context(), "")
				case "close":
					done <- db.Close()
				}
			}()
			if db.maintenance.TryLock() {
				db.maintenance.Unlock()
				finish()
				t.Fatal("retirement gate released before publication")
			}
			finish()
			select {
			case err := <-done:
				requireOK(t, err)
			case <-time.After(10 * time.Second):
				t.Fatal("maintenance did not finish")
			}
			if op == "close" {
				return
			}
			if op == "detach" {
				requireOK(t, db.Attach("20261225"))
			}
			want := 13
			if op == "delete" {
				want = 0
			}
			if got := len(readTest(t, db, tenantA, ScanOptions{})); got != want {
				t.Fatalf("got %d rows, want %d", got, want)
			}
		})
	}
}
