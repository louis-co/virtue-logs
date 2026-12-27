package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func checkSequence(t *testing.T, db *DB, n int) {
	t.Helper()
	rows := readTest(t, db, tenantA, ScanOptions{})
	if len(rows) != n {
		t.Fatalf("got %d rows, want %d", len(rows), n)
	}
	seen := make([]bool, n)
	for _, r := range rows {
		i, err := strconv.Atoi(r.Fields["_msg"])
		if err != nil || i < 0 || i >= n || seen[i] || r.Time != testTime.UnixNano()+int64(i) {
			t.Fatalf("duplicate or invalid row %+v", r)
		}
		seen[i] = true
	}
}

func seqRows(start, n int) []logdata.Row {
	rows := make([]logdata.Row, n)
	for i := range rows {
		rows[i] = testRow(tenantA, testTime.UnixNano()+int64(start+i), strconv.Itoa(start+i))
	}
	return rows
}

func TestCrashDuringSeal(t *testing.T) {
	if dir := os.Getenv("OPEN_VLOGS_TEST_SEAL_DIR"); dir != "" {
		db, err := Open(dir, testOptions())
		requireOK(t, err)
		requireOK(t, db.Write(t.Context(), tenantA, seqRows(0, 511)))
		p := db.days["20261225"]
		s := pendingSeal(p)
		s.build()
		requireOK(t, s.err)
		requireOK(t, db.Write(t.Context(), tenantA, seqRows(511, 107)))
		checkSequence(t, db, 618)
		orig := p.walSize
		phase := os.Getenv("OPEN_VLOGS_TEST_SEAL_PHASE")
		if phase != "unpublished" {
			if phase == "rotated" {
				db.opts.HotBytes = 128
			}
			db.writer.Lock()
			requireOK(t, db.install(s))
			db.writer.Unlock()
			if (phase == "rotated") != (p.walSize == orig-s.offset) {
				t.Fatalf("bad WAL length %d after %s", p.walSize, phase)
			}
			checkSequence(t, db, 618)
			if d := db.Status(); d.Pending != 107 || d.Parts != 1 {
				t.Fatal(d)
			}
			db.opts.HotBytes = 16 << 20
		}
		requireOK(t, db.Write(t.Context(), tenantA, seqRows(618, 43)))
		os.Exit(0)
	}
	for _, phase := range []string{"unpublished", "retained", "rotated"} {
		t.Run(phase, func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run=^TestCrashDuringSeal$")
			cmd.Env = append(os.Environ(), "OPEN_VLOGS_TEST_SEAL_DIR="+dir, "OPEN_VLOGS_TEST_SEAL_PHASE="+phase)
			if data, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("%s %s", err, data)
			}
			db := openTest(t, dir, testOptions())
			checkSequence(t, db, 661)
			requireOK(t, db.Write(t.Context(), tenantA, seqRows(661, 7)))
			requireOK(t, db.Close())
			checkSequence(t, openTest(t, dir, testOptions()), 668)
		})
	}
}

func TestConcurrentSealsWithAdministration(t *testing.T) {
	o := testOptions()
	o.DisableBackground = false
	o.FlushInterval = time.Hour
	o.HotBytes = 32 << 10
	dir := t.TempDir()
	db := openTest(t, dir, o)
	var wg sync.WaitGroup
	ctx := t.Context()
	const writers, batches, n = 3, 7, 163
	for i := range writers {
		wg.Go(func() {
			for j := range batches {
				if err := db.Write(ctx, tenantA, seqRows((i*batches+j)*n, n)); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Go(func() {
		var last int
		for i := range 32 {
			count := 0
			err := db.ScanBlocks(ctx, tenantA, ScanOptions{}, func(b *ColumnBlock) error {
				s, e := b.SelectTime(0, 0)
				count += s.Len()
				return e
			})
			if err != nil || count < last {
				t.Errorf("iteration %d: %d after %d, %v", i, count, last, err)
				return
			}
			last = count
			_ = db.Status()
		}
	})
	wg.Go(func() {
		if _, err := db.Snapshot(""); err != nil {
			t.Error(err)
		}
		if _, err := db.Delete(ctx, tenantA, func(logdata.Row) bool { return false }); err != nil {
			t.Error(err)
		}
		if err := db.Merge(ctx, ""); err != nil {
			t.Error(err)
		}
	})
	wg.Wait()
	const total = writers * batches * n
	checkSequence(t, db, total)
	requireOK(t, db.Write(ctx, tenantA, seqRows(total, 400)))
	requireOK(t, db.Detach("20261225"))
	requireOK(t, db.Attach("20261225"))
	checkSequence(t, db, total+400)
	requireOK(t, db.Write(ctx, tenantA, seqRows(total+400, 398)))
	requireOK(t, db.Close())
	checkSequence(t, openTest(t, dir, o), total+798)
}

func TestFailedBuildKeepsPriorWAL(t *testing.T) {
	db := openTest(t, t.TempDir(), testOptions())
	requireOK(t, db.Write(t.Context(), tenantA, seqRows(0, 20)))
	p := db.days["20261225"]
	job := pendingSeal(p)
	job.err = fmt.Errorf("test build: %w", os.ErrPermission)
	if !errors.Is(db.install(job), os.ErrPermission) || !p.retrySeal {
		t.Fatal("build error was not recorded")
	}
	checkSequence(t, db, 20)
	requireOK(t, db.Write(context.Background(), tenantA, seqRows(20, 10)))
	if p.retrySeal || len(p.parts) != 1 || db.Status().Pending != 10 {
		t.Fatal("did not retry the previous build")
	}
	checkSequence(t, db, 30)
}
