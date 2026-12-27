package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func stagedOptions(mode string) Options {
	o := testOptions()
	o.Durability = mode
	o.DisableBackground = false
	o.FlushInterval = time.Hour
	o.HotBytes = 1
	o.CompressedBufferBytes = 8 << 20
	o.CacheBytes = 1 << 20
	return o
}

// Wait only for the already scheduled worker. Flush would also persist
// compressed sections, changing what the test is meant to observe.
func awaitStaging(t *testing.T, db *DB) {
	t.Helper()
	db.writer.Lock()
	defer db.writer.Unlock()
	if db.sealing != nil {
		requireOK(t, db.finishSeal())
	}
	if d := db.Status(); d.FailedFlushes != 0 {
		t.Fatal(d)
	}
}

func TestReserveResidentFilters(t *testing.T) {
	w := partWriter{buffer: new(bytes.Buffer)}
	// Multiple appends share a single column area and a single filter
	// tail, while dictionary filters live in their column metadata.
	for _, tnt := range []logdata.Tenant{tenantA, tenantB} {
		rows := indexedEvents(maxBlockRows + 700)
		requireOK(t, w.append(tnt, rows))
		want := 0
		for _, b := range w.blocks {
			for _, c := range b.Columns {
				if c.DictItems == 0 {
					want += len(c.Filter)
				}
			}
		}
		if want == 0 || w.filterBytes != want || w.buffer.Available() < want {
			t.Fatalf("reserved=%d available=%d filters=%d", w.filterBytes, w.buffer.Available(), want)
		}
	}
	before := w.buffer.Cap()
	a := w.asResident()
	if cap(a.resident) != before || a.size-a.dataEnd != int64(w.filterBytes) {
		t.Fatalf("before=%d after=%d dataEnd=%d size=%d", before, cap(a.resident), a.dataEnd, a.size)
	}
}

func TestGroupedCheckpoint(t *testing.T) {
	for _, mode := range []string{"sync", "buffered"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			o := stagedOptions(mode)
			db := openTest(t, root, o)
			const rowsPerSection = 1103
			var expected []logdata.Row
			var normalized int64
			for i := range 3 {
				rows := seqRows(len(expected), rowsPerSection)
				for j, r := range rows {
					r.Fields["session"] = fmt.Sprintf("account_%d_user_%d", i, j)
					r.Fields["level"] = []string{"error", "info", "warn"}[j%3]
					normalized += int64(r.Size())
				}
				if i == 1 {
					requireOK(t, db.Write(t.Context(), tenantA, rows))
				} else {
					requireOK(t, db.WritePacked(t.Context(), tenantA, packTestRows(rows)))
				}
				expected = append(expected, rows...)
				awaitStaging(t, db)
				st := db.Status()
				if st.Pending != len(expected) || st.PendingBytes != normalized || st.Rows != int64(len(expected)) || st.Parts != 0 || st.StagedBytes <= 0 || st.StagedBytes > o.CompressedBufferBytes || (mode == "sync") != (st.WALBytes > 0) {
					t.Fatalf("section %d: %+v", i, st)
				}
				checkSequence(t, db, len(expected))
			}
			rb := testRow(tenantB, testTime.UnixNano(), "another project")
			requireOK(t, db.Write(t.Context(), tenantB, []logdata.Row{rb}))
			normalized += int64(rb.Size())
			awaitStaging(t, db)
			check := func(t *testing.T, d *DB) {
				t.Helper()
				rows := readTest(t, d, tenantA, ScanOptions{})
				if len(rows) != len(expected) {
					t.Fatal(len(rows))
				}
				for i, r := range rows {
					if r.Time != expected[i].Time || !maps.Equal(r.Fields, expected[i].Fields) {
						t.Fatal(i, r, expected[i])
					}
				}
				if b := readTest(t, d, tenantB, ScanOptions{}); len(b) != 1 || !maps.Equal(b[0].Fields, rb.Fields) {
					t.Fatal(b)
				}
				// Verify a hit through a lazy filter, including a non-zero
				// offset in the concatenated part after publication.
				stats := new(ScanStats)
				rs := readTest(t, d, tenantA, ScanOptions{Hints: []Hint{{Field: "session", Value: "account_2_user_57"}}, Stats: stats, Columns: []string{"session"}})
				found := false
				for _, r := range rs {
					found = found || r.Fields["session"] == "account_2_user_57"
				}
				if !found {
					t.Fatal("false negative", stats)
				}
				count := 0
				requireOK(t, d.ScanBlocks(t.Context(), tenantA, ScanOptions{}, func(b *ColumnBlock) error {
					if !b.Ordered() {
						return errors.New("still scanning a pending row batch")
					}
					s, e := b.SelectTime(0, 0)
					if e != nil {
						return e
					}
					vals, e := b.Column("level")
					if e != nil {
						return e
					}
					for i := range s.Len() {
						if vals.At(s.At(i)) == "warn" {
							count++
						}
					}
					return nil
				}))
				if count != 3*(rowsPerSection/3) {
					t.Fatal(count)
				}
			}
			check(t, db)
			db.mu.RLock()
			view := db.captureLocked()
			db.mu.RUnlock()
			func() {
				defer view.release()
				requireOK(t, db.Flush())
				st := db.Status()
				if st.StagedBytes != 0 || st.Parts != 1 || st.Pending != 0 || st.WALBytes != 0 || st.RawBytes != normalized || st.Rows != int64(len(expected)+1) {
					t.Fatal(st)
				}
				total := 0
				requireOK(t, view.scan(t.Context(), tenantA, ScanOptions{Reverse: true}, func(rows []logdata.Row) error { total += len(rows); return nil }))
				if total != len(expected) {
					t.Fatal(total)
				}
			}()
			check(t, db)
			a := db.days["20261225"].parts[0]
			f, err := os.Open(a.path)
			requireOK(t, err)
			count, err := VerifyPart(t.Context(), f, a.size, "20261225")
			requireOK(t, f.Close())
			requireOK(t, err)
			if int(count) != len(expected)+1 {
				t.Fatal(count)
			}
			requireOK(t, db.Close())
			db = openTest(t, root, testOptions())
			check(t, db)
		})
	}
}

func TestStagedCrash(t *testing.T) {
	if dir := os.Getenv("OV_TEST_STAGED_DIR"); dir != "" {
		mode := os.Getenv("OV_TEST_STAGED_MODE")
		db, err := Open(dir, stagedOptions(mode))
		requireOK(t, err)
		requireOK(t, db.Write(t.Context(), tenantA, seqRows(0, 32)))
		requireOK(t, db.Flush())
		for i := range 3 {
			requireOK(t, db.WritePacked(t.Context(), tenantA, packTestRows(seqRows(32+i*1024, 1024))))
			awaitStaging(t, db)
		}
		checkSequence(t, db, 3104)
		if st := db.Status(); st.Parts != 1 || st.Pending != 3072 || st.StagedBytes == 0 {
			t.Fatal(st)
		}
		os.Exit(0)
	}
	for _, mode := range []string{"sync", "buffered"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run=^TestStagedCrash$")
			cmd.Env = append(os.Environ(), "OV_TEST_STAGED_DIR="+dir, "OV_TEST_STAGED_MODE="+mode)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("%s: %s", err, out)
			}
			db := openTest(t, dir, testOptions())
			expected := 3104
			if mode == "buffered" {
				expected = 32
			}
			checkSequence(t, db, expected)
			requireOK(t, db.Write(t.Context(), tenantA, seqRows(expected, 12)))
			requireOK(t, db.Close())
			checkSequence(t, openTest(t, dir, testOptions()), expected+12)
		})
	}
}

func TestStagedBudgetAndDrain(t *testing.T) {
	o := stagedOptions("sync")
	o.CompressedBufferBytes = -1
	if db, e := Open(t.TempDir(), o); e == nil {
		_ = db.Close()
		t.Fatal("accepted negative budget")
	}
	for _, budget := range []int64{0, 1, 8 << 20} {
		t.Run(fmt.Sprint(budget), func(t *testing.T) {
			o := stagedOptions("buffered")
			o.CompressedBufferBytes = budget
			db := openTest(t, t.TempDir(), o)
			for i := range maxStagedSections + 1 {
				requireOK(t, db.Write(t.Context(), tenantA, seqRows(i*13, 13)))
				awaitStaging(t, db)
				st := db.Status()
				if st.StagedBytes > budget || st.StagedBytes < 0 {
					t.Fatal(st)
				}
				if budget <= 1 && st.Parts != i+1 {
					t.Fatal(st)
				}
				if budget > 1 && (i < maxStagedSections) != (st.StagedBytes > 0) {
					t.Fatal(i, st)
				}
			}
			if st := db.Status(); st.StagedBytes != 0 || st.Pending != 0 || budget > 1 && st.Parts != 1 {
				t.Fatal(st)
			}
			checkSequence(t, db, (maxStagedSections+1)*13)
		})
	}
}

func TestStagedAdministration(t *testing.T) {
	for _, op := range []string{"snapshot", "merge", "detach", "delete", "expire", "close"} {
		t.Run(op, func(t *testing.T) {
			o := stagedOptions("buffered")
			root := t.TempDir()
			db := openTest(t, root, o)
			for i := range 2 {
				requireOK(t, db.Write(t.Context(), tenantA, seqRows(i*127, 127)))
				awaitStaging(t, db)
			}
			if db.Status().StagedBytes <= 0 {
				t.Fatal(db.Status())
			}
			n := 254
			switch op {
			case "snapshot":
				_, err := db.Snapshot("")
				requireOK(t, err)
			case "merge":
				requireOK(t, db.Merge(t.Context(), ""))
			case "detach":
				requireOK(t, db.Detach("20261225"))
				requireOK(t, db.Attach("20261225"))
			case "delete":
				count, err := db.Delete(t.Context(), tenantA, func(r logdata.Row) bool { return r.Fields["_msg"] == "253" })
				requireOK(t, err)
				if count != 1 {
					t.Fatal(count)
				}
				n--
			case "expire":
				db.writer.Lock()
				err := db.removeDay(db.days["20261225"], false)
				db.writer.Unlock()
				requireOK(t, err)
				n = 0
			case "close":
				requireOK(t, db.Close())
				db = openTest(t, root, o)
			}
			if st := db.Status(); st.StagedBytes != 0 || st.Pending != 0 {
				t.Fatal(st)
			}
			checkSequence(t, db, n)
		})
	}
}

func TestStagedReadsAndCorruption(t *testing.T) {
	db := openTest(t, t.TempDir(), stagedOptions("sync"))
	rows := seqRows(0, maxBlockRows)
	for i, r := range indexedEvents(maxBlockRows) {
		rows[i].Fields["session"] = r.Fields["session"]
	}
	requireOK(t, db.Write(t.Context(), tenantA, rows))
	awaitStaging(t, db)
	p := db.days["20261225"]
	a := p.staged[0]
	if int64(len(a.resident)) <= a.dataEnd {
		t.Fatal("fixture needs a lazy filter")
	}
	ctx, cancel := context.WithCancel(t.Context())
	f := lazyPart{part: a, ctx: ctx}
	buf := make([]byte, 4)
	if n, e := f.ReadAt(buf, a.size-2); n != 2 || e != io.EOF {
		t.Fatal(n, e)
	}
	if n, e := f.ReadAt(buf, a.size); n != 0 || e != io.EOF {
		t.Fatal(n, e)
	}
	if _, e := f.ReadAt(buf, -1); e == nil {
		t.Fatal("negative offset accepted")
	}
	cancel()
	if _, e := f.ReadAt(buf, 0); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	for _, pos := range []int64{a.dataEnd - 1, a.dataEnd} {
		a.resident[pos] ^= 0xf
		if err := db.Flush(); err == nil {
			t.Fatal("checkpoint accepted corruption", pos)
		}
		a.resident[pos] ^= 0xf
		if st := db.Status(); st.Parts != 0 || st.StagedBytes == 0 || st.WALBytes == 0 || p.sealed != 0 {
			t.Fatal(st)
		}
	}
	requireOK(t, db.Flush())
	checkSequence(t, db, len(rows))
}

func TestStagedBudgetAcrossDays(t *testing.T) {
	o := stagedOptions("sync")
	db := openTest(t, t.TempDir(), o)
	ctx := t.Context()
	today := seqRows(0, 421)
	yesterday := seqRows(0, 421)
	for i, r := range yesterday {
		yesterday[i] = testRow(tenantA, r.Time-int64(dayLength), r.Fields["_msg"])
	}
	requireOK(t, db.Write(ctx, tenantA, today))
	awaitStaging(t, db)
	initial := db.Status().StagedBytes
	if initial < 1024 {
		t.Fatal(initial)
	}
	// Leave too little space to admit a second section. The other
	// day's bytes must stay charged throughout the forced checkpoint.
	db.writer.Lock()
	db.opts.CompressedBufferBytes = initial + initial/2
	db.writer.Unlock()
	requireOK(t, db.Write(ctx, tenantA, yesterday))
	awaitStaging(t, db)
	if st := db.Status(); st.StagedBytes != initial || st.Pending != len(today) || st.Parts != 1 || st.Rows != 842 {
		t.Fatal(st)
	}
	requireOK(t, db.Write(ctx, tenantA, seqRows(421, 421)))
	awaitStaging(t, db)
	if st := db.Status(); st.StagedBytes != 0 || st.Pending != 0 || st.Parts != 2 || st.Rows != 1263 {
		t.Fatal(st)
	}
	if got := len(readTest(t, db, tenantA, ScanOptions{Parallelism: 3})); got != 1263 {
		t.Fatal(got)
	}
}

func TestStagedTimerAndHotSuffix(t *testing.T) {
	o := stagedOptions("sync")
	o.HotBytes = 24 << 10
	o.FlushInterval = 100 * time.Millisecond
	db := openTest(t, t.TempDir(), o)
	requireOK(t, db.Write(t.Context(), tenantA, seqRows(0, 500)))
	awaitStaging(t, db)
	requireOK(t, db.Write(t.Context(), tenantA, seqRows(500, 1)))
	checkSequence(t, db, 501)
	deadline := time.Now().Add(10 * time.Second)
	for {
		st := db.Status()
		if st.Pending == 0 && st.WALBytes == 0 && st.StagedBytes == 0 && st.Parts >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(st)
		}
		time.Sleep(time.Millisecond)
	}
	checkSequence(t, db, 501)
}
