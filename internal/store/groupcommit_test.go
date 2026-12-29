package store

import (
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

// Hold the commit lock while preparers join so the test does not depend on
// filesystem speed. A canceled transaction must leave no hole in the WAL.
func writeTogether(t *testing.T, db *DB, fail bool) {
	t.Helper()
	db.writer.Lock()
	const n = 18
	canceled, stop := context.WithCancel(t.Context())
	defer stop()
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			tenant := tenantA
			if i%2 == 1 {
				tenant = tenantB
			}
			ctx := t.Context()
			if i%3 == 0 {
				ctx = canceled
			}
			err := db.Write(ctx, tenant, []logdata.Row{testRow(tenant, testTime.UnixNano()+int64(i), "batch")})
			if i%3 == 0 {
				if !errors.Is(err, context.Canceled) {
					t.Errorf("wanted cancellation, got %v", err)
				}
			} else if (err != nil) != fail {
				t.Errorf("fail=%v, got %v", fail, err)
			}
		})
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		db.queue.mu.Lock()
		g := db.queue.open
		all := g != nil && len(g.txns) == n
		db.queue.mu.Unlock()
		if all {
			break
		}
		if time.Now().After(deadline) {
			db.writer.Unlock()
			wg.Wait()
			t.Fatal("concurrent submissions did not join one commit group")
		}
		runtime.Gosched()
	}
	stop()
	db.writer.Unlock()
	wg.Wait()
}

func TestGroupCommitCrash(t *testing.T) {
	if dir := os.Getenv("OV_TEST_GROUP_CRASH"); dir != "" {
		db, err := Open(dir, testOptions())
		requireOK(t, err)
		writeTogether(t, db, false)
		if db.transactions.Load() != 12 || db.syncs.Load() != 1 {
			t.Fatalf("got %d records in %d syncs", db.transactions.Load(), db.syncs.Load())
		}
		os.Exit(0)
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestGroupCommitCrash$")
	cmd.Env = append(os.Environ(), "OV_TEST_GROUP_CRASH="+dir)
	if data, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, data)
	}
	db := openTest(t, dir, testOptions())
	for j, tenant := range []logdata.Tenant{tenantA, tenantB} {
		rows := readTest(t, db, tenant, ScanOptions{})
		if len(rows) != 6 {
			t.Fatalf("tenant %v: %d rows", tenant, len(rows))
		}
		seen := make(map[int]bool)
		for _, r := range rows {
			i := int(r.Time - testTime.UnixNano())
			if seen[i] || i%2 != j || i%3 == 0 || r.Fields["_stream_id"] != logdata.StreamID(tenant, r.Fields["_stream"]) {
				t.Fatalf("unexpected row %v", r)
			}
			seen[i] = true
		}
	}
}

func TestGroupCommitRejectAndRecover(t *testing.T) {
	db := openTest(t, t.TempDir(), testOptions())
	db.opts.MinFreeBytes = 1 << 62
	writeTogether(t, db, true)
	if db.syncs.Load() != 0 || db.Status().Rows != 0 {
		t.Fatal("published failed commit")
	}
	db.opts.MinFreeBytes = 1
	writeTogether(t, db, false)
	if db.syncs.Load() != 1 || db.Status().Rows != 12 {
		t.Fatal("pending writer failed to recover")
	}
}

func TestLegacyAndCurrentWAL(t *testing.T) {
	db := openTest(t, t.TempDir(), testOptions())
	requireOK(t, db.Write(t.Context(), tenantA, seqRows(0, 3)))
	p := db.days["20261225"]
	original, err := os.ReadFile(filepath.Join(p.dir, "active.wal"))
	requireOK(t, err)
	if string(original[:4]) != "OWL2" {
		t.Fatal("expected new envelope")
	}
	// OWL1 stored the sequence inside, instead of before, the Snappy block.
	raw, err := snappy.Decode(nil, original[walHeader+8:])
	requireOK(t, err)
	raw = append(slices.Clone(original[walHeader:walHeader+8]), raw...)
	packed := snappy.Encode(nil, raw)
	header := binary.LittleEndian.AppendUint32([]byte("OWL1"), uint32(len(packed)))
	header = binary.LittleEndian.AppendUint32(header, crc32.Checksum(packed, crcTable))
	header = binary.LittleEndian.AppendUint32(header, crc32.Checksum(header, crcTable))
	legacy := append(header, packed...)
	requireOK(t, p.wal.Truncate(0))
	_, err = p.wal.WriteAt(legacy, 0)
	requireOK(t, err)
	_, err = p.wal.Seek(int64(len(legacy)), 0)
	requireOK(t, err)
	p.walSize = int64(len(legacy))
	requireOK(t, db.Write(t.Context(), tenantA, seqRows(3, 4)))
	requireOK(t, db.WritePacked(t.Context(), tenantA, packTestRows(seqRows(7, 600))))
	requireOK(t, db.Write(t.Context(), tenantA, seqRows(607, 4)))
	requireOK(t, db.WritePacked(t.Context(), tenantA, packTestRows(seqRows(611, 300))))
	requireOK(t, p.wal.Close())
	p.seq = 0
	p.hot = nil
	p.hotSize = 0
	p.wal = nil
	requireOK(t, p.recoverWAL())
	if p.seq != 5 || len(p.hot) != 5 {
		t.Fatal("missing transaction")
	}
	if p.hot[2].packed == nil || p.hot[3].packed != nil || p.hot[4].packed == nil ||
		p.hot[2].generation == 0 || p.hot[2].generation == p.hot[4].generation {
		t.Fatal("lost packed layout or reused a cache identity")
	}
	checkSequence(t, db, 911)
	requireOK(t, db.Flush())
	checkSequence(t, db, 911)
}

func FuzzDecodeWALEnvelope(f *testing.F) {
	f.Add([]byte("invalid"), true)
	f.Add([]byte("invalid2"), false)
	f.Fuzz(func(t *testing.T, data []byte, legacy bool) { _, _, _ = unmarshalBatch(data, "20261225", legacy) })
}

func TestGroupWritesAcrossEpoch(t *testing.T) {
	o := testOptions()
	o.Retention = 95 * 365 * 24 * time.Hour
	db := openTest(t, t.TempDir(), o)
	requireOK(t, db.Write(t.Context(), tenantA, []logdata.Row{testRow(tenantA, -1, "before"), testRow(tenantA, 0, "after")}))
	if !slices.Equal(db.Status().Partitions, []string{"19691231", "19700101"}) {
		t.Fatal(db.Status())
	}
	bad := testRow(tenantA, 1, "bad")
	bad.Fields[string(make([]byte, 129))] = "rejected"
	if db.Write(t.Context(), tenantA, []logdata.Row{bad}) == nil {
		t.Fatal("accepted field that cannot be replayed")
	}
	if s := db.Status(); s.WALSyncs != 2 || s.WALTransactions != 2 || s.Rows != 2 {
		t.Fatal(s)
	}
}

func TestGroupWaitPolicy(t *testing.T) {
	now := time.Unix(2, 0)
	for _, tc := range []struct {
		name                     string
		writers, bytes           int
		last, pause              time.Duration
		failed, queued, otherDay bool
		want                     time.Duration
	}{
		{name: "first write", bytes: 300},
		{name: "serial", writers: 1, bytes: 300, last: 4 * time.Millisecond},
		{name: "slow small", writers: 4, bytes: 300, last: 4 * time.Millisecond, want: 2 * maxGroupDelay},
		{name: "slow large", writers: 4, bytes: (16 << 10) + 1, last: 4 * time.Millisecond, want: maxGroupDelay},
		{name: "queued", writers: 4, bytes: 300, last: 4 * time.Millisecond, queued: true, want: 2 * maxGroupDelay},
		{name: "moderate", writers: 4, bytes: 300, last: time.Millisecond, want: 200 * time.Microsecond},
		{name: "fast", writers: 4, bytes: 300, last: 300 * time.Microsecond},
		{name: "different day", writers: 4, bytes: 300, last: 4 * time.Millisecond, otherDay: true},
		{name: "idle", writers: 4, bytes: 300, last: 4 * time.Millisecond, pause: groupIdle},
		{name: "failed", writers: 4, bytes: 300, last: 4 * time.Millisecond, failed: true},
		{name: "too large", writers: 8, bytes: 1 << 20, last: 4 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var q commitQueue
			if tc.writers > 0 {
				prev := &commitGroup{day: "20261004", txns: make([]*transaction, tc.writers)}
				if tc.otherDay {
					prev.day = "20261003"
				}
				if tc.failed {
					prev.err = os.ErrPermission
				}
				q.active = tc.writers
				q.leave(prev, now.Add(-tc.last), now)
			}
			g, lead, saving := q.join("20261004", &transaction{batch: batch{size: tc.bytes}})
			if !lead || saving != nil || q.active != 1 {
				t.Fatal("queue did not drain")
			}
			ready, delay := q.wait(g, tc.queued, now.Add(tc.pause))
			if delay != tc.want || (ready == nil) != (tc.want == 0) {
				t.Fatalf("wait=%v (channel %v), want %v", delay, ready, tc.want)
			}
		})
	}
}

func TestGroupWaitReleasesOnNewBatch(t *testing.T) {
	for _, tc := range []struct {
		name, day string
		bytes     int
		lead      bool
	}{
		{"full", "day", 100, false},
		{"other partition", "next", 100, true},
		{"byte limit", "day", maxGroupBytes, true},
		{"larger mean", "day", 2 << 20, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			q := commitQueue{day: "day", target: 4, last: now, delay: maxGroupDelay}
			first, _, _ := q.join("day", &transaction{batch: batch{size: 1 << 20}})
			ready, _ := q.wait(first, false, now)
			if ready == nil {
				t.Fatal("missing signal")
			}
			if tc.name == "full" {
				for range 2 {
					q.join("day", &transaction{batch: batch{size: 100}})
				}
				select {
				case <-ready:
					t.Fatal("early wake")
				default:
				}
			}
			_, lead, _ := q.join(tc.day, &transaction{batch: batch{size: tc.bytes}})
			if lead != tc.lead {
				t.Fatalf("new group=%t", lead)
			}
			select {
			case <-ready:
			default:
				t.Fatal("did not release leader")
			}
		})
	}
}

func TestBusyGroupByteLimit(t *testing.T) {
	var q commitQueue
	join := func(day string, n int) (*commitGroup, bool) {
		g, lead, _ := q.join(day, &transaction{batch: batch{size: n}})
		return g, lead
	}
	day := "20261225"
	g, first := join(day, maxGroupBytes/busyWriters)
	if !first {
		t.Fatal("no leader")
	}
	for i := 1; i < busyWriters; i++ {
		next, lead := join(day, maxGroupBytes/busyWriters)
		if lead || next != g || g.byteLimit() != maxGroupBytes {
			t.Fatal("ordinary group changed", i)
		}
	}
	for i := maxGroupBytes; i < busyGroupBytes; i += 1 << 20 {
		next, lead := join(day, 1<<20)
		if lead || next != g || g.byteLimit() != busyGroupBytes {
			t.Fatal("busy group split", i)
		}
	}
	if g.size != busyGroupBytes {
		t.Fatal(g.size)
	}
	tail, lead := join(day, 1)
	if !lead || tail == g {
		t.Fatal("group exceeded byte limit")
	}
	other, lead := join("20261226", 1)
	if !lead || other == tail {
		t.Fatal("group crossed a day")
	}
	now := time.Now()
	for _, done := range []*commitGroup{g, tail, other} {
		q.leave(done, now, now.Add(2*time.Millisecond))
	}
	q.open = nil
	solo, lead := join(day, 100)
	if q.active != 1 || !lead || solo.byteLimit() != maxGroupBytes {
		t.Fatal("busy limit carried over")
	}

	var normal commitQueue
	normal.join(day, &transaction{batch: batch{size: maxGroupBytes}})
	if _, lead, _ := normal.join(day, &transaction{batch: batch{size: 1}}); !lead {
		t.Fatal("light traffic exceeded ordinary byte limit")
	}
}

func TestBusyGroupRecentPressure(t *testing.T) {
	now := time.Now()
	const day = "20261225"
	q := commitQueue{day: day, last: now, target: busyWriters + 1}
	if !q.busy(day, now.Add(groupIdle-1)) || q.busy(day, now.Add(groupIdle)) || q.busy("20261226", now) {
		t.Fatal("recent overlap must expire with the coalescing window and on a day change")
	}
	q.target = busyWriters
	if q.busy(day, now) {
		t.Fatal("light traffic inherited busy threshold")
	}
	q.active = busyWriters + 1
	if !q.busy(day, now.Add(time.Hour)) {
		t.Fatal("current writers must take precedence over history")
	}
}
