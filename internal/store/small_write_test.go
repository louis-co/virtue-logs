package store

import (
	"os"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// Isolate the work leading up to a synchronous append without timing the disk.
// Reject just before the WAL write, after validation, encoding and admission.
func BenchmarkPrepareSingleRow(b *testing.B) {
	db := &DB{opts: testOptions(), space: func() (int64, int64, error) { return 0, 0, ErrLowSpace }}
	rows := []logdata.Row{testRow(tenantA, testTime.UnixNano(), "request")}
	b.ReportAllocs()
	for b.Loop() {
		if err := db.Write(b.Context(), tenantA, rows); err != ErrLowSpace {
			b.Fatal(err)
		}
	}
}

func TestSingleWriteOwnershipAndRejection(t *testing.T) {
	db := openTest(t, t.TempDir(), testOptions())
	rows := []logdata.Row{testRow(tenantA, testTime.UnixNano(), "saved")}
	requireOK(t, db.WriteStrict(t.Context(), tenantA, rows))
	rows[0] = testRow(tenantA, testTime.UnixNano(), "reused")
	if got := readTest(t, db, tenantA, ScanOptions{}); len(got) != 1 || got[0].Fields["_msg"] != "saved" {
		t.Fatal("store retained caller's row slice")
	}
	lo, hi := db.IngestBounds()
	for _, ts := range []int64{lo - 1, hi + 1} {
		rows[0] = testRow(tenantA, ts, "out of window")
		if db.WriteStrict(t.Context(), tenantA, rows) == nil {
			t.Fatal("accepted invalid strict write")
		}
		ctx, drops := logdata.TrackTimeDrops(t.Context())
		requireOK(t, db.Write(ctx, tenantA, rows))
		if drops.Load() != 1 {
			t.Fatal("missing drop receipt")
		}
	}
	db.opts.MinFreeBytes = 1 << 62
	rows[0] = testRow(tenantA, testTime.UnixNano(), "low space")
	if err := db.Write(t.Context(), tenantA, rows); err != ErrLowSpace {
		t.Fatal(err)
	}
	if s := db.Status(); s.WALSyncs != 1 || s.WALTransactions != 1 || s.Rows != 1 {
		t.Fatalf("unexpected commits %+v", s)
	}
}

// A pipe accepts the small frame but cannot sync it. Even a fully written
// frame must not advance the sequence or become visible if Sync fails.
func TestSingleWriteSyncFailure(t *testing.T) {
	db := openTest(t, t.TempDir(), testOptions())
	requireOK(t, db.Write(t.Context(), tenantA, seqRows(0, 1)))
	p := db.days["20261225"]
	file, size, seq := p.wal, p.walSize, p.seq
	reader, writer, err := os.Pipe()
	requireOK(t, err)
	defer reader.Close()
	defer writer.Close()
	p.wal = writer
	// Rolling back a pipe also fails. Restore the healthy partition for Close.
	defer func() { p.wal, p.poisoned = file, nil }()
	if err := db.WriteStrict(t.Context(), tenantA, seqRows(1, 1)); err == nil {
		t.Fatal("acknowledged a failed sync")
	}
	requireOK(t, writer.Close())
	var header [walHeader]byte
	if n, err := reader.Read(header[:]); n != len(header) || err != nil {
		t.Fatalf("frame did not reach pipe, read %d bytes, err %v", n, err)
	}
	if p.poisoned == nil || p.seq != seq || p.walSize != size || len(p.hot) != 1 || db.syncs.Load() != 1 || db.transactions.Load() != 1 {
		t.Fatal("published an unsynced record")
	}
}
