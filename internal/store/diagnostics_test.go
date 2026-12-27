package store

import (
	"github.com/louis-co/open-vlogs/internal/logdata"
	"testing"
)

func TestDetailsIdentifyOnlySingleStreamBlocks(t *testing.T) {
	db := openTest(t, t.TempDir(), testOptions())
	a, b := testRow(tenantA, testTime.UnixNano(), "a"), testRow(tenantA, testTime.UnixNano()+1, "b")
	b.Fields["_stream"] = `{app="worker"}`
	requireOK(t, db.Write(t.Context(), tenantA, []logdata.Row{a, a}))
	requireOK(t, db.Flush())
	requireOK(t, db.Write(t.Context(), tenantA, []logdata.Row{a, b}))
	requireOK(t, db.Flush())
	var stats ScanStats
	readTest(t, db, tenantA, ScanOptions{Details: true, Stats: &stats})
	counts := make(map[string]int)
	for _, c := range stats.Columns {
		counts[c.Stream]++
	}
	if len(counts) != 2 || counts[a.Fields["_stream"]] == 0 || counts[""] == 0 {
		t.Fatal(counts)
	}
	stats = ScanStats{}
	readTest(t, db, tenantA, ScanOptions{Details: true, Stats: &stats, Columns: []string{"_msg"}})
	for _, c := range stats.Columns {
		if c.Stream != "" {
			t.Fatal("labels in projected statistics", c)
		}
	}
}

func TestStatusTracksPendingRewritesAndReopen(t *testing.T) {
	root := t.TempDir()
	db := openTest(t, root, testOptions())
	rows := seqRows(0, 4099)
	rows[0], rows[4098] = rows[4098], rows[0]
	var raw int64
	for _, r := range rows {
		raw += int64(r.Size())
	}
	requireOK(t, db.Write(t.Context(), tenantA, rows))
	checkTime := func(s Status) {
		if s.FirstTime != testTime.UnixNano() || s.LastTime != testTime.UnixNano()+4098 {
			t.Fatal("unexpected time bounds", s)
		}
	}
	s := db.Status()
	checkTime(s)
	if s.WALBytes <= 0 || s.WALBytes != s.Bytes || s.PendingBytes != raw || s.WALTransactions != 2 {
		t.Fatal("pending sizes", s)
	}
	requireOK(t, db.Flush())
	s = db.Status()
	checkTime(s)
	if s.PendingBytes != 0 || s.WALBytes != 0 || s.RawBytes != raw || s.Blocks != 2 || s.PartBytes != s.Bytes {
		t.Fatal("sealed sizes", s)
	}
	_, err := db.Snapshot("")
	requireOK(t, err)
	if n, err := db.SnapshotCount(); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	requireOK(t, db.Write(t.Context(), tenantA, rows[:1]))
	requireOK(t, db.Merge(t.Context(), ""))
	s = db.Status()
	checkTime(s)
	if s.ActiveMerges != 0 || s.Merges != 1 || s.MergedRows != 4100 || s.MergedBytes == 0 || s.MergeNanos == 0 || s.UnknownBytesRows != 0 {
		t.Fatal("merge counters", s)
	}
	requireOK(t, db.Close())
	s = openTest(t, root, testOptions()).Status()
	checkTime(s)
	if s.RawBytes != raw+int64(rows[0].Size()) || s.Merges != 0 || s.WALSyncs != 0 {
		t.Fatal("reopened counters", s)
	}
}

func TestPendingDiagnostics(t *testing.T) {
	db := openTest(t, t.TempDir(), testOptions())
	rows := seqRows(0, 2)
	rows[0].Fields["rare"] = "present"
	requireOK(t, db.Write(t.Context(), tenantA, rows))
	for _, projected := range []bool{true, false} {
		stats := ScanStats{}
		o := ScanOptions{Stats: &stats, Details: true}
		if projected {
			o.Columns = []string{"_msg", "rare"}
		}
		got := readTest(t, db, tenantA, o)
		if len(got) != 2 || stats.BlocksRead != 1 || stats.RowsRead != 2 || stats.BytesRead != 0 || stats.RawBytes == 0 || stats.ValuesRead == 0 {
			t.Fatal(stats)
		}
		want := 6
		if projected {
			want = 2
		}
		if len(stats.Columns) != want {
			t.Fatal(stats.Columns)
		}
		for _, c := range stats.Columns {
			if c.Rows != 2 || c.Part != "inmemory" || c.DictBytes != 0 || c.FilterBytes != 0 || c.Bytes <= 0 {
				t.Fatal(c)
			}
			if (c.Name == "rare" || c.Name == "_msg") && c.Kind != "inmemory" {
				t.Fatal(c)
			}
			if c.Name == "app" && (c.Kind != "const" || c.Bytes != 4) {
				t.Fatal(c)
			}
			if projected != (c.Stream == "") {
				t.Fatal("exposed projected stream", c)
			}
		}
	}
}
