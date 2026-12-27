package store

import (
	"github.com/louis-co/open-vlogs/internal/logdata"
	"testing"
)

func TestWriteStrictWindow(t *testing.T) {
	db := openTest(t, t.TempDir(), testOptions())
	lower, upper := db.IngestBounds()
	rows := []logdata.Row{testRow(tenantA, lower, "lower"), testRow(tenantA, upper, "upper")}
	for _, outside := range []int64{lower - 1, upper + 1} {
		if err := db.WriteStrict(t.Context(), tenantA, append(rows, testRow(tenantA, outside, "out"))); err == nil {
			t.Fatalf("out-of-window event %d accepted", outside)
		}
		if len(readTest(t, db, tenantA, ScanOptions{})) != 0 {
			t.Fatal("strict retention rejection wrote the valid prefix")
		}
	}
	requireOK(t, db.WriteStrict(t.Context(), tenantA, rows))
	if got := len(readTest(t, db, tenantA, ScanOptions{})); got != 2 {
		t.Fatal(got)
	}
}

func TestWriteStrictProbe(t *testing.T) {
	db := openTest(t, t.TempDir(), testOptions())
	requireOK(t, db.WriteStrict(t.Context(), tenantA, nil))
	db.space = func() (int64, int64, error) { return 0, 1, nil }
	if err := db.WriteStrict(t.Context(), tenantA, nil); err != ErrLowSpace {
		t.Fatalf("read-only probe: %v", err)
	}
	requireOK(t, db.Close())
	if err := db.WriteStrict(t.Context(), tenantA, nil); err != ErrClosed {
		t.Fatalf("closed probe: %v", err)
	}
	opts := testOptions()
	opts.Durability = "buffered"
	buffered := openTest(t, t.TempDir(), opts)
	if buffered.WriteStrict(t.Context(), tenantA, nil) == nil {
		t.Fatal("buffered store acknowledged preflight")
	}
}
