package store

import (
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func TestBufferedVisibilityAndValidation(t *testing.T) {
	o := testOptions()
	o.Durability = "wrong"
	if db, err := Open(t.TempDir(), o); err == nil {
		db.Close()
		t.Fatal("unsupported durability setting accepted")
	}
	o.Durability = "buffered"
	dir := t.TempDir()
	db := openTest(t, dir, o)
	r := testRow(tenantA, testTime.UnixNano(), "written")
	if db.WriteStrict(t.Context(), tenantA, []logdata.Row{r}) == nil {
		t.Fatal("accepted strict write to RAM")
	}
	for _, bad := range []string{"_msg", "_stream", strings.Repeat("x", 129)} {
		broken := testRow(tenantA, r.Time, "x")
		if len(bad) > 128 {
			broken.Fields[bad] = "value"
		} else {
			delete(broken.Fields, bad)
		}
		if db.Write(t.Context(), tenantA, []logdata.Row{broken}) == nil {
			t.Fatal("accepted malformed row")
		}
	}
	requireOK(t, db.Write(t.Context(), tenantA, []logdata.Row{r}))
	if s := db.Status(); !s.Buffered || s.Pending != 1 || s.WALBytes != 0 || s.WALSyncs != 0 || s.WALTransactions != 0 {
		t.Fatal(s)
	}
	if got := readTest(t, db, tenantA, ScanOptions{}); len(got) != 1 || got[0].Fields["_msg"] != "written" {
		t.Fatal(got)
	}
	requireOK(t, db.Close())
	next := openTest(t, dir, testOptions())
	if next.Buffered() || next.Status().Rows != 1 {
		t.Fatal(next.Status())
	}
}

func TestBufferedCrashAndModeSwitch(t *testing.T) {
	if dir := os.Getenv("OV_TEST_BUFFERED_DIR"); dir != "" {
		event := os.Getenv("OV_TEST_BUFFERED_EVENT")
		o := testOptions()
		if event != "synced" {
			o.Durability = "buffered"
		}
		db, err := Open(dir, o)
		requireOK(t, err)
		requireOK(t, db.Write(t.Context(), tenantA, []logdata.Row{testRow(tenantA, testTime.UnixNano(), event)}))
		if event == "flushed" {
			requireOK(t, db.Flush())
		}
		os.Exit(0) // Deliberately skip graceful close.
	}
	dir := t.TempDir()
	for _, event := range []string{"synced", "lost", "flushed", "also lost"} {
		cmd := exec.Command(os.Args[0], "-test.run=^TestBufferedCrashAndModeSwitch$")
		cmd.Env = append(os.Environ(), "OV_TEST_BUFFERED_DIR="+dir, "OV_TEST_BUFFERED_EVENT="+event, "GORACE=atexit_sleep_ms=0")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v %s", err, out)
		}
	}
	db := openTest(t, dir, testOptions())
	got := readTest(t, db, tenantA, ScanOptions{})
	if len(got) != 2 || got[0].Fields["_msg"] != "synced" || got[1].Fields["_msg"] != "flushed" {
		t.Fatal(got)
	}
	requireOK(t, db.Write(t.Context(), tenantA, []logdata.Row{testRow(tenantA, testTime.UnixNano(), "synced again")}))
	requireOK(t, db.Close())
	reopened := openTest(t, dir, testOptions())
	if s := reopened.Status(); s.Rows != 3 {
		t.Fatal(s)
	}
}
