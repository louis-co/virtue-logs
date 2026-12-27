package backup

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
)

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

var now = time.Date(2026, 5, 12, 3, 4, 5, 123456789, time.UTC)
var account = logdata.Tenant{Account: 7, Project: 4}

func fixture(t *testing.T) ([]string, Options) {
	t.Helper()
	path := t.TempDir()
	db, err := store.Open(filepath.Join(path, "original"), store.Options{Now: func() time.Time { return now }, DisableBackground: true})
	check(t, err)
	for i := range 2 {
		id := account
		id.Project += uint32(i)
		for j := range 2 {
			ts := now.AddDate(0, 0, -j).UnixNano()
			row := logdata.Row{Time: ts, Fields: map[string]string{"service": "demo", "_stream": "{service=\"demo\"}", "_msg": fmt.Sprintf("event %d", i)}}
			check(t, db.Write(t.Context(), id, []logdata.Row{row, row}))
			check(t, db.Flush())
		}
	}
	paths, err := db.Snapshot("")
	check(t, err)
	check(t, db.Close())
	return paths, Options{Archive: filepath.Join(path, "portable.tar")}
}

func makeBackup(t *testing.T) (Options, Report) {
	t.Helper()
	snapshots, o := fixture(t)
	r, err := Create(t.Context(), CreateOptions{Options: o, Snapshots: snapshots})
	check(t, err)
	if r.Rows != 8 || len(r.Partitions) != 2 || r.Bytes <= 0 || r.SHA256 == "" || !r.Verified {
		t.Fatal(r)
	}
	return o, r
}

func TestRoundTrip(t *testing.T) {
	o, created := makeBackup(t)
	data, err := os.ReadFile(o.Archive)
	check(t, err)
	if fmt.Sprintf("%x", sha256.Sum256(data)) != created.SHA256 || int64(len(data)) != created.ArchiveBytes {
		t.Fatal("digest or length mismatch")
	}
	tr := tar.NewReader(bytes.NewReader(data))
	count := 0
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		check(t, err)
		if h.Typeflag != tar.TypeReg || h.Mode != 0600 {
			t.Fatal(h)
		}
		count++
	}
	if count != 8 {
		t.Fatal(count)
	}
	list, err := List(t.Context(), o)
	check(t, err)
	if list.Verified || list.Rows != 8 || list.SHA256 != "" {
		t.Fatal(list)
	}
	o.ExpectedSHA256 = created.SHA256
	verified, err := Verify(t.Context(), o)
	check(t, err)
	if verified.SHA256 != created.SHA256 || !verified.Verified {
		t.Fatal(verified)
	}
	dest := filepath.Join(t.TempDir(), "restore")
	o.DryRun = true
	plan, err := Restore(t.Context(), o, dest)
	check(t, err)
	if !plan.DryRun || plan.Rows != 8 {
		t.Fatal(plan)
	}
	if _, err := os.Lstat(dest); !os.IsNotExist(err) {
		t.Fatal("dry run left an output")
	}
	o.DryRun = false
	o.Prefix = "20260511"
	restored, err := Restore(t.Context(), o, dest)
	if linkArchives {
		if !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("expected unsupported directory restore, got %v", err)
		}
		if _, err := os.Lstat(dest); !os.IsNotExist(err) {
			t.Fatal("unsupported restore left an output")
		}
		return
	}
	check(t, err)
	if restored.Rows != 4 || len(restored.Partitions) != 1 {
		t.Fatal(restored)
	}
	db, err := store.Open(dest, store.Options{Now: func() time.Time { return now }, DisableBackground: true})
	check(t, err)
	defer db.Close()
	if !slices.Equal(db.Status().Partitions, []string{"20260511"}) {
		t.Fatal(db.Status())
	}
	var rows []logdata.Row
	check(t, db.Scan(t.Context(), account, store.ScanOptions{}, func(part []logdata.Row) error { rows = append(rows, part...); return nil }))
	if len(rows) != 2 || rows[0].Time != rows[1].Time || rows[0].Fields["_msg"] != "event 0" {
		t.Fatal(rows)
	}
	if _, err := Restore(t.Context(), o, dest); !errors.Is(err, os.ErrExist) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := Verify(ctx, o); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
