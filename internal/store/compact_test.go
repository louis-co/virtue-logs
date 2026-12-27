package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func seedDense(t *testing.T, db *DB, parts int) *partition {
	t.Helper()
	for j := range parts {
		rows := make([]logdata.Row, maxBlockRows/2+1)
		tenant := tenantA
		if j%2 != 0 {
			tenant = tenantB
		}
		for i := range rows {
			r := testRow(tenant, testTime.UnixNano()+int64(i), fmt.Sprintf("order %d %d", j, i))
			if i%11 == 0 {
				r.Fields["rare"] = "yes"
			}
			rows[i] = r
		}
		requireOK(t, db.Write(t.Context(), tenant, rows))
		requireOK(t, db.Flush())
	}
	return db.days["20261225"]
}

func TestDenseCompactionChecksumsAndReaders(t *testing.T) {
	dir := t.TempDir()
	db := openTest(t, dir, testOptions())
	p := seedDense(t, db, 8)
	if !denseParts(p.parts) || denseParts([]*part{{blocks: p.parts[0].blocks}}) {
		t.Fatal("format or density detection")
	}
	pinned := db.captureLocked()
	before := slices.Clone(p.parts)
	requireOK(t, db.compactSmall(p))
	if len(p.parts) != 1 || len(p.parts[0].blocks) != 8 {
		t.Fatal(len(p.parts))
	}
	if db.Status().MergedRows != 8*(maxBlockRows/2+1) {
		t.Fatal(db.Status())
	}
	seen := 0
	requireOK(t, pinned.scan(t.Context(), tenantB, ScanOptions{}, func(rows []logdata.Row) error { seen += len(rows); return nil }))
	if seen != 4*(maxBlockRows/2+1) {
		t.Fatal(seen)
	}
	for _, old := range before {
		if _, err := os.Stat(old.path); err != nil {
			t.Fatal(err)
		}
	}
	pinned.release()
	for _, old := range before {
		if _, err := os.Stat(old.path); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("part retained", err)
		}
	}
	requireOK(t, db.Close())
	db = openTest(t, dir, testOptions())
	for j, tenant := range []logdata.Tenant{tenantA, tenantB} {
		got := readTest(t, db, tenant, ScanOptions{})
		if len(got) != seen {
			t.Fatal(len(got))
		}
		keys := map[string]bool{}
		for _, r := range got {
			keys[r.Fields["_msg"]] = true
		}
		for n := j; n < 8; n += 2 {
			for i := range maxBlockRows/2 + 1 {
				if !keys[fmt.Sprintf("order %d %d", n, i)] {
					t.Fatal("missing", n, i)
				}
			}
		}
	}
}

func TestDenseMergeRefusesDamagedColumn(t *testing.T) {
	db := openTest(t, t.TempDir(), testOptions())
	p := seedDense(t, db, 2)
	old := slices.Clone(p.parts)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := db.rewrite(ctx, p, old, nil, nil, true); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	f, err := os.OpenFile(old[1].path, os.O_RDWR, 0)
	requireOK(t, err)
	var data [1]byte
	_, err = f.ReadAt(data[:], 0)
	requireOK(t, err)
	data[0] ^= 0xff
	_, err = f.WriteAt(data[:], 0)
	requireOK(t, err)
	requireOK(t, f.Close())
	if _, err := db.rewrite(t.Context(), p, old, nil, nil, true); err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatal(err)
	}
	if !slices.Equal(old, p.parts) || db.Status().Merges != 0 {
		t.Fatal("failed merge published")
	}
}
