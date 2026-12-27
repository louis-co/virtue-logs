package store

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"golang.org/x/sys/unix"
)

func orphanFixture(t *testing.T) (string, *DB, []string) {
	t.Helper()
	root := t.TempDir()
	db := openTest(t, root, testOptions())
	for i := range 2 {
		requireOK(t, db.Write(t.Context(), tenantA, []logdata.Row{
			testRow(tenantA, testTime.UnixNano()+int64(i), "today"),
			testRow(tenantA, testTime.Add(-dayLength).UnixNano()+int64(i), "yesterday"),
		}))
		requireOK(t, db.Flush())
	}
	snapshots, err := db.Snapshot("")
	requireOK(t, err)
	if len(snapshots) != 2 {
		t.Fatal(snapshots)
	}
	return root, db, snapshots
}

func orphanTemp(t *testing.T, parent, prefix string) string {
	t.Helper()
	dir, err := os.MkdirTemp(parent, prefix)
	requireOK(t, err)
	return dir
}

func orphanExists(t *testing.T, path string, want bool) {
	t.Helper()
	_, err := os.Lstat(path)
	if want && err != nil || !want && !os.IsNotExist(err) {
		t.Fatalf("expected %s present=%v, got %v", path, want, err)
	}
}

func orphanLinks(t *testing.T, path string) int {
	t.Helper()
	var st unix.Stat_t
	requireOK(t, unix.Lstat(path, &st))
	return int(st.Nlink)
}

func TestOrphanStartupRecovery(t *testing.T) {
	root, db, finalized := orphanFixture(t)
	active, retired := db.days["20261225"], db.days["20261224"]
	base := filepath.Dir(finalized[1])
	partial := orphanTemp(t, base, ".snapshot-")
	complete := orphanTemp(t, base, ".snapshot-")
	empty := orphanTemp(t, base, ".snapshot-")
	unused := orphanTemp(t, filepath.Dir(active.dir), ".expired-")
	first := active.parts[0].path
	requireOK(t, os.Link(first, filepath.Join(partial, filepath.Base(first))))
	for _, p := range active.parts {
		requireOK(t, os.Link(p.path, filepath.Join(complete, filepath.Base(p.path))))
	}
	requireOK(t, os.Link(filepath.Join(active.dir, "manifest.json"), filepath.Join(complete, "manifest.json")))
	// Neither a second opener nor an ordinary maintenance tick may reclaim
	// the current owner's work. Detach leaves the day on disk.
	if other, err := Open(root, testOptions()); err == nil {
		other.Close()
		t.Fatal("second opener acquired the store")
	}
	requireOK(t, db.Detach(active.day))
	requireOK(t, db.Cleanup())
	for _, path := range []string{active.dir, partial, complete, empty, unused} {
		orphanExists(t, path, true)
	}
	if orphanLinks(t, first) != 4 {
		t.Fatal("unexpected initial link count")
	}
	requireOK(t, db.Close())
	// Interrupt removeDay immediately after its rename.
	expired := orphanTemp(t, filepath.Dir(retired.dir), ".expired-")
	requireOK(t, os.Rename(retired.dir, filepath.Join(expired, retired.day)))
	saved := filepath.Join(finalized[0], filepath.Base(retired.parts[0].path))
	if orphanLinks(t, saved) != 2 {
		t.Fatal("retired snapshot must still share its part")
	}
	for range 2 {
		db = openTest(t, root, testOptions())
		if st := db.Status(); st.LastError != "" || st.Rows != 2 || !slices.Equal(st.Partitions, []string{active.day}) {
			t.Fatal(st)
		}
		for _, path := range []string{partial, complete, empty, unused, expired} {
			orphanExists(t, path, false)
		}
		if orphanLinks(t, first) != 2 || orphanLinks(t, saved) != 1 {
			t.Fatal("wrong remaining link counts")
		}
		got, err := db.Snapshots()
		requireOK(t, err)
		if !slices.Equal(got, finalized) || len(readTest(t, db, tenantA, ScanOptions{})) != 2 {
			t.Fatal("published snapshots or live data changed")
		}
		for i, path := range got {
			restore := t.TempDir()
			requireOK(t, os.CopyFS(filepath.Join(restore, "partitions", filepath.Base(filepath.Dir(path))), os.DirFS(path)))
			copyDB := openTest(t, restore, testOptions())
			rows := readTest(t, copyDB, tenantA, ScanOptions{})
			if len(rows) != 2 || rows[0].Fields["_msg"] != []string{"yesterday", "today"}[i] {
				t.Fatal(rows)
			}
			requireOK(t, copyDB.Close())
		}
		requireOK(t, db.Close())
	}
}

func TestOrphanSnapshotAmbiguity(t *testing.T) {
	root, db, snapshots := orphanFixture(t)
	active := db.days["20261225"]
	part := active.parts[0].path
	base := filepath.Dir(snapshots[1])
	var keep []string
	for i, suffix := range []string{"notes", "01", "4294967296", "7.bak", "8", "9", "10", "11", "12", "13"} {
		dir := filepath.Join(base, ".snapshot-"+suffix)
		requireOK(t, os.Mkdir(dir, 0700))
		file := filepath.Join(dir, filepath.Base(part))
		switch i {
		case 4:
			requireOK(t, os.WriteFile(file, []byte("private"), 0600))
		case 5:
			requireOK(t, os.Symlink(part, file))
		case 6:
			requireOK(t, os.Link(part, file))
			requireOK(t, os.WriteFile(filepath.Join(dir, "notes"), nil, 0600))
		case 7:
			requireOK(t, os.Link(part, file))
			requireOK(t, os.Link(filepath.Join(active.dir, "manifest.json"), filepath.Join(dir, "manifest.json")))
		case 8:
			requireOK(t, os.Link(part, file))
			requireOK(t, os.Mkdir(filepath.Join(dir, "nested"), 0700))
		case 9:
			requireOK(t, os.Link(active.parts[1].path, file))
		default:
			requireOK(t, os.Link(part, file))
		}
		keep = append(keep, file)
	}
	outside := t.TempDir()
	target := filepath.Join(outside, ".snapshot-123")
	requireOK(t, os.Mkdir(target, 0700))
	for path, dst := range map[string]string{
		filepath.Join(base, ".snapshot-14"):              target,
		filepath.Join(root, "snapshots", "20261223"):     outside,
		filepath.Join(root, "partitions", ".expired-14"): target,
	} {
		requireOK(t, os.Symlink(dst, path))
		keep = append(keep, path)
	}
	invalid := filepath.Join(root, "snapshots", "20260230", ".snapshot-15")
	requireOK(t, os.MkdirAll(invalid, 0700))
	keep = append(keep, invalid, target)
	// No remaining live source. Even a well-named part may be the only copy.
	inactive := orphanTemp(t, filepath.Dir(snapshots[0]), ".snapshot-")
	inactiveFile := filepath.Join(inactive, filepath.Base(db.days["20261224"].parts[0].path))
	requireOK(t, os.Link(db.days["20261224"].parts[0].path, inactiveFile))
	requireOK(t, db.Close())
	requireOK(t, os.Rename(filepath.Join(root, "partitions", "20261224"), filepath.Join(root, "manual-detach")))
	keep = append(keep, inactiveFile, filepath.Join(root, "manual-detach", "manifest.json"))
	before := orphanLinks(t, part)
	for range 2 {
		db = openTest(t, root, testOptions())
		st := db.Status()
		if !strings.Contains(st.LastError, "orphan recovery") || len(st.LastError) > 160 || strings.Contains(st.LastError, root) || st.FailedFlushes != 0 {
			t.Fatal(st)
		}
		for _, path := range keep {
			orphanExists(t, path, true)
		}
		if orphanLinks(t, part) != before {
			t.Fatal("part links changed despite ambiguous contents")
		}
		requireOK(t, db.Close())
	}
}

func TestOrphanExpiredValidation(t *testing.T) {
	root, db, _ := orphanFixture(t)
	p := db.days["20261224"]
	parts := filepath.Dir(p.dir)
	requireOK(t, db.Close())
	part := filepath.Base(p.parts[0].path)
	var keep []string
	var retry string
	for i, kind := range []string{"foreign", "nested", "symlink", "bad part", "bad manifest", "invalid wal", "snapshot copy", "extra day", "wrong day", "missing part", "active day", "linked wal", "retry"} {
		name := filepath.Join(parts, fmt.Sprintf(".expired-%d", i))
		requireOK(t, os.Mkdir(name, 0700))
		day, source := p.day, p.dir
		if kind == "wrong day" {
			day = "20261223"
		}
		if kind == "active day" {
			day = "20261225"
			source = filepath.Join(parts, day)
		}
		dir := filepath.Join(name, day)
		requireOK(t, os.Mkdir(dir, 0700))
		entries, err := os.ReadDir(source)
		requireOK(t, err)
		for _, entry := range entries {
			data, err := os.ReadFile(filepath.Join(source, entry.Name()))
			requireOK(t, err)
			requireOK(t, os.WriteFile(filepath.Join(dir, entry.Name()), data, 0600))
		}
		manifest := filepath.Join(dir, "manifest.json")
		wal := filepath.Join(dir, "active.wal")
		switch kind {
		case "foreign":
			requireOK(t, os.WriteFile(filepath.Join(dir, "notes"), nil, 0600))
		case "nested":
			requireOK(t, os.Mkdir(filepath.Join(dir, "notes"), 0700))
		case "symlink":
			requireOK(t, os.Remove(wal))
			requireOK(t, os.Symlink(filepath.Join(p.dir, "active.wal"), wal))
		case "linked wal":
			requireOK(t, os.Remove(wal))
			requireOK(t, os.Link(filepath.Join(p.dir, "active.wal"), wal))
		case "bad part":
			requireOK(t, os.WriteFile(filepath.Join(dir, part), []byte("mine"), 0600))
		case "bad manifest":
			requireOK(t, os.WriteFile(manifest, []byte("{}"), 0600))
		case "invalid wal":
			requireOK(t, os.WriteFile(wal, []byte("mine"), 0600))
		case "snapshot copy":
			requireOK(t, os.Remove(wal))
		case "extra day":
			requireOK(t, os.Mkdir(filepath.Join(name, "20261222"), 0700))
		case "missing part":
			requireOK(t, os.Remove(filepath.Join(dir, part)))
		case "retry":
			retry = name
			requireOK(t, os.Rename(manifest, filepath.Join(dir, expiryReceipt)))
			requireOK(t, os.Remove(filepath.Join(dir, part)))
			continue
		}
		keep = append(keep, manifest)
	}
	requireOK(t, os.Rename(p.dir, filepath.Join(root, "detached")))
	for range 2 {
		db = openTest(t, root, testOptions())
		for _, path := range keep {
			orphanExists(t, path, true)
		}
		orphanExists(t, retry, false)
		requireOK(t, db.Close())
	}
}

func TestOrphanRecoveryGates(t *testing.T) {
	root, db, snaps := orphanFixture(t)
	parts := filepath.Join(root, "partitions")
	expired := orphanTemp(t, parts, ".expired-")
	temp := orphanTemp(t, filepath.Dir(snaps[0]), ".snapshot-")
	requireOK(t, db.Close())
	marker := filepath.Join(root, RestoreMarker)
	requireOK(t, os.WriteFile(marker, nil, 0600))
	db = openTest(t, root, testOptions())
	requireOK(t, db.Close())
	orphanExists(t, temp, true)
	orphanExists(t, expired, true)
	requireOK(t, os.Remove(marker))

	// A malformed active day must fail startup before any orphan unlink.
	bad := filepath.Join(parts, "20261220")
	requireOK(t, os.Mkdir(bad, 0700))
	requireOK(t, os.WriteFile(filepath.Join(bad, "manifest.json"), []byte("bad"), 0600))
	if other, err := Open(root, testOptions()); err == nil {
		other.Close()
		t.Fatal("opened malformed active day")
	}
	orphanExists(t, temp, true)
	orphanExists(t, expired, true)
}

func TestOrphanSymlinkParents(t *testing.T) {
	root, db, snaps := orphanFixture(t)
	requireOK(t, db.Close())
	for _, parent := range []string{"snapshots", "partitions"} {
		path := filepath.Join(root, parent)
		saved := filepath.Join(root, parent+"-saved")
		requireOK(t, os.Rename(path, saved))
		requireOK(t, os.Symlink(saved, path))
		if parent == "snapshots" {
			day := filepath.Base(filepath.Dir(snaps[0]))
			stage := orphanTemp(t, filepath.Join(saved, day), ".snapshot-")
			db = openTest(t, root, testOptions())
			if _, err := db.Snapshot(""); err == nil {
				t.Fatal("publication followed symlink")
			}
			if err := db.ExpireSnapshots(1); err == nil {
				t.Fatal("expiry followed symlink")
			}
			requireOK(t, db.Close())
			orphanExists(t, stage, true)
		} else {
			stage := orphanTemp(t, saved, ".expired-")
			if other, err := Open(root, testOptions()); err == nil {
				other.Close()
				t.Fatal("opened symlinked partitions")
			}
			orphanExists(t, stage, true)
		}
		requireOK(t, os.Remove(path))
		requireOK(t, os.Rename(saved, path))
	}
}

func TestOrphanExpiryWithPendingWAL(t *testing.T) {
	root, db, _ := orphanFixture(t)
	p := db.days["20261224"]
	requireOK(t, db.Write(t.Context(), tenantA, []logdata.Row{testRow(tenantA, testTime.Add(-dayLength).UnixNano(), "pending")}))
	wal, err := os.ReadFile(filepath.Join(p.dir, "active.wal"))
	requireOK(t, err)
	if len(wal) == 0 {
		t.Fatal("no WAL frame")
	}
	// Capture the pre-close layout without moving the open day.
	expired := orphanTemp(t, filepath.Dir(p.dir), ".expired-")
	dir := filepath.Join(expired, p.day)
	requireOK(t, os.Mkdir(dir, 0700))
	requireOK(t, os.WriteFile(filepath.Join(dir, "active.wal"), wal, 0600))
	requireOK(t, os.Link(filepath.Join(p.dir, "manifest.json"), filepath.Join(dir, "manifest.json")))
	for _, part := range p.parts {
		requireOK(t, os.Link(part.path, filepath.Join(dir, filepath.Base(part.path))))
	}
	requireOK(t, db.Close())
	requireOK(t, os.Rename(p.dir, filepath.Join(root, "detached")))
	db = openTest(t, root, testOptions())
	orphanExists(t, expired, false)
	orphanExists(t, filepath.Join(root, "detached", "manifest.json"), true)
	requireOK(t, db.Close())
}
