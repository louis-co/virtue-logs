package store

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// MkdirTemp and CreateTemp append the canonical decimal spelling of a uint32.
func storeTempName(name, prefix string) bool {
	s, ok := strings.CutPrefix(name, prefix)
	if !ok {
		return false
	}
	n, err := strconv.ParseUint(s, 10, 32)
	return err == nil && strconv.FormatUint(n, 10) == s
}

func generatedPart(name string) bool {
	base, ok := strings.CutSuffix(name, ".ovl")
	return ok && storeTempName(base, "part-")
}

// All orphan operations use single directory entries relative to pinned
// directories. Never recurse into a candidate or remove unexamined entries.
type orphanDir struct{ *os.File }

const orphanDirFlags = unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_RDONLY | unix.O_CLOEXEC

func (d orphanDir) child(name string) (orphanDir, error) {
	fd, err := unix.Openat(int(d.Fd()), name, orphanDirFlags, 0)
	if err != nil {
		return orphanDir{}, err
	}
	return orphanDir{os.NewFile(uintptr(fd), name)}, nil
}

func orphanRoot(path string) (orphanDir, error) {
	// macOS uses these system aliases for temporary directories.
	if runtime.GOOS == "darwin" {
		for _, alias := range []string{"/var", "/tmp"} {
			if strings.HasPrefix(path, alias+"/") {
				if target, _ := os.Readlink(alias); target == "private"+alias || target == "/private"+alias {
					path = "/private" + path
				}
			}
		}
	}
	f, err := os.Open("/")
	if err != nil {
		return orphanDir{}, err
	}
	d := orphanDir{f}
	for name := range strings.SplitSeq(path, "/") {
		if name == "" {
			continue
		}
		next, err := d.child(name)
		d.Close()
		if err != nil {
			return orphanDir{}, err
		}
		d = next
	}
	return d, nil
}

func (d orphanDir) stat(name string) (unix.Stat_t, error) {
	var st unix.Stat_t
	err := unix.Fstatat(int(d.Fd()), name, &st, unix.AT_SYMLINK_NOFOLLOW)
	return st, err
}

func (d orphanDir) privateDir(name string) (orphanDir, error) {
	child, err := d.child(name)
	if err != nil {
		return orphanDir{}, err
	}
	fi, err := child.Stat()
	if err != nil || fi.Mode() != os.ModeDir|0700 {
		child.Close()
		return orphanDir{}, os.ErrInvalid
	}
	return child, nil
}

// Bound the work set for a single abandoned directory. Unusual layouts,
// including oversized ones, require operator inspection.
func (d orphanDir) files() (map[string]unix.Stat_t, error) {
	const maxFiles = 65536
	names, err := d.Readdirnames(maxFiles + 1)
	if err != nil && err != io.EOF || len(names) > maxFiles {
		return nil, os.ErrInvalid
	}
	files := make(map[string]unix.Stat_t, len(names))
	for _, name := range names {
		st, err := d.stat(name)
		if err != nil || st.Mode != unix.S_IFREG|0600 {
			return nil, os.ErrInvalid
		}
		files[name] = st
	}
	return files, nil
}

func (d orphanDir) unlink(name string, want unix.Stat_t) error {
	st, err := d.stat(name)
	if err != nil || st.Dev != want.Dev || st.Ino != want.Ino || st.Mode != want.Mode || st.Size != want.Size {
		return os.ErrInvalid
	}
	return unix.Unlinkat(int(d.Fd()), name, 0)
}

func (d orphanDir) removeChild(child orphanDir) error {
	if err := child.Sync(); err != nil {
		return err
	}
	var st unix.Stat_t
	if err := unix.Fstat(int(child.Fd()), &st); err != nil {
		return err
	}
	cur, err := d.stat(child.Name())
	if err != nil || st.Dev != cur.Dev || st.Ino != cur.Ino {
		return os.ErrInvalid
	}
	if err := unix.Unlinkat(int(d.Fd()), child.Name(), unix.AT_REMOVEDIR); err != nil {
		return err
	}
	return d.Sync()
}

// Called once under the exclusive store lock, before starting maintenance.
// Ambiguity must neither prevent opening the store nor trigger broad deletion.
// Report one bounded diagnostic without exposing operator-supplied path names.
func (db *DB) recoverOrphans(entries []os.DirEntry) {
	var skipped int
	defer func() {
		if skipped != 0 {
			msg := fmt.Sprintf("orphan recovery: %d unresolved entries, inspect snapshots and partitions for temporary directories", skipped)
			db.lastError.Store(&msg)
		}
	}()
	root, err := orphanRoot(db.root)
	if err != nil {
		skipped++
		return
	}
	defer root.Close()
	if _, err := root.stat(RestoreMarker); !errors.Is(err, unix.ENOENT) {
		return
	}
	parts, err := root.child("partitions")
	if err != nil {
		skipped++
		return
	}
	defer parts.Close()
	for _, e := range entries {
		if storeTempName(e.Name(), ".expired-") && db.recoverExpired(parts, e.Name()) != nil {
			skipped++
		}
	}
	snaps, err := root.child("snapshots")
	if errors.Is(err, unix.ENOENT) {
		return
	}
	if err != nil {
		skipped++
		return
	}
	defer snaps.Close()
	days, err := snaps.Readdirnames(-1)
	if err != nil {
		skipped++
		return
	}
	for _, day := range days {
		if dayRE.MatchString(day) && validPrefix(day) {
			skipped += db.recoverSnapshotDay(parts, snaps, day)
		}
	}
}

func (db *DB) recoverSnapshotDay(parts, snaps orphanDir, day string) int {
	base, err := snaps.child(day)
	if err != nil {
		return 1
	}
	defer base.Close()
	names, err := base.Readdirnames(-1)
	if err != nil {
		return 1
	}
	var skipped int
	for _, name := range names {
		if storeTempName(name, ".snapshot-") && db.recoverSnapshot(parts, base, day, name) != nil {
			skipped++
		}
	}
	return skipped
}

func (db *DB) recoverSnapshot(parts, base orphanDir, day, name string) error {
	temp, err := base.privateDir(name)
	if err != nil {
		return err
	}
	defer temp.Close()
	files, err := temp.files()
	if err != nil {
		return err
	}
	if len(files) == 0 {
		return base.removeChild(temp)
	}
	// A crash can leave a prefix of the hard links, with the manifest
	// linked last. A copy, a different generation or a missing source day
	// may be the sole remaining backup. Never infer ownership from nlink.
	p := db.days[day]
	if p == nil {
		return os.ErrInvalid
	}
	source, err := parts.child(day)
	if err != nil {
		return err
	}
	defer source.Close()
	_, complete := files["manifest.json"]
	count := len(files)
	if complete {
		count--
		if count != len(p.parts) {
			return os.ErrInvalid
		}
	}
	if count > len(p.parts) {
		return os.ErrInvalid
	}
	for _, a := range p.parts[:count] {
		n := filepath.Base(a.path)
		if _, ok := files[n]; !ok || !generatedPart(n) {
			return os.ErrInvalid
		}
	}
	for n, st := range files {
		src, err := source.stat(n)
		if err != nil || src.Dev != st.Dev || src.Ino != st.Ino {
			return os.ErrInvalid
		}
	}
	// Undo publication in reverse order so a second interruption leaves
	// another recognizable prefix.
	if complete {
		if err := temp.unlink("manifest.json", files["manifest.json"]); err != nil {
			return err
		}
	}
	for i := count - 1; i >= 0; i-- {
		n := filepath.Base(p.parts[i].path)
		if err := temp.unlink(n, files[n]); err != nil {
			return err
		}
	}
	return base.removeChild(temp)
}

const expiryReceipt = ".expiring-manifest"

func (db *DB) recoverExpired(parts orphanDir, name string) error {
	temp, err := parts.privateDir(name)
	if err != nil {
		return err
	}
	defer temp.Close()
	names, err := temp.Readdirnames(2)
	if err == io.EOF && len(names) == 0 {
		return parts.removeChild(temp)
	}
	if err != nil || len(names) != 1 {
		return os.ErrInvalid
	}
	day := names[0]
	if !dayRE.MatchString(day) || !validPrefix(day) || db.days[day] != nil {
		return os.ErrInvalid
	}
	dir, err := temp.privateDir(day)
	if err != nil {
		return err
	}
	defer dir.Close()
	files, err := dir.files()
	if err != nil {
		return err
	}
	if len(files) != 0 && !dir.expiredFiles(day, files) {
		return os.ErrInvalid
	}
	// The original expiry may have stopped before syncing its rename.
	// Persist both sides before removing anything in the retired day.
	if err := temp.Sync(); err != nil {
		return err
	}
	if err := parts.Sync(); err != nil {
		return err
	}
	if len(files) != 0 {
		if err := dir.removeExpiredFiles(files); err != nil {
			return err
		}
	}
	if err := temp.removeChild(dir); err != nil {
		return err
	}
	return parts.removeChild(temp)
}

// Link the checked manifest under a distinct name before the first unlink.
// This records that we saw the complete day (including its WAL), so a retry
// can distinguish our own partial cleanup from an unrelated snapshot copy.
func (d orphanDir) removeExpiredFiles(files map[string]unix.Stat_t) error {
	st, retry := files[expiryReceipt]
	if !retry {
		fd := int(d.Fd())
		if err := unix.Linkat(fd, "manifest.json", fd, expiryReceipt, 0); err != nil {
			return err
		}
		st = files["manifest.json"]
	}
	if err := d.Sync(); err != nil {
		return err
	}
	for n, file := range files {
		if n != expiryReceipt {
			if err := d.unlink(n, file); err != nil {
				return err
			}
		}
	}
	if err := d.Sync(); err != nil {
		return err
	}
	return d.unlink(expiryReceipt, st)
}

func (d orphanDir) openFile(name string) (*os.File, error) {
	fd, err := unix.Openat(int(d.Fd()), name, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), name), nil
}

func (d orphanDir) expiredFiles(day string, files map[string]unix.Stat_t) bool {
	const limit = 8 << 20
	manifestName := "manifest.json"
	receipt, retry := files[expiryReceipt]
	if retry {
		manifestName = expiryReceipt
		if orig, ok := files["manifest.json"]; ok && (orig.Dev != receipt.Dev || orig.Ino != receipt.Ino) {
			return false
		}
	} else if _, ok := files["active.wal"]; !ok {
		return false
	}
	if size := files[manifestName].Size; size <= 0 || size > limit {
		return false
	}
	f, err := d.openFile(manifestName)
	if err != nil {
		return false
	}
	raw, err := io.ReadAll(io.LimitReader(f, limit+1))
	f.Close()
	var m manifest
	if err != nil || len(raw) > limit || json.Unmarshal(raw, &m) != nil || m.Format != 1 || m.Parts == nil {
		return false
	}
	encoded, err := json.Marshal(m)
	if err != nil || !bytes.Equal(raw, encoded) || !retry && len(files) != len(m.Parts)+2 {
		return false
	}
	seen := make(map[string]bool, len(m.Parts))
	for _, name := range m.Parts {
		if !generatedPart(name) || seen[name] {
			return false
		}
		seen[name] = true
	}
	for name, st := range files {
		switch name {
		case "manifest.json", expiryReceipt:
		case "active.wal":
			// Unlike manifests and parts, WALs are never linked by Snapshot.
			if st.Nlink != 1 || !d.validExpiredWAL(st.Size) {
				return false
			}
		default:
			if !seen[name] || !d.validExpiredPart(day, name, st.Size) {
				return false
			}
		}
	}
	return true
}

func (d orphanDir) validExpiredPart(day, name string, size int64) bool {
	f, err := d.openFile(name)
	if err != nil {
		return false
	}
	defer f.Close()
	p, err := readPartIndex(f, size, name)
	if err != nil || len(p.blocks) == 0 {
		return false
	}
	for _, b := range p.blocks {
		if time.Unix(0, b.First).UTC().Format("20060102") != day || time.Unix(0, b.Last).UTC().Format("20060102") != day {
			return false
		}
	}
	return true
}

// Check complete frame boundaries and checksums without replaying, truncating
// or allocating a transaction's worth of rows during recovery.
func (d orphanDir) validExpiredWAL(size int64) bool {
	f, err := d.openFile("active.wal")
	if err != nil {
		return false
	}
	defer f.Close()
	var h [walHeader]byte
	for size > 0 {
		if _, err := io.ReadFull(f, h[:]); err != nil {
			return false
		}
		magic := string(h[:4])
		n := int64(binary.LittleEndian.Uint32(h[4:]))
		if (magic != "OWL1" && magic != "OWL2" && magic != walPackedMagic) || n < 8 || n > walMaxPacked || crc32.Checksum(h[:12], crcTable) != binary.LittleEndian.Uint32(h[12:]) {
			return false
		}
		sum := crc32.New(crcTable)
		if _, err := io.CopyN(sum, f, n); err != nil || sum.Sum32() != binary.LittleEndian.Uint32(h[8:]) {
			return false
		}
		size -= walHeader + n
	}
	return size == 0
}
