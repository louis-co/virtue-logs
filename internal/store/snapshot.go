package store

import (
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

var snapshotName = regexp.MustCompile("^[0-9]{14}-[0-9]+$")

// Check each component independently. In particular, startup expiry must
// not traverse a snapshots symlink that orphan recovery refused to enter.
func snapshotDirectory(path string, create bool) error {
	if create {
		if err := os.Mkdir(path, 0700); err == nil {
			return syncDir(filepath.Dir(path))
		} else if !os.IsExist(err) {
			return err
		}
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return errors.New("snapshot path must be a real directory")
	}
	return nil
}

// Snapshots live outside active days so normal retention cannot remove a
// backup before its own expiry. Copy a snapshot directory into partitions/DAY
// while that day is detached, or before starting a new store.
func (db *DB) Snapshot(prefix string) ([]string, error) {
	if !validPrefix(prefix) {
		return nil, errors.New("invalid partition prefix")
	}
	db.writer.Lock()
	defer db.writer.Unlock()
	if db.closed {
		return nil, ErrClosed
	}
	paths := []string{}
	for _, day := range db.Status().Partitions {
		if !strings.HasPrefix(day, prefix) {
			continue
		}
		p := db.days[day]
		if err := db.flushDay(p); err != nil {
			return paths, err
		}
		dir := filepath.Join(db.root, "snapshots", day)
		if err := snapshotDirectory(filepath.Dir(dir), true); err != nil {
			return paths, err
		}
		if err := snapshotDirectory(dir, true); err != nil {
			return paths, err
		}
		temp, err := os.MkdirTemp(dir, ".snapshot-")
		if err != nil {
			return paths, err
		}
		dest := filepath.Join(dir, db.opts.Now().UTC().Format("20060102150405")+"-"+strings.TrimPrefix(filepath.Base(temp), ".snapshot-"))
		err = func() error {
			defer os.RemoveAll(temp)
			for _, a := range p.parts {
				if err := os.Link(a.path, filepath.Join(temp, filepath.Base(a.path))); err != nil {
					return err
				}
			}
			if err := os.Link(filepath.Join(p.dir, "manifest.json"), filepath.Join(temp, "manifest.json")); err != nil {
				return err
			}
			if err := syncDir(temp); err != nil {
				return err
			}
			if err := os.Rename(temp, dest); err != nil {
				return err
			}
			return syncDir(dir)
		}()
		if err != nil {
			return paths, err
		}
		paths = append(paths, dest)
	}
	return paths, nil
}
func (db *DB) Snapshots() ([]string, error) {
	db.writer.Lock()
	defer db.writer.Unlock()
	return db.snapshots()
}
func (db *DB) snapshots() ([]string, error) {
	paths := []string{}
	dir := filepath.Join(db.root, "snapshots")
	if err := snapshotDirectory(dir, false); os.IsNotExist(err) {
		return paths, nil
	} else if err != nil {
		return nil, err
	}
	days, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return paths, nil
	}
	if err != nil {
		return nil, err
	}
	for _, day := range days {
		if !day.IsDir() || !dayRE.MatchString(day.Name()) {
			continue
		}
		base := filepath.Join(dir, day.Name())
		entries, err := os.ReadDir(base)
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			if entry.IsDir() && snapshotName.MatchString(entry.Name()) {
				paths = append(paths, filepath.Join(base, entry.Name()))
			}
		}
	}
	return paths, nil
}
func (db *DB) DeleteSnapshot(path string) error {
	db.writer.Lock()
	defer db.writer.Unlock()
	if db.closed {
		return ErrClosed
	}
	paths, err := db.snapshots()
	if err != nil {
		return err
	}
	if !slices.Contains(paths, path) {
		return errors.New("unknown snapshot")
	}
	return os.RemoveAll(path)
}
func (db *DB) ExpireSnapshots(maxAge time.Duration) error {
	_, err := db.DeleteStaleSnapshots(maxAge)
	return err
}

// SnapshotsMaxAge returns the configured retention for automatic cleanup.
func (db *DB) SnapshotsMaxAge() time.Duration { return db.opts.SnapshotsMaxAge }

// DeleteStaleSnapshots reports only the paths this invocation removed.
// Hold the writer lock across listing and deletion so concurrent snapshots
// or automatic cleanup cannot change the reported set.
func (db *DB) DeleteStaleSnapshots(maxAge time.Duration) ([]string, error) {
	db.writer.Lock()
	defer db.writer.Unlock()
	if db.closed {
		return nil, ErrClosed
	}
	return db.expireSnapshots(maxAge)
}
func (db *DB) expireSnapshots(maxAge time.Duration) ([]string, error) {
	if maxAge < 0 {
		return nil, errors.New("snapshot maximum age cannot be negative")
	}
	if maxAge == 0 {
		return []string{}, nil
	}
	paths, err := db.snapshots()
	if err != nil {
		return nil, err
	}
	cutoff := db.opts.Now().Add(-maxAge)
	removed := []string{}
	for _, path := range paths {
		ts, err := time.Parse("20060102150405", filepath.Base(path)[:14])
		if err != nil {
			return removed, err
		}
		if ts.Before(cutoff) {
			if err = os.RemoveAll(path); err != nil {
				return removed, err
			}
			removed = append(removed, path)
		}
	}
	return removed, nil
}
