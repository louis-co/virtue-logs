package store

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestDeleteQueueFile(t *testing.T) {
	dir := t.TempDir()
	db := openTest(t, dir, testOptions())
	path := filepath.Join(dir, deleteQueueFile)
	if b, err := db.ReadDeleteQueue(); err != nil || b != nil {
		t.Fatalf("new queue: %v", err)
	}
	if installed, err := db.WriteDeleteQueue(nil, make([]byte, maxDeleteQueueBytes+1)); installed || err == nil {
		t.Fatal("accepted oversize journal")
	}
	payload := []byte("synthetic")
	installed, err := db.WriteDeleteQueue(nil, payload)
	requireOK(t, err)
	info, err := os.Lstat(path)
	requireOK(t, err)
	if !installed || info.Mode() != 0600 {
		t.Fatal("journal not installed privately")
	}
	if installed, err := db.WriteDeleteQueue(nil, []byte("stale")); installed || err == nil {
		t.Fatal("overwrote changed journal")
	}
	b, err := db.ReadDeleteQueue()
	requireOK(t, err)
	if !bytes.Equal(b, payload) {
		t.Fatal("journal changed")
	}
	if _, err := os.Lstat(filepath.Join(dir, deleteCheckpoint)); !os.IsNotExist(err) {
		t.Fatal("touched private fence")
	}

	reject := func() {
		t.Helper()
		if _, err := db.ReadDeleteQueue(); err == nil {
			t.Fatal("accepted invalid journal")
		}
		if installed, err := db.WriteDeleteQueue(payload, []byte("replacement")); installed || err == nil {
			t.Fatal("replaced invalid journal")
		}
	}
	requireOK(t, os.Chmod(path, 0644))
	reject()
	requireOK(t, os.Chmod(path, 0600))
	requireOK(t, os.Truncate(path, maxDeleteQueueBytes+1))
	reject()
	requireOK(t, os.Truncate(path, 0))
	reject()
	requireOK(t, os.Remove(path))
	target := filepath.Join(dir, "target")
	requireOK(t, os.Symlink(target, path))
	reject()
	requireOK(t, os.WriteFile(target, payload, 0600))
	reject()
	info, err = os.Lstat(path)
	requireOK(t, err)
	if info.Mode()&os.ModeSymlink == 0 {
		t.Fatal("replaced symlink")
	}
	requireOK(t, os.Remove(path))
	requireOK(t, os.Mkdir(path, 0700))
	reject()
	requireOK(t, db.Close())
	if _, err := db.ReadDeleteQueue(); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	if _, err := db.WriteDeleteQueue(nil, payload); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}
