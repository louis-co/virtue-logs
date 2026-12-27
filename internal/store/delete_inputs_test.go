package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"testing"
)

func TestDeleteInputFiles(t *testing.T) {
	root := t.TempDir()
	db, err := Open(root, Options{DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	data := func(id int64) []byte {
		b := append(DeleteInputsHeader(id), "saved lookup"...)
		return binary.BigEndian.AppendUint32(b, crc32.ChecksumIEEE(b))
	}
	check(db.SaveDeleteInputs(1, data(1)))
	check(db.SaveDeleteInputs(2, data(2)))
	if err := db.SaveDeleteInputs(2, data(2)); !errors.Is(err, os.ErrExist) {
		t.Fatalf("replacement: %v", err)
	}
	if err := db.SaveDeleteInputs(3, data(2)); err == nil {
		t.Fatal("saved wrong task")
	}
	// Preserve unrelated files, wrong names, different permissions and
	// unrecognized input versions. Never follow links during cleanup.
	check(os.WriteFile(db.inputFile(3), []byte("local notes for a maintenance job"), 0600))
	check(os.Symlink(db.inputFile(1), db.inputFile(4)))
	check(os.WriteFile(db.inputFile(5), data(1), 0600))
	check(os.WriteFile(db.inputFile(6), data(6), 0600))
	check(os.Chmod(db.inputFile(6), 0644))
	check(os.Mkdir(db.inputFile(7), 0700))
	bad := data(8)
	bad[14] ^= 1
	check(os.WriteFile(db.inputFile(8), bad, 0600))
	for id := int64(3); id <= 8; id++ {
		if _, err := db.LoadDeleteInputs(id); err == nil {
			t.Fatalf("read %d", id)
		}
		if err := db.SaveDeleteInputs(id, data(id)); err == nil {
			t.Fatalf("replaced %d", id)
		}
		if err := db.RemoveDeleteInputs(id); err == nil {
			t.Fatalf("removed %d", id)
		}
	}
	if err := db.SweepDeleteInputs(nil); err == nil {
		t.Fatal("treated missing journal as an empty queue")
	}
	if _, err := db.LoadDeleteInputs(2); err != nil {
		t.Fatalf("lost recovery evidence: %v", err)
	}
	_, err = db.WriteDeleteQueue(nil, []byte("queue owned by caller"))
	check(err)
	check(db.SweepDeleteInputs(map[int64]bool{1: true}))
	if _, err := os.Stat(db.inputFile(2)); !os.IsNotExist(err) {
		t.Fatalf("orphan: %v", err)
	}
	for id := int64(3); id <= 8; id++ {
		_, err := os.Lstat(db.inputFile(id))
		check(err)
	}
	got, err := db.LoadDeleteInputs(1)
	check(err)
	if !bytes.Equal(got, data(1)) {
		t.Fatal("changed active input")
	}
	check(db.RemoveDeleteInputs(1))
	check(db.RemoveDeleteInputs(1))
	check(db.Close())
	_, readErr := db.LoadDeleteInputs(1)
	for _, err := range []error{readErr, db.SaveDeleteInputs(1, data(1)), db.RemoveDeleteInputs(1), db.SweepDeleteInputs(nil)} {
		if !errors.Is(err, ErrClosed) {
			t.Errorf("closed: %v", err)
		}
	}
}
