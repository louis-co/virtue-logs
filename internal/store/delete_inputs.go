package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// Membership results share the deletion query's 64 MiB budget. Reserve a
// little extra room for the task identity and expression text.
const MaxDeleteInputs = 66 << 20
const inputPrefix = "delete-inputs-"

var errDeleteInputs = errors.New("invalid saved deletion inputs")

func (db *DB) inputFile(id int64) string {
	return filepath.Join(db.root, inputPrefix+strconv.FormatInt(id, 10)+".bin")
}

// DeleteInputsHeader identifies queue-owned files, even during startup
// cleanup when the original job has already been retired.
func DeleteInputsHeader(id int64) []byte {
	return binary.BigEndian.AppendUint64([]byte("OVI1"), uint64(id))
}

func ValidDeleteInputs(id int64, data []byte) bool {
	if id <= 0 || len(data) < 16 || len(data) > MaxDeleteInputs || !bytes.HasPrefix(data, DeleteInputsHeader(id)) {
		return false
	}
	n := len(data) - 4
	return crc32.ChecksumIEEE(data[:n]) == binary.BigEndian.Uint32(data[n:])
}

// SaveDeleteInputs precedes the durable prepared bit. No partition may be
// modified until both the file and its journal entry have been synced.
func (db *DB) SaveDeleteInputs(id int64, data []byte) error {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return ErrClosed
	}
	if !ValidDeleteInputs(id, data) {
		return errDeleteInputs
	}
	path := db.inputFile(id)
	if _, err := os.Lstat(path); err == nil {
		return os.ErrExist
	} else if !os.IsNotExist(err) {
		return err
	}
	return atomicWrite(path, data)
}

func (db *DB) LoadDeleteInputs(id int64) ([]byte, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, ErrClosed
	}
	return db.readDeleteInputs(id)
}

func (db *DB) readDeleteInputs(id int64) ([]byte, error) {
	if id <= 0 {
		return nil, errDeleteInputs
	}
	path := db.inputFile(id)
	st, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if st.Mode() != 0600 || st.Size() < 16 || st.Size() > MaxDeleteInputs {
		return nil, errDeleteInputs
	}
	f, err := os.OpenFile(path, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if fi.Mode() != 0600 || !os.SameFile(fi, st) || fi.Size() != st.Size() {
		return nil, errDeleteInputs
	}
	data := make([]byte, fi.Size())
	if _, err := io.ReadFull(f, data); err != nil {
		return nil, err
	}
	var extra [1]byte
	if _, err := f.Read(extra[:]); err != io.EOF || !ValidDeleteInputs(id, data) {
		return nil, errDeleteInputs
	}
	return data, nil
}

func (db *DB) RemoveDeleteInputs(id int64) error {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return ErrClosed
	}
	if _, err := db.readDeleteInputs(id); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	path := db.inputFile(id)
	if err := os.Remove(path); err != nil {
		return err
	}
	return syncDir(db.root)
}

// SweepDeleteInputs only runs while opening a validated queue before any
// worker or request can create new files. A crash after durable retirement
// and before removal can leave an orphan.
func (db *DB) SweepDeleteInputs(active map[int64]bool) error {
	db.mu.RLock()
	if db.closed {
		db.mu.RUnlock()
		return ErrClosed
	}
	entries, err := os.ReadDir(db.root)
	db.mu.RUnlock()
	if err != nil {
		return err
	}
	journal, err := db.ReadDeleteQueue()
	if err != nil {
		return err
	}
	for _, entry := range entries {
		s, ok := strings.CutPrefix(entry.Name(), inputPrefix)
		if !ok {
			continue
		}
		s, ok = strings.CutSuffix(s, ".bin")
		if !ok {
			continue
		}
		id, err := strconv.ParseInt(s, 10, 64)
		if err != nil || id <= 0 || s != strconv.FormatInt(id, 10) || active[id] {
			continue
		}
		if journal == nil {
			// Queue admission is durable before inputs are saved. A valid
			// input without its journal is evidence of lost queue state.
			if _, err := db.LoadDeleteInputs(id); err == nil {
				return errors.New("saved deletion inputs exist without their queue journal")
			} else if !errors.Is(err, errDeleteInputs) {
				return err
			}
			continue
		}
		if err := db.RemoveDeleteInputs(id); err != nil && !errors.Is(err, errDeleteInputs) {
			return err
		}
	}
	return nil
}
