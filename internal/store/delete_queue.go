package store

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// Public filter jobs are independent of the private delete-task.id fence.
const deleteQueueFile = "delete-queue.bin"
const maxDeleteQueueBytes = 270 << 10

var errDeleteQueueState = errors.New("invalid or changed delete queue journal")

// ReadDeleteQueue returns nil only for a new queue. Pin the DB's directory
// lock against Close without waiting for a running delete to release writer.
func (db *DB) ReadDeleteQueue() ([]byte, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, ErrClosed
	}
	return readDeleteQueue(filepath.Join(db.root, deleteQueueFile))
}

func readDeleteQueue(path string) ([]byte, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if info.Mode() != 0600 || info.Size() <= 0 || info.Size() > maxDeleteQueueBytes {
		return nil, errDeleteQueueState
	}
	b, err := io.ReadAll(io.LimitReader(f, info.Size()+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) != info.Size() {
		return nil, errDeleteQueueState
	}
	return b, nil
}

// WriteDeleteQueue is called by the DB's single queue owner. Refuse to
// overwrite state that changed since validation. The installed result matters
// even on error: a failed directory sync cannot undo a successful rename.
func (db *DB) WriteDeleteQueue(previous, data []byte) (installed bool, err error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return false, ErrClosed
	}
	if len(data) == 0 || len(data) > maxDeleteQueueBytes {
		return false, errDeleteQueueState
	}
	path := filepath.Join(db.root, deleteQueueFile)
	current, err := readDeleteQueue(path)
	if err != nil {
		return false, err
	}
	if !bytes.Equal(current, previous) {
		return false, errDeleteQueueState
	}
	if bytes.Equal(current, data) {
		return true, syncDir(db.root)
	}
	f, err := os.CreateTemp(db.root, ".delete-queue-*")
	if err != nil {
		return false, err
	}
	defer os.Remove(f.Name())
	if err = f.Chmod(0600); err == nil {
		_, err = f.Write(data)
	}
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return false, err
	}
	if closeErr != nil {
		return false, closeErr
	}
	if err := os.Rename(f.Name(), path); err != nil {
		return false, err
	}
	return true, syncDir(db.root)
}
