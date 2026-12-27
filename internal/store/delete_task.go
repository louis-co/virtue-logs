package store

import (
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// DeleteTask applies an exact predicate only in the half-open interval
// [Start, End) in Unix nanoseconds. IDs are monotonically increasing across
// all private task submissions to the same database directory.
type DeleteTask struct {
	ID         int64
	Tenant     logdata.Tenant
	Start, End int64
	Match      func(logdata.Row) bool
}

var ErrDeleteReplay = errors.New("duplicate or out-of-order delete task")

const deleteCheckpoint = "delete-task.id"

// RunDeleteTask reserves an ID before mutation, including when nothing
// matches. A sender that repeats the task after a lost reply or a restart
// must not remove later arrivals. Reservation is not a completion record.
func (db *DB) RunDeleteTask(ctx context.Context, task DeleteTask) (int64, error) {
	if task.ID <= 0 || task.Match == nil || task.Start >= task.End {
		return 0, errors.New("invalid bounded delete task")
	}
	db.maintenance.Lock()
	defer db.maintenance.Unlock()
	if db.closed {
		return 0, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if db.ReadOnly() {
		return 0, ErrLowSpace
	}
	if err := db.reserveDeleteID(task.ID); err != nil {
		return 0, err
	}
	return db.deleteLocked(ctx, task.Tenant, func(row logdata.Row) bool {
		return row.Time >= task.Start && row.Time < task.End && task.Match(row)
	}, &task)
}

func (db *DB) reserveDeleteID(id int64) error {
	path := filepath.Join(db.root, deleteCheckpoint)
	// Keep this file free of filters, credentials and tenant identifiers.
	// Reject truncated/corrupt state rather than treating it as a fresh DB.
	const magic = "OVD1"
	var data [16]byte
	order := binary.BigEndian
	fi, err := os.Lstat(path)
	switch {
	case err == nil:
		invalid := errors.New("invalid delete task checkpoint")
		if !fi.Mode().IsRegular() || fi.Size() != int64(len(data)) {
			return invalid
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		_, err = io.ReadFull(f, data[:])
		closeErr := f.Close()
		if err != nil || closeErr != nil || string(data[:4]) != magic || order.Uint32(data[12:]) != crc32.ChecksumIEEE(data[:12]) {
			return invalid
		}
		previous := int64(order.Uint64(data[4:12]))
		if previous <= 0 {
			return invalid
		}
		if id <= previous {
			return ErrDeleteReplay
		}
	case !os.IsNotExist(err):
		return err
	}
	copy(data[:], magic)
	order.PutUint64(data[4:], uint64(id))
	order.PutUint32(data[12:], crc32.ChecksumIEEE(data[:12]))
	return atomicWrite(path, data[:])
}
