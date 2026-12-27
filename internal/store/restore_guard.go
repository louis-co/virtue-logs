package store

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
)

// RestoreMarker is an empty regular file published with a fresh ovbackup restore.
const RestoreMarker = ".ov-restore-pending"

// OpenForServer runs normal startup cleanup unless this is a fresh restore.
// In that case the caller must call the returned function once all listeners
// have bound, or close the DB without calling it if startup fails.
func OpenForServer(root string, opts Options) (*DB, func(context.Context) error, error) {
	// Even the first flush tick can delete days. Acquire the store lock and
	// inspect the marker before allowing either path into Cleanup.
	background := !opts.DisableBackground
	opts.DisableBackground = true
	db, err := Open(root, opts)
	if err != nil {
		return nil, nil, err
	}
	db.opts.DisableBackground = !background
	start := func() {
		if background {
			db.wg.Add(1)
			go db.maintain()
		}
	}
	marker := filepath.Join(db.root, RestoreMarker)
	info, err := os.Lstat(marker)
	switch {
	case os.IsNotExist(err):
		if err = db.Cleanup(); err == nil {
			start()
			return db, nil, nil
		}
	case err != nil:
		err = fmt.Errorf("check restore marker: %w", err)
	case !info.Mode().IsRegular() || info.Size() != 0:
		err = errors.New("invalid restore marker, refusing startup")
	default:
		err = db.checkRestoreRetention()
	}
	if err != nil {
		return nil, nil, errors.Join(err, db.Close())
	}
	return db, func(ctx context.Context) error {
		db.writer.Lock()
		defer db.writer.Unlock()
		if db.closed {
			return ErrClosed
		}
		// Time, filesystem capacity or live data may have changed during
		// startup. Never run a second, destructive calculation as the check.
		if err := db.checkRestoreRetention(); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		// Unlink is the startup commit point. No subsequent fallible sync:
		// if a crash rolls back the unlink, the next start checks again.
		if err := os.Remove(marker); err != nil {
			return fmt.Errorf("clear restore marker: %w", err)
		}
		start()
		return nil
	}, nil
}

// Called before the database is published or with the writer lock held.
func (db *DB) checkRestoreRetention() error {
	days := slices.Sorted(maps.Keys(db.days))
	if len(days) == 0 {
		return errors.New("restore marker present but no active partitions")
	}
	if cutoff := db.retentionCutoff(); days[0] < cutoff {
		return fmt.Errorf("refusing first startup of restored store: oldest partition %s precedes cutoff %s, increase -retentionPeriod", days[0], cutoff)
	}
	drop, limit, err := db.diskExpiry(days)
	if err != nil {
		return fmt.Errorf("check restored store disk limit: %w", err)
	}
	if limit < 0 {
		return errors.New("cannot verify -retention.maxDiskUsagePercent for restored store: unknown capacity")
	}
	if drop > 0 {
		flag := "-retention.maxDiskSpaceUsageBytes"
		if db.opts.MaxPercent > 0 {
			flag = "-retention.maxDiskUsagePercent"
		}
		return fmt.Errorf("refusing first startup of restored store: limit of %d bytes would remove %d partitions, increase or disable %s", limit, drop, flag)
	}
	return nil
}
