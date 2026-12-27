package collector

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"io"
	"os"
	"slices"
	"time"
)

// A retired tail still has bytes beyond its checkpoint. Remember the file
// version in memory so discovery won't immediately reclaim its descriptor.
type fileVersion struct {
	size     int64
	modified time.Time
}

func versionOf(info os.FileInfo) fileVersion {
	return fileVersion{info.Size(), info.ModTime()}
}

func sameRegularFile(path string, other os.FileInfo) (bool, error) {
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return info.Mode().IsRegular() && os.SameFile(info, other), nil
}

// Bound metadata for previously unseen files even if a broad wildcard
// finds more files than the open-file budget can ever service.
const maxWaitingFiles = 4096

func birthNanos(sec, nsec int64) int64 {
	// Do not assign ownership using an absent or whole-second timestamp.
	if sec <= 0 || sec >= (1<<63-1)/int64(time.Second) || nsec <= 0 || nsec >= 1e9 {
		return 0
	}
	return sec*1e9 + nsec
}

// noteWaiting records a regular file without acquiring another reader.
// An already committed file still deserves its daily refresh at the limit.
func (f *Files) noteWaiting(id, path string, info os.FileInfo, handle *os.File, now time.Time) {
	cp, known := f.state[id]
	if known && cp.Path != path {
		return
	}
	if known && now.Sub(time.Unix(0, cp.Updated)) >= 24*time.Hour {
		cp.Updated = now.UnixNano()
		f.state[id] = cp
		f.dirty = true
	}
	if f.waitingRoom <= 0 || f.cfg.StartAtEnd || cp.Offset != 0 || cp.PrefixBytes != 0 || cp.WaitingBirth != 0 {
		return
	}
	stamp := fileBirth(path, handle, info)
	if stamp == 0 {
		return
	}
	if !known {
		f.lastOrder++
		cp.Path, cp.Order = path, f.lastOrder
	}
	cp.Updated, cp.WaitingBirth = now.UnixNano(), stamp
	f.state[id] = cp
	f.dirty = true
	f.waitingRoom--
}

// Only check for retirement after a successful read and any required queue
// acknowledgment. A partial physical line never moves the checkpoint.
func (f *Files) retireIfIdle(id string, sf *source, now time.Time, tail []byte) bool {
	wait := f.cfg.RotationWait
	if sf.missingSince.IsZero() || now.Sub(sf.missingSince) < wait || now.Sub(sf.lastChange) < wait {
		return false
	}
	// A window boundary, pending multiline group or CRI fragment can
	// also yield no events. Require actual EOF and no complete lines.
	if f.state[id].Offset+int64(len(tail)) != sf.size || len(tail) > f.decode.maxLine || bytes.IndexByte(tail, '\n') >= 0 {
		return false
	}
	f.retired[id] = sf.fileVersion
	f.detach(id)
	return true
}

type rotationCandidate struct {
	path, id string
	rule     int
	meta     map[string]string
}

// Conventional .1, .2 names put the newest rotation first in a walk.
// Order candidates from both discovery paths before spending any slots,
// since there may be fewer slots than recoverable files after a restart.
func (f *Files) recoverRotations(ctx context.Context, pending []rotationCandidate, regular map[string]string, now time.Time) error {
	slices.SortStableFunc(pending, func(a, b rotationCandidate) int {
		return cmp.Compare(f.state[a.id].Order, f.state[b.id].Order)
	})
	for _, c := range pending {
		if err := ctx.Err(); err != nil {
			return err
		}
		logical := f.state[c.id].Path
		if live := regular[logical]; live != "" && len(f.active) >= f.cfg.MaxFiles {
			swapped, err := f.recoverAtLimit(c, logical, live, now)
			if err != nil {
				return err
			}
			if f.active[live] == nil {
				delete(regular, logical)
			}
			if swapped {
				f.limited = true
			}
			continue
		}
		if err := f.attach(c.path, logical, c.id, c.rule, c.meta, now, nil); err != nil {
			if errors.Is(err, errFileLimit) {
				f.limited = true
				continue
			}
			return err
		}
	}
	return nil
}

// After restart the walk may find a replacement before its renamed
// predecessor. Yield only that replacement's slot and keep the hard limit
// even during fingerprint validation. Restore it if recovery rejected a
// stale inode. Both opens go through the regular file identity checks.
func (f *Files) recoverAtLimit(c rotationCandidate, logical, live string, now time.Time) (bool, error) {
	replacement := f.active[live]
	// This handle may have been opened in the current walk. The normal
	// post-discovery fingerprint pass won't see it once we yield its slot.
	if err := f.refreshCheckpoint(live, replacement, now, false); err != nil {
		return false, err
	}
	if cp := f.state[live]; f.catalog == nil && cp.Offset == 0 && cp.PrefixBytes == 0 && cp.WaitingBirth == 0 {
		info, err := replacement.file.Stat()
		if err != nil {
			return false, err
		}
		f.noteWaiting(live, logical, info, replacement.file, now)
	}
	f.detach(live)
	if err := f.attach(c.path, logical, c.id, c.rule, c.meta, now, nil); err != nil {
		return false, err
	}
	if f.active[c.id] != nil {
		return true, nil
	}
	err := f.attach(logical, logical, live, replacement.rule, replacement.metadata, now, nil)
	if sf := f.active[live]; sf != nil && sf.fileVersion == replacement.fileVersion {
		// Probing an unrelated inode must not restart a multiline timeout.
		sf.lastChange = replacement.lastChange
	}
	return false, err
}

func (f *Files) refreshCheckpoint(id string, sf *source, now time.Time, flush bool) error {
	cp := f.state[id]
	// Expiry is for missing files. Refresh quiet live files at most
	// daily during discovery and on shutdown, without moving the offset.
	if sf.missingSince.IsZero() && (flush || now.Sub(time.Unix(0, cp.Updated)) >= 24*time.Hour) {
		cp.Updated = now.UnixNano()
		f.state[id] = cp
		f.dirty = true
	}
	// Only sample a validated regular handle. An empty file cannot establish
	// identity yet, so check again on later discoveries and at shutdown.
	if cp.Offset != 0 || sf.dockerID != "" {
		return nil
	}
	var buf [anchorSize]byte
	n, err := sf.file.ReadAt(buf[:], 0)
	if err != nil && err != io.EOF {
		return err
	}
	f.rememberPrefix(id, &cp, buf[:n], now)
	return nil
}

func (f *Files) rememberPrefix(id string, cp *checkpoint, data []byte, now time.Time) {
	hash := anchorFor(data)
	if cp.PrefixHash != hash || cp.PrefixBytes != int64(len(data)) {
		cp.PrefixBytes, cp.PrefixHash = int64(len(data)), hash
		if len(data) != 0 {
			cp.WaitingBirth = 0
		}
		cp.Updated = now.UnixNano()
		f.state[id] = *cp
		f.dirty = true
	}
}
