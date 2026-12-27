package collector

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

const (
	quarantineName = ".ovagent-quarantine-v1"
	maxHeldRows    = 4096
	// A native row includes independent copies of the stream labels and fields.
	maxHeldFile = 5 << 20
)

var (
	ErrQuarantinePending = errors.New("undelivered file records remain in the queue quarantine, see docs/agent-quarantine.md")
	quarantineFull       = &pauseReason{"quarantine_full", "the file quarantine is full, recover held records before resuming"}
	quarantineIO         = &pauseReason{"quarantine_io", "check permissions, free space and the integrity of the file quarantine"}
	heldName             = regexp.MustCompile(`^([0-9]{1,10})-([0-9]{1,10})-([a-f0-9]{64})-([A-Z2-7]{26})\.native$`)
	pendingName          = regexp.MustCompile(`^\.pending-[0-9]+$`)
)

// Only the queue owner may add entries. Recovery is offline. A quarantine
// never appears in the delivery queue and never participates in eviction.
type quarantine struct {
	dir          string
	info         os.FileInfo
	limit, bytes int64
	rows         int
	failed       bool
}

func (h *quarantine) open(parent string, limit int64) error {
	h.limit = limit
	h.dir = filepath.Join(parent, quarantineName)
	if limit > 0 {
		if err := os.Mkdir(h.dir, 0700); err != nil && !os.IsExist(err) {
			return quarantineIO
		}
		if err := syncDir(parent); err != nil {
			return quarantineIO
		}
	}
	info, err := os.Lstat(h.dir)
	if os.IsNotExist(err) && limit == 0 {
		return nil
	}
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return quarantineIO
	}
	h.info = info
	d, err := os.Open(h.dir)
	if err != nil {
		return quarantineIO
	}
	defer d.Close()
	entries, err := d.ReadDir(maxHeldRows + 2)
	if err != nil && err != io.EOF || len(entries) > maxHeldRows+1 {
		return quarantineIO
	}
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > maxHeldFile {
			return quarantineIO
		}
		name := entry.Name()
		path := filepath.Join(h.dir, name)
		// Only an unpublished temporary file can be discarded. The old
		// checkpoint remains authoritative if publication was interrupted.
		if pendingName.MatchString(name) {
			if err := os.Remove(path); err != nil {
				return quarantineIO
			}
			continue
		}
		if !heldName.MatchString(name) {
			return quarantineIO
		}
		if h.rows >= maxHeldRows || limit > 0 && info.Size() > limit-h.bytes {
			return quarantineFull
		}
		data, err := os.ReadFile(path)
		if err != nil || int64(len(data)) != info.Size() || len(data) < 17 {
			return quarantineIO
		}
		tenant := logdata.Tenant{Account: binary.BigEndian.Uint32(data), Project: binary.BigEndian.Uint32(data[4:])}
		if !strings.HasPrefix(name, heldPrefix(tenant, data)) {
			return quarantineIO
		}
		h.bytes += info.Size()
		h.rows++
	}
	if len(entries) > 0 {
		if err := d.Sync(); err != nil {
			return quarantineIO
		}
	}
	// Disabling quarantine still requires validation and removal of any
	// interrupted staging file. Only published records require recovery.
	if limit == 0 && h.rows > 0 {
		return ErrQuarantinePending
	}
	return nil
}

func heldPrefix(t logdata.Tenant, data []byte) string {
	return fmt.Sprintf("%d-%d-%x-", t.Account, t.Project, sha256.Sum256(data))
}

// holdFile accepts one rejected event only after the native file and its
// directory entry are durable. A crash before the next checkpoint save may
// produce another copy. A distinct nonce preserves legitimate duplicates.
func (q *Queue) holdFile(ctx context.Context, r *fileRefusal) error {
	h := &q.held
	if h.limit == 0 || r.cause != errBlockSize && r.cause != errJSONSize {
		return r.cause
	}
	q.writers.Lock()
	defer q.writers.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if q.closed {
		return ErrClosed
	}
	if q.overflowErr != nil {
		return q.overflowErr
	}
	if h.failed {
		return quarantineIO
	}
	data, err := ingest.AppendNativeV1(nil, r.tenant, r.row)
	if err != nil || len(data) > maxHeldFile {
		return errEncoding
	}
	if h.rows >= maxHeldRows || int64(len(data)) > h.limit-h.bytes {
		return quarantineFull
	}
	if info, err := os.Lstat(h.dir); err != nil || !os.SameFile(info, h.info) || info.Mode().Perm()&0077 != 0 {
		return quarantineIO
	}
	tmp, err := os.CreateTemp(h.dir, ".pending-")
	if err != nil {
		return quarantineIO
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.Write(data)
	if err == nil {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err != nil || closeErr != nil {
		return quarantineIO
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	dest := filepath.Join(h.dir, heldPrefix(r.tenant, data)+rand.Text()+".native")
	if err := os.Link(tmp.Name(), dest); err != nil {
		return quarantineIO
	}
	// After the link exists, an uncertain directory sync must keep readiness
	// down and prevent further quarantine publication until recovery.
	removeErr := os.Remove(tmp.Name())
	syncErr := syncDir(h.dir)
	q.mu.Lock()
	defer q.mu.Unlock()
	h.rows++
	h.bytes += int64(len(data))
	q.notify()
	if removeErr != nil || syncErr != nil {
		h.failed = true
		return quarantineIO
	}
	return nil
}

func (f *Files) quarantineRoot(path string, isDir bool) bool {
	if f.cfg.Relay == nil || f.cfg.Relay.held.info == nil {
		return false
	}
	if !isDir {
		path = filepath.Dir(path)
	}
	info, err := os.Stat(path)
	return err == nil && os.SameFile(info, f.cfg.Relay.held.info)
}
