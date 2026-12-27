package collector

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"
)

// Offsets identify where decoding can resume after a queue acknowledgment.
// The short content fingerprint also detects copy-truncate followed by rapid
// regrowth to the previous size before the next pass.
type checkpoint struct {
	Path       string `json:"path"`
	Offset     int64  `json:"offset"`
	Anchor     string `json:"anchor,omitempty"`
	LastInput  int64  `json:"last_input_ns,omitempty"`
	LastOutput int64  `json:"last_output_ns,omitempty"`
	SkipLong   bool   `json:"discard_until_newline,omitempty"`
	Updated    int64  `json:"updated_ns"`
	// Discovery order survives restart, even if several rotations share
	// the same clock tick. Older checkpoint files leave this at zero.
	Order uint64 `json:"order,omitempty"`
	// Unread files have no bytes behind Offset to anchor a rename.
	PrefixBytes int64  `json:"prefix_bytes,omitempty"`
	PrefixHash  string `json:"prefix_hash,omitempty"`
	// A replacement seen without an available file slot has no open
	// handle to sample. Verify its creation time together with device
	// and inode until the first content fingerprint can take over.
	WaitingBirth int64 `json:"waiting_birth_ns,omitempty"`
	// In skipExisting mode, distinguish a reused inode even if its new
	// contents have the same bytes at the saved offset.
	Birth int64 `json:"birth_ns,omitempty"`
	// If a flush bisects interleaved CRI streams, decode again from Offset
	// but suppress the verified events already accepted in this suffix.
	ReplayBytes int    `json:"replay_bytes,omitempty"`
	ReplayHash  string `json:"replay_hash,omitempty"`
}

type checkpointSet struct {
	Version int                   `json:"version"`
	Files   map[string]checkpoint `json:"files"`
}

func fileID(info os.FileInfo) (string, error) {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return "", errors.New("file identity unavailable")
	}
	return fmt.Sprintf("%x:%x", uint64(stat.Dev), stat.Ino), nil
}

const anchorSize = 128

func anchorFor(data []byte) string {
	if len(data) == 0 {
		return ""
	}
	hash := sha256.Sum256(data[max(0, len(data)-anchorSize):])
	return fmt.Sprintf("%x", hash[:16])
}

func fingerprint(f *os.File, offset int64) (string, error) {
	if offset <= 0 {
		return "", nil
	}
	var sample [anchorSize]byte
	n := min(offset, int64(len(sample)))
	if _, err := f.ReadAt(sample[:n], offset-n); err != nil {
		return "", err
	}
	return anchorFor(sample[:n]), nil
}

func (cp checkpoint) identity() (int64, string) {
	if cp.Offset == 0 {
		return cp.PrefixBytes, cp.PrefixHash
	}
	return cp.Offset, cp.Anchor
}

func lockCheckpoints(path string) (*os.File, error) {
	if path == "" {
		return nil, errors.New("checkpoint path required")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path+".lock", os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		f.Close()
		return nil, errors.New("checkpoint file is already in use")
	}
	return f, nil
}

// Only an absent checkpoint file returns a nil map on success. An empty
// v1 set is also a durable record of a completed discovery.
func loadCheckpoints(path string) (map[string]checkpoint, error) {
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		// A dangling link is not a fresh checkpoint location.
		if _, statErr := os.Lstat(path); os.IsNotExist(statErr) {
			return nil, nil
		}
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, (64<<20)+1))
	if err != nil {
		return nil, err
	}
	var state checkpointSet
	if len(data) > 64<<20 || json.Unmarshal(data, &state) != nil || state.Version != 1 || state.Files == nil {
		return nil, errors.New("invalid agent checkpoints")
	}
	for id, cp := range state.Files {
		if id == "" || cp.Offset < 0 || !filepath.IsAbs(cp.Path) || cp.Offset > 0 && len(cp.Anchor) != 32 {
			return nil, errors.New("invalid file checkpoint")
		}
		if cp.Birth < 0 || cp.Birth > 0 && cp.Birth%1e9 == 0 ||
			cp.WaitingBirth < 0 || cp.WaitingBirth > 0 && (cp.Offset != 0 || cp.PrefixBytes != 0 || cp.WaitingBirth%1e9 == 0) ||
			cp.PrefixBytes < 0 || cp.PrefixBytes > anchorSize || cp.PrefixBytes > 0 && (cp.Offset != 0 || len(cp.PrefixHash) != 32) ||
			cp.ReplayBytes < 0 || cp.ReplayBytes > 0 && len(cp.ReplayHash) != 64 {
			return nil, errors.New("invalid file checkpoint fingerprint")
		}
	}
	return state.Files, nil
}

func saveCheckpoints(path string, state map[string]checkpoint) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".ovagent-position-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	if err := json.NewEncoder(tmp).Encode(checkpointSet{Version: 1, Files: state}); err != nil {
		return err
	}
	if pos, err := tmp.Seek(0, io.SeekCurrent); err != nil || pos > 64<<20 {
		return errors.New("agent checkpoints exceed size limit")
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return err
	}
	return syncDir(dir)
}
