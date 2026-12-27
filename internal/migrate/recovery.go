package migrate

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
)

// Stage only the missing rows. A truncated source stream or failed count
// must be detected before sending any data from this window. Each batch
// is independently authenticated with its position, size and row count.
// The temporary file is unlinked immediately and never holds plaintext.
type staging struct {
	file        *os.File
	aead        cipher.AEAD
	limit, used int64
	batches     uint64
}

const frameHeader = 16

func newStaging(dir string, limit int64) (*staging, error) {
	var key [32]byte
	if _, err := rand.Read(key[:]); err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key[:])
	clear(key[:])
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}
	f, err := os.CreateTemp(dir, "ovmigrate-recovery-*")
	if err != nil {
		return nil, err
	}
	if err := os.Remove(f.Name()); err != nil {
		_ = f.Close()
		return nil, err
	}
	return &staging{file: f, aead: aead, limit: limit}, nil
}

func (s *staging) add(batch []byte, n int) error {
	if len(batch) == 0 || len(batch) > maxBatchBytes || n < 1 || n > 1000 {
		return errors.New("invalid recovery batch")
	}
	if s.batches >= 1<<32 {
		return errors.New("too many recovery batches for one window")
	}
	size := len(batch) + s.aead.Overhead()
	if int64(size+frameHeader) > s.limit-s.used {
		return errors.New("recovery staging limit exceeded, reduce -window or increase -stage-limit")
	}
	header := make([]byte, frameHeader)
	binary.BigEndian.PutUint64(header, s.batches)
	binary.BigEndian.PutUint32(header[8:], uint32(size))
	binary.BigEndian.PutUint32(header[12:], uint32(n))
	if _, err := s.file.Write(header); err != nil {
		return err
	}
	if _, err := s.file.Write(s.aead.Seal(nil, nil, batch, header)); err != nil {
		return err
	}
	s.used += int64(frameHeader + size)
	s.batches++
	return nil
}

func (s *staging) replay(ctx context.Context, consume func([]byte, int) error) error {
	pos := int64(0)
	header := make([]byte, frameHeader)
	var buf []byte
	for seq := uint64(0); seq < s.batches; seq++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := s.file.ReadAt(header, pos); err != nil {
			return fmt.Errorf("read recovery batch: %w", err)
		}
		pos += frameHeader
		size := int64(binary.BigEndian.Uint32(header[8:]))
		n := binary.BigEndian.Uint32(header[12:])
		if binary.BigEndian.Uint64(header) != seq || n < 1 || n > 1000 || size <= int64(s.aead.Overhead()) || size > int64(maxBatchBytes+s.aead.Overhead()) || size > s.used-pos {
			return errors.New("invalid recovery staging frame")
		}
		if int64(cap(buf)) < size {
			buf = make([]byte, size)
		}
		if _, err := s.file.ReadAt(buf[:size], pos); err != nil {
			return fmt.Errorf("read recovery payload: %w", err)
		}
		pos += size
		batch, err := s.aead.Open(buf[:0], nil, buf[:size], header)
		if err != nil {
			return errors.New("recovery batch authentication failed")
		}
		if err := consume(batch, int(n)); err != nil {
			return err
		}
	}
	if pos != s.used {
		return io.ErrUnexpectedEOF
	}
	return nil
}

// repair runs only after the first full comparison. Recompute the
// destination fingerprint immediately before applying the staged rows,
// including differences in existing occurrence counts and destination extras.
func (j *job) repair(ctx context.Context, w interval, index *inventory, r *Report, submit func([]byte, int) error) error {
	staged, err := newStaging(j.config.TempDir, j.config.StageLimit)
	if err != nil {
		return fmt.Errorf("open recovery staging: %w", err)
	}
	defer staged.file.Close()
	if err = j.batches(ctx, w, index, r, func(batch []byte, n int) error {
		if err := staged.add(batch, n); err != nil {
			return err
		}
		r.StagedBytes += uint64(len(batch))
		return nil
	}); err != nil {
		return fmt.Errorf("stage missing rows: %w", err)
	}
	index.close()
	before, err := j.targetSide(ctx, w)
	if err != nil {
		return fmt.Errorf("check destination before recovery: %w", err)
	}
	if before != r.Before.Target {
		return errors.New("destination changed between planning and recovery, no rows sent for this window")
	}
	return staged.replay(ctx, submit)
}

func (j *job) targetSide(ctx context.Context, w interval) (Side, error) {
	index := newInventory(j.config.IndexRows, j.config.TempDir)
	defer index.close()
	stats, err := j.target.read(ctx, w, j.target.tenant, func(r record) error { return index.add(ctx, r.key, false) })
	if err != nil {
		return Side{}, err
	}
	if err = index.finish(ctx); err != nil {
		return Side{}, err
	}
	d, err := index.inspect(ctx, 0)
	if err != nil {
		return Side{}, err
	}
	d.Target.Shadows = stats.shadows
	return d.Target, nil
}

func confirmRecovery(before, after Diff) error {
	p, q := before.Recovery, after.Recovery
	if p == nil || q == nil {
		return errors.New("missing recovery comparison")
	}
	if after.Missing != 0 {
		return errors.New("destination readback is still missing source occurrences")
	}
	if after.Excess != before.Excess || p.ExcessSHA256 != q.ExcessSHA256 {
		return errors.New("destination-only occurrences changed during recovery")
	}
	if after.Target.Count != p.Expected || after.Target.Digest != p.ExpectedSHA256 {
		return errors.New("readback differs from the planned destination multiset")
	}
	return nil
}
