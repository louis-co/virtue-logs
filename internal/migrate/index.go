// Package migrate compares complete VictoriaLogs windows and copies missing
// events into Open VLogs. It never translates a count difference into a retry.
package migrate

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"slices"
)

type digest [sha256.Size]byte
type pair struct{ source, target uint64 }
type item struct {
	key digest
	pair
}

const entryBytes = sha256.Size + 16

func (e item) encode() [entryBytes]byte {
	var b [entryBytes]byte
	copy(b[:], e.key[:])
	binary.BigEndian.PutUint64(b[32:40], e.source)
	binary.BigEndian.PutUint64(b[40:48], e.target)
	return b
}
func decode(b *[entryBytes]byte) item {
	return item{key: digest(b[:32]), pair: pair{binary.BigEndian.Uint64(b[32:40]), binary.BigEndian.Uint64(b[40:48])}}
}

type fileRun struct {
	*os.File
	n int64
}

func (r *fileRun) read(i int64) (item, error) {
	var b [entryBytes]byte
	if _, err := r.ReadAt(b[:], i*entryBytes); err != nil {
		return item{}, err
	}
	return decode(&b), nil
}

func (r *fileRun) each(ctx context.Context, visit func(item) error) error {
	reader := bufio.NewReaderSize(io.NewSectionReader(r, 0, r.n*entryBytes), 64<<10)
	var b [entryBytes]byte
	for i := int64(0); i < r.n; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := io.ReadFull(reader, b[:]); err != nil {
			return err
		}
		if err := visit(decode(&b)); err != nil {
			return err
		}
	}
	return nil
}

// A spill contains SHA-256 fingerprints and two multiplicities per entry.
// The file has no directory entry once opened, including during SIGKILL.
// Never persist source rows, service URLs, or authorization headers.
func makeRun(dir string, write func(func(item) error) error) (*fileRun, error) {
	file, err := os.CreateTemp(dir, "ovmigrate-index-*")
	if err != nil {
		return nil, err
	}
	if err = os.Remove(file.Name()); err != nil {
		_ = file.Close()
		return nil, err
	}
	run := &fileRun{File: file}
	w := bufio.NewWriterSize(file, 64<<10)
	err = write(func(e item) error {
		b := e.encode()
		if _, err := w.Write(b[:]); err != nil {
			return err
		}
		run.n++
		return nil
	})
	if err == nil {
		err = w.Flush()
	}
	if err != nil {
		_ = run.Close()
		return nil, err
	}
	return run, nil
}

func merge(ctx context.Context, dir string, a, b *fileRun) (*fileRun, error) {
	return makeRun(dir, func(emit func(item) error) error {
		left, right := bufio.NewReaderSize(io.NewSectionReader(a, 0, a.n*entryBytes), 64<<10), bufio.NewReaderSize(io.NewSectionReader(b, 0, b.n*entryBytes), 64<<10)
		var x, y item
		var ix, iy int64
		var hasX, hasY bool
		next := func(r io.Reader) (item, error) {
			var raw [entryBytes]byte
			if _, err := io.ReadFull(r, raw[:]); err != nil {
				return item{}, err
			}
			return decode(&raw), nil
		}
		for ix < a.n || iy < b.n {
			if err := ctx.Err(); err != nil {
				return err
			}
			var err error
			if !hasX && ix < a.n {
				x, err = next(left)
				if err != nil {
					return err
				}
				hasX = true
			}
			if !hasY && iy < b.n {
				y, err = next(right)
				if err != nil {
					return err
				}
				hasY = true
			}
			cmp := bytes.Compare(x.key[:], y.key[:])
			var e item
			switch {
			case !hasY || hasX && cmp < 0:
				e = x
				hasX = false
				ix++
			case !hasX || cmp > 0:
				e = y
				hasY = false
				iy++
			default:
				e = x
				e.source += y.source
				e.target += y.target
				hasX, hasY = false, false
				ix++
				iy++
			}
			if err := emit(e); err != nil {
				return err
			}
		}
		return nil
	})
}

// Keep at most one sorted file per binary merge level. Even when a million
// distinct events share a timestamp, memory depends on the limit, not rows.
type inventory struct {
	limit  int
	dir    string
	counts map[digest]pair
	levels [64]*fileRun
	disk   *fileRun
}

func newInventory(limit int, dir string) *inventory {
	return &inventory{limit: limit, dir: dir, counts: make(map[digest]pair)}
}

func (v *inventory) close() {
	for i, r := range v.levels {
		if r != nil {
			_ = r.Close()
			v.levels[i] = nil
		}
	}
	if v.disk != nil {
		_ = v.disk.Close()
		v.disk = nil
	}
	v.counts = nil
}

func (v *inventory) add(ctx context.Context, k digest, source bool) error {
	p, exists := v.counts[k]
	if !exists && len(v.counts) >= v.limit {
		if err := v.spill(ctx); err != nil {
			return err
		}
	}
	if source {
		p.source++
	} else {
		p.target++
	}
	v.counts[k] = p
	return nil
}

func (v *inventory) ordered(ctx context.Context, visit func(item) error) error {
	if v.disk != nil {
		return v.disk.each(ctx, visit)
	}
	keys := make([]digest, 0, len(v.counts))
	for k := range v.counts {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b digest) int { return bytes.Compare(a[:], b[:]) })
	for _, k := range keys {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := visit(item{k, v.counts[k]}); err != nil {
			return err
		}
	}
	return nil
}

func (v *inventory) spill(ctx context.Context) error {
	next, err := makeRun(v.dir, func(emit func(item) error) error { return v.ordered(ctx, emit) })
	if err != nil {
		return err
	}
	clear(v.counts)
	for i, prev := range v.levels {
		if prev == nil {
			v.levels[i] = next
			return nil
		}
		joined, err := merge(ctx, v.dir, prev, next)
		_ = next.Close()
		if err != nil {
			return err
		}
		_ = prev.Close()
		v.levels[i] = nil
		next = joined
	}
	_ = next.Close()
	return errors.New("too many index runs")
}

func (v *inventory) finish(ctx context.Context) error {
	onDisk := false
	for _, r := range v.levels {
		if r != nil {
			onDisk = true
			break
		}
	}
	if !onDisk {
		return nil
	}
	if len(v.counts) > 0 {
		if err := v.spill(ctx); err != nil {
			return err
		}
	}
	v.counts = nil
	for i, r := range v.levels {
		if r == nil {
			continue
		}
		if v.disk == nil {
			v.disk = r
		} else {
			joined, err := merge(ctx, v.dir, r, v.disk)
			if err != nil {
				return err
			}
			_ = r.Close()
			_ = v.disk.Close()
			v.disk = joined
		}
		v.levels[i] = nil
	}
	return nil
}

var errChanged = errors.New("source changed since the inventory scan")

// consume permits only occurrences that existed at the initial scan. Copies
// already present are matched before any further occurrence may be sent.
func (v *inventory) consume(k digest) (bool, error) {
	take := func(p *pair) (bool, error) {
		if p.source == 0 {
			return false, errChanged
		}
		p.source--
		if p.target > 0 {
			p.target--
			return false, nil
		}
		return true, nil
	}
	if v.disk == nil {
		p := v.counts[k]
		send, err := take(&p)
		if err == nil {
			v.counts[k] = p
		}
		return send, err
	}
	for lo, hi := int64(0), v.disk.n; lo < hi; {
		mid := lo + (hi-lo)/2
		e, err := v.disk.read(mid)
		if err != nil {
			return false, err
		}
		switch bytes.Compare(k[:], e.key[:]) {
		case -1:
			hi = mid
		case 1:
			lo = mid + 1
		default:
			send, err := take(&e.pair)
			if err != nil {
				return false, err
			}
			b := e.encode()
			if _, err = v.disk.WriteAt(b[32:], mid*entryBytes+32); err != nil {
				return false, err
			}
			return send, nil
		}
	}
	return false, errChanged
}

type Side struct {
	Count        uint64 `json:"count"`
	Unique       uint64 `json:"distinct_rows"`
	Digest       string `json:"sha256"`
	Shadows      uint64 `json:"shadowed_stream_rows"`
	Markers      uint64 `json:"deletion_markers,omitempty"`
	MarkerDigest string `json:"deletion_markers_sha256,omitempty"`
}
type Gap struct {
	Hash   string `json:"row_sha256"`
	Source uint64 `json:"source"`
	Target uint64 `json:"destination"`
}

type Diff struct {
	Source   Side          `json:"source"`
	Target   Side          `json:"destination"`
	Missing  uint64        `json:"missing"`
	Excess   uint64        `json:"excess"`
	Gaps     []Gap         `json:"examples,omitempty"`
	Spilled  bool          `json:"used_disk_index,omitempty"`
	Recovery *RecoveryPlan `json:"recovery,omitempty"`
}

// RecoveryPlan fingerprints both the changes and the rows that must be
// left alone. The expected destination has max(source,target) occurrences
// of each key. Extras can include surplus copies of a source event.
type RecoveryPlan struct {
	Present         uint64 `json:"already_present"`
	Expected        uint64 `json:"expected_destination_rows"`
	ExpectedSHA256  string `json:"expected_destination_sha256"`
	MissingSHA256   string `json:"missing_sha256"`
	ExcessSHA256    string `json:"excess_sha256"`
	MissingExamples []Gap  `json:"missing_examples,omitempty"`
	ExcessExamples  []Gap  `json:"excess_examples,omitempty"`
}

func addMultiplicity(h hash.Hash, k digest, n uint64) {
	if n == 0 {
		return
	}
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], n)
	_, _ = h.Write(k[:])
	_, _ = h.Write(b[:])
}

func (d Diff) Equal() bool { return d.Missing == 0 && d.Excess == 0 }
func (v *inventory) inspect(ctx context.Context, examples int) (Diff, error) {
	return v.compare(ctx, examples, false)
}

func (v *inventory) compare(ctx context.Context, examples int, recovery bool) (Diff, error) {
	d := Diff{Spilled: v.disk != nil}
	a, b := sha256.New(), sha256.New()
	var expected, missing, excess hash.Hash
	if recovery {
		d.Recovery = &RecoveryPlan{}
		expected, missing, excess = sha256.New(), sha256.New(), sha256.New()
	}
	err := v.ordered(ctx, func(e item) error {
		if e.source > 0 {
			d.Source.Count += e.source
			d.Source.Unique++
			addMultiplicity(a, e.key, e.source)
		}
		if e.target > 0 {
			d.Target.Count += e.target
			d.Target.Unique++
			addMultiplicity(b, e.key, e.target)
		}
		if e.source > e.target {
			d.Missing += e.source - e.target
		} else {
			d.Excess += e.target - e.source
		}
		if recovery {
			addMultiplicity(expected, e.key, max(e.source, e.target))
		}
		if e.source != e.target {
			ex := &d.Gaps
			if recovery {
				if e.source > e.target {
					addMultiplicity(missing, e.key, e.source-e.target)
					ex = &d.Recovery.MissingExamples
				} else {
					addMultiplicity(excess, e.key, e.target-e.source)
					ex = &d.Recovery.ExcessExamples
				}
			}
			if len(*ex) < examples {
				*ex = append(*ex, Gap{hex.EncodeToString(e.key[:]), e.source, e.target})
			}
		}
		return nil
	})
	if err != nil {
		return Diff{}, fmt.Errorf("read comparison index: %w", err)
	}
	d.Source.Digest = hex.EncodeToString(a.Sum(nil))
	d.Target.Digest = hex.EncodeToString(b.Sum(nil))
	if r := d.Recovery; r != nil {
		r.Present = d.Source.Count - d.Missing
		r.Expected = d.Target.Count + d.Missing
		r.ExpectedSHA256 = hex.EncodeToString(expected.Sum(nil))
		r.MissingSHA256 = hex.EncodeToString(missing.Sum(nil))
		r.ExcessSHA256 = hex.EncodeToString(excess.Sum(nil))
	}
	return d, nil
}
