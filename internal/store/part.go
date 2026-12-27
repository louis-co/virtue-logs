package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

const (
	partMagic    = "OVL7"
	footerSize   = 16
	maxIndexSize = 96 << 20
)

type part struct {
	resident []byte // immutable, non-nil only before a grouped checkpoint
	charge   int64
	dataEnd  int64
	current  bool // safe to reuse encoded columns during automatic compaction
	id       atomic.Uint64
	path     string
	size     int64
	blocks   []block
	refs     atomic.Int64
	remove   atomic.Bool
}

func (p *part) pin() { p.refs.Add(1) }
func (p *part) release() {
	if p.refs.Add(-1) == 0 && p.resident == nil && p.remove.Load() {
		_ = os.Remove(p.path)
	}
}
func (p *part) retire() {
	p.pin()
	p.remove.Store(true)
	p.release()
}

func (r *partReads) openPart(path string) (*part, error) {
	r.active <- struct{}{}
	defer r.release()
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	return readPartIndex(f, fi.Size(), path)
}

// Bind the part version and both lengths to OVL5 and later indexes. In
// particular a one-bit change from OVL5 to OVL4 must fail even when
// this particular file uses no new column encoding.
func indexChecksum(packed, lengths []byte, format string) uint32 {
	sum := crc32.Checksum(packed, crcTable)
	if format != partMagic && format != "OVL6" && format != "OVL5" {
		return sum
	}
	sum = crc32.Update(sum, crcTable, lengths)
	return crc32.Update(sum, crcTable, []byte(format))
}

func readPartIndex(f io.ReaderAt, size int64, path string) (*part, error) {
	if size < footerSize {
		return nil, fmt.Errorf("%s: truncated part", path)
	}
	var footer [footerSize]byte
	if _, err := f.ReadAt(footer[:], size-footerSize); err != nil {
		return nil, err
	}
	format := string(footer[12:])
	binaryIndex := format == partMagic || format == "OVL6" || format == "OVL5" || format == "OVL4" || format == "OVL3"
	if !binaryIndex && format != "OVL2" && format != "OVL1" {
		return nil, fmt.Errorf("%s: invalid file format", path)
	}
	packedLen := binary.LittleEndian.Uint32(footer[:])
	rawLen := binary.LittleEndian.Uint32(footer[4:])
	crc := binary.LittleEndian.Uint32(footer[8:])
	offset := size - footerSize - int64(packedLen)
	if offset < 0 || packedLen > maxIndexSize || rawLen > maxIndexSize {
		return nil, fmt.Errorf("%s: invalid index size", path)
	}
	packed := make([]byte, packedLen)
	if _, err := f.ReadAt(packed, offset); err != nil {
		return nil, err
	}
	if indexChecksum(packed, footer[:8], format) != crc {
		return nil, fmt.Errorf("%s: invalid index checksum", path)
	}
	raw, err := decompressor.DecodeAll(packed, make([]byte, 0, rawLen))
	if err != nil || len(raw) != int(rawLen) {
		return nil, fmt.Errorf("%s: index decode failed", path)
	}
	p := &part{path: path, size: size, current: binaryIndex}
	if p.current {
		p.blocks, err = decodeIndex(raw, offset)
	} else {
		err = json.Unmarshal(raw, &p.blocks)
	}
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	for _, b := range p.blocks {
		if format != partMagic {
			for _, c := range b.Columns {
				if c.codec == indexWords || format != "OVL6" && (c.codec == indexTyped || c.codec == indexMapped && format != "OVL5") {
					return nil, errIndex
				}
			}
		}
		if format == "OVL3" && b.messageRefs != 0 {
			return nil, errIndex
		}
		if err = b.validate(offset); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
	}
	return p, nil
}

type partWriter struct {
	buffer      *bytes.Buffer // alternative destination for a staged section
	filterBytes int           // token filters appended after every data column
	f           *os.File
	blocks      []block
	pos         int64
}

func createPart(dir string) (*partWriter, error) {
	f, err := os.CreateTemp(dir, ".building-*")
	if err != nil {
		return nil, err
	}
	return &partWriter{f: f}, nil
}
func (w *partWriter) abort() {
	if w.f == nil {
		return
	}
	_ = w.f.Close()
	_ = os.Remove(w.f.Name())
}
func (w *partWriter) append(t logdata.Tenant, rows []logdata.Row) error {
	return w.appendBatches(t, []batch{{tenant: t, rows: rows}})
}

// Never retain a one-off large result in the reusable block buffers.
// Source rows for concurrent jobs are capped independently of output.
const (
	maxConcurrentBlocks  = 8
	maxConcurrentBytes   = 3 * maxBlockSize
	maxPooledBlockBuffer = 1 << 20
)

var blockBuffers = sync.Pool{New: func() any { return new(bytes.Buffer) }}

func (w *partWriter) appendBatches(t logdata.Tenant, batches []batch) error {
	rows := orderRows(batches)
	type pending struct {
		rows  []rowOrder
		size  int
		buf   *bytes.Buffer
		block block
		err   error
	}
	parallel := min(maxConcurrentBlocks, runtime.GOMAXPROCS(0))
	group := make([]pending, parallel)
	defer func() {
		for i := range group {
			if buf := group[i].buf; buf != nil && buf.Cap() <= maxPooledBlockBuffer {
				buf.Reset()
				blockBuffers.Put(buf)
			}
		}
	}()
	for len(rows) > 0 {
		count, total := 0, 0
		// Bound transient compression buffers, even for very wide events.
		for count < parallel && len(rows) > 0 {
			n, size, fields := 0, 0, 0
			for n < len(rows) && n < maxBlockRows {
				r := rows[n]
				next, nfields := r.width(batches)
				if n > 0 && (size+next > maxBlockSize || fields+nfields > 131072) {
					break
				}
				size += next
				fields += nfields
				n++
			}
			if count > 0 && total+size > maxConcurrentBytes {
				break
			}
			group[count].rows = rows[:n:n]
			group[count].size = size
			count++
			total += size
			rows = rows[n:]
		}
		var wg sync.WaitGroup
		for i := range count {
			job := &group[i]
			encode := func() {
				if job.buf == nil {
					job.buf = blockBuffers.Get().(*bytes.Buffer)
					if job.buf.Cap() == 0 {
						job.buf.Grow(min(job.size/8, 128<<10))
					}
				}
				job.block, job.err = encodeBlock(job.buf, t, batches, job.rows)
			}
			if i == count-1 {
				encode()
			} else {
				wg.Go(encode)
			}
		}
		wg.Wait()
		outBytes := 0
		for i := range count {
			if group[i].err != nil {
				return group[i].err
			}
			outBytes += group[i].buf.Len()
		}
		if w.buffer != nil {
			// A resident section appends all out-of-line filters at the
			// end. Reserve that tail now so the last tiny filter cannot
			// double the entire allocation against the staging budget.
			for i := range count {
				for _, c := range group[i].block.Columns {
					if c.DictItems == 0 {
						w.filterBytes += len(c.Filter)
					}
				}
			}
			w.buffer.Grow(outBytes + w.filterBytes)
		}
		for i := range count {
			job := &group[i]
			for j, c := range job.block.Columns {
				if c.Packed > 0 {
					job.block.Columns[j].Offset += w.pos
				}
			}
			var dst io.Writer = w.f
			if w.buffer != nil {
				dst = w.buffer
			}
			n, err := dst.Write(job.buf.Bytes())
			if err != nil {
				return err
			}
			w.pos += int64(n)
			job.block.SourceBytes = int64(job.size)
			w.blocks = append(w.blocks, job.block)
			job.buf.Reset()
		}
	}
	return nil
}

func (w *partWriter) finish() (*part, error) {
	if len(w.blocks) == 0 {
		w.abort()
		return nil, nil
	}
	raw, err := w.encodeIndex()
	if err != nil {
		return nil, err
	}
	if len(raw) > maxIndexSize {
		return nil, errors.New("part index too large")
	}
	packed := compressor.EncodeAll(raw, nil)
	if len(packed) > maxIndexSize {
		return nil, errors.New("packed index too large")
	}
	footer := binary.LittleEndian.AppendUint32(nil, uint32(len(packed)))
	footer = binary.LittleEndian.AppendUint32(footer, uint32(len(raw)))
	footer = binary.LittleEndian.AppendUint32(footer, indexChecksum(packed, footer, partMagic))
	footer = append(footer, partMagic...)
	if _, err = w.f.Write(packed); err != nil {
		return nil, err
	}
	if _, err = w.f.Write(footer); err != nil {
		return nil, err
	}
	size, err := w.f.Seek(0, io.SeekCurrent)
	if err != nil {
		return nil, err
	}
	if err = w.f.Sync(); err != nil {
		return nil, err
	}
	if err = w.f.Close(); err != nil {
		return nil, err
	}
	dir := filepath.Dir(w.f.Name())
	name := filepath.Base(w.f.Name())[len(".building-"):]
	path := filepath.Join(dir, "part-"+name+".ovl")
	// Link instead of replacing a similarly named live part.
	if err = os.Link(w.f.Name(), path); err != nil {
		return nil, err
	}
	_ = os.Remove(w.f.Name())
	w.f = nil
	if err = syncDir(dir); err != nil {
		return nil, err
	}
	return &part{path: path, size: size, blocks: w.blocks, current: true}, nil
}

// A single pin protects this file even when compaction has replaced it.
func (p *part) scan(ctx context.Context, reads *partReads, stream bool, t logdata.Tenant, o ScanOptions, visit func([]logdata.Row) error) error {
	f := &lazyPart{ctx: ctx, part: p, reads: reads, stream: stream}
	defer f.close()
	for i := range p.blocks {
		if err := ctx.Err(); err != nil {
			return err
		}
		j := i
		if o.Reverse {
			j = len(p.blocks) - 1 - i
		}
		b := p.blocks[j]
		ok, err := b.matches(f, nil, t, o)
		if err != nil {
			return fmt.Errorf("%s block %d: %w", p.path, j, err)
		}
		if !ok {
			if o.Stats != nil {
				o.Stats.BlocksSkipped++
			}
			continue
		}
		rows, err := decodeBlock(ctx, f, b, o)
		if err != nil {
			return fmt.Errorf("%s block %d: %w", p.path, j, err)
		}
		if len(rows) != 0 {
			if err = visit(rows); err != nil {
				return err
			}
		}
	}
	return nil
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

// Replace small metadata files only after their contents and parent directory
// can survive an abrupt process exit.
func atomicWrite(path string, data []byte) error {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".writing-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	return syncDir(dir)
}
