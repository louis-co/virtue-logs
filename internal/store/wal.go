package store

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/golang/snappy"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

const (
	walHeader    = 16
	walMaxRaw    = 16 << 20
	walMaxPacked = 20 << 20
)

type batch struct {
	generation  uint64 // process-local, only for immutable packed batches
	packed      *logdata.PackedRows
	first, last int64
	tenant      logdata.Tenant
	rows        []logdata.Row
	size        int
}

func (b *batch) extend(i int, ts int64) {
	if i == 0 || ts < b.first {
		b.first = ts
	}
	if i == 0 || ts > b.last {
		b.last = ts
	}
}

// Reuse scratch space only once all transactions in a commit group have
// finished. The frame includes a sequence number written under writer. Its
// compressed body can be prepared independently and concurrently.
type walBuffer struct{ raw, frame []byte }

var walBuffers = sync.Pool{New: func() any { return new(walBuffer) }}

func (b *walBuffer) release() {
	if cap(b.raw) <= 2<<20 && cap(b.frame) <= 2<<20 {
		walBuffers.Put(b)
	}
}
func (w *walBuffer) marshal(b batch) ([]byte, error) {
	if b.packed != nil {
		if frame, err := w.marshalPacked(b); err != nil || frame != nil {
			return frame, err
		}
	}
	return w.marshalRows(b)
}

func (w *walBuffer) marshalRows(b batch) ([]byte, error) {
	if cap(w.raw) < b.size {
		w.raw = make([]byte, 0, min(b.size, walMaxRaw))
	}
	raw := w.raw[:0]
	raw = binary.LittleEndian.AppendUint32(raw, b.tenant.Account)
	raw = binary.LittleEndian.AppendUint32(raw, b.tenant.Project)
	raw = binary.AppendUvarint(raw, uint64(b.count()))
	if p := b.packed; p != nil {
		// Match the OWL2 row encoding, including sequence, checksums and
		// framing. No per-row conversion back to string maps is needed.
		var start, offset uint32
		for _, r := range p.Rows {
			raw = binary.LittleEndian.AppendUint64(raw, uint64(r.Time))
			for _, f := range p.Fields[start:r.End] {
				name := p.Names[f.Name]
				raw = binary.AppendUvarint(raw, uint64(len(name)))
				raw = append(raw, name...)
				raw = binary.AppendUvarint(raw, uint64(f.End-offset))
				raw = append(raw, p.Data[offset:f.End]...)
				offset = f.End
			}
			raw = append(raw, 0)
			start = r.End
		}
	}
	for _, r := range b.rows {
		if r.Fields["_stream"] == "" || r.Fields["_msg"] == "" {
			return nil, errors.New("row missing stream or message")
		}
		raw = binary.LittleEndian.AppendUint64(raw, uint64(r.Time))
		for k, v := range r.Fields {
			if k == "_time" || k == "_stream_id" || k == "" || v == "" {
				continue
			}
			if len(k) > 128 {
				return nil, errors.New("field name exceeds WAL limit of 128 bytes")
			}
			raw = binary.AppendUvarint(raw, uint64(len(k)))
			raw = append(raw, k...)
			raw = binary.AppendUvarint(raw, uint64(len(v)))
			raw = append(raw, v...)
		}
		raw = append(raw, 0)
	}
	if len(raw) > walMaxRaw {
		return nil, errors.New("transaction too large")
	}
	w.raw = raw
	const prefix = walHeader + 8
	capacity := prefix + snappy.MaxEncodedLen(len(raw))
	if cap(w.frame) < capacity {
		w.frame = make([]byte, capacity)
	}
	packed := snappy.Encode(w.frame[prefix:capacity], raw)
	frame := w.frame[:prefix+len(packed)]
	copy(frame, "OWL2")
	binary.LittleEndian.PutUint32(frame[4:8], uint32(len(packed)+8))
	return frame, nil
}

func unmarshalBatch(packed []byte, day string, legacy bool) (batch, uint64, error) {
	var seq uint64
	if !legacy {
		if len(packed) < 8 {
			return batch{}, 0, io.ErrUnexpectedEOF
		}
		seq = binary.LittleEndian.Uint64(packed)
		packed = packed[8:]
	}
	size, err := snappy.DecodedLen(packed)
	if err != nil || size < 9 || size > walMaxRaw || legacy && size < 17 {
		return batch{}, 0, errors.New("invalid frame size")
	}
	raw, err := snappy.Decode(nil, packed)
	if err != nil {
		return batch{}, 0, err
	}
	if legacy {
		seq = binary.LittleEndian.Uint64(raw)
		raw = raw[8:]
	}
	if seq == 0 {
		return batch{}, 0, errors.New("invalid zero sequence")
	}
	t := logdata.Tenant{Account: binary.LittleEndian.Uint32(raw), Project: binary.LittleEndian.Uint32(raw[4:])}
	raw = raw[8:]
	n, count := binary.Uvarint(raw)
	if count <= 0 || n < 1 || n > 65536 {
		return batch{}, 0, errors.New("invalid transaction length")
	}
	raw = raw[count:]
	b := batch{tenant: t, rows: make([]logdata.Row, n)}
	for i := range b.rows {
		if len(raw) < 8 {
			return batch{}, 0, io.ErrUnexpectedEOF
		}
		ts := int64(binary.LittleEndian.Uint64(raw))
		if time.Unix(0, ts).UTC().Format("20060102") != day {
			return batch{}, 0, errors.New("misplaced WAL record")
		}
		raw = raw[8:]
		f := make(map[string]string)
		for {
			klen, width := binary.Uvarint(raw)
			if width <= 0 || klen > uint64(len(raw)-width) || klen > 128 {
				return batch{}, 0, errors.New("invalid field key")
			}
			raw = raw[width:]
			if klen == 0 {
				break
			}
			k := string(raw[:klen])
			raw = raw[klen:]
			vlen, width := binary.Uvarint(raw)
			if width <= 0 || vlen > uint64(len(raw)-width) {
				return batch{}, 0, errors.New("invalid field length")
			}
			raw = raw[width:]
			f[k] = string(raw[:vlen])
			raw = raw[vlen:]
		}
		if f["_stream"] == "" || f["_msg"] == "" {
			return batch{}, 0, errors.New("incomplete record")
		}
		f["_time"] = logdata.FormatTime(ts)
		f["_stream_id"] = logdata.StreamID(t, f["_stream"])
		b.rows[i] = logdata.Row{Time: ts, Fields: f}
		b.extend(i, ts)
		b.size += b.rows[i].Size()
	}
	if len(raw) != 0 {
		return batch{}, 0, errors.New("unused bytes in transaction")
	}
	return b, seq, nil
}

// Only a short final write is recoverable. A complete but corrupted frame is
// an error, not permission to truncate all acknowledged writes after it.
func (p *partition) recoverWAL() error {
	f, err := os.OpenFile(filepath.Join(p.dir, "active.wal"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	p.wal = f
	defer func() {
		if p.wal == nil {
			_ = f.Close()
		}
	}()
	if err = syncDir(p.dir); err != nil {
		p.wal = nil
		return err
	}
	r := bufio.NewReaderSize(f, 128<<10)
	var good int64
	var header [walHeader]byte
	for {
		_, err = io.ReadFull(r, header[:])
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			return err
		}
		n := binary.LittleEndian.Uint32(header[4:])
		magic := string(header[:4])
		if (magic != "OWL1" && magic != "OWL2" && magic != walPackedMagic) || crc32.Checksum(header[:12], crcTable) != binary.LittleEndian.Uint32(header[12:]) || n > walMaxPacked {
			return fmt.Errorf("bad WAL header at byte %d", good)
		}
		payload := make([]byte, n)
		_, err = io.ReadFull(r, payload)
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			return err
		}
		if binary.LittleEndian.Uint32(header[8:]) != crc32.Checksum(payload, crcTable) {
			return fmt.Errorf("bad WAL checksum at byte %d", good)
		}
		var b batch
		var seq uint64
		if magic == walPackedMagic {
			b, seq, err = unmarshalPacked(payload, p.day)
		} else {
			b, seq, err = unmarshalBatch(payload, p.day, magic == "OWL1")
		}
		if err != nil {
			return fmt.Errorf("WAL byte %d: %w", good, err)
		}
		if seq > p.sealed {
			if seq != p.seq+1 {
				return fmt.Errorf("unexpected WAL sequence %d after %d", seq, p.seq)
			}
			if b.packed != nil {
				b.generation = lastPartID.Add(1)
			}
			p.hot = append(p.hot, b)
			p.hotSize += b.size
			p.seq = seq
		}
		good += walHeader + int64(n)
	}
	if len(p.hot) == 0 {
		good = 0
	}
	if err = f.Truncate(good); err != nil {
		return err
	}
	_, err = f.Seek(good, io.SeekStart)
	p.walSize = good
	return err
}

func (p *partition) appendWAL(active []*transaction) error {
	var err error
	var written int64
	for i, tx := range active {
		data := tx.frame
		binary.LittleEndian.PutUint64(data[walHeader:], p.seq+uint64(i)+1)
		binary.LittleEndian.PutUint32(data[8:12], crc32.Checksum(data[walHeader:], crcTable))
		binary.LittleEndian.PutUint32(data[12:16], crc32.Checksum(data[:12], crcTable))
		if _, err = p.wal.Write(data); err != nil {
			break
		}
		written += int64(len(data))
	}
	if err == nil {
		err = p.wal.Sync()
	}
	if err != nil {
		// Rewind a partial write before any subsequent append.
		if e := p.wal.Truncate(p.walSize); e != nil {
			p.poisoned = e
		}
		if _, e := p.wal.Seek(p.walSize, io.SeekStart); e != nil {
			p.poisoned = e
		}
		return err
	}
	p.seq += uint64(len(active))
	p.walSize += written
	return nil
}
