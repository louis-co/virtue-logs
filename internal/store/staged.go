package store

import (
	"bytes"
	"errors"
	"hash/crc32"
	"slices"
)

// Compress at the usual hot threshold. Several small immutable sections
// can share the four sync barriers for one part and its manifest. The WAL
// still covers the whole prefix until that manifest is durable. Buffered
// mode has the same loss window as other pending rows.
//
// Admission is global under DB.writer, with at most seven sections per
// day even for extremely compressible input. A timer, Flush, snapshot or
// operational rewrite always drains the queue.
const maxStagedSections = 7

func (db *DB) stagingBudget(p *partition) int64 {
	if len(p.staged) >= maxStagedSections || p.hotSize > 64<<20 {
		return 0
	}
	return max(0, db.opts.CompressedBufferBytes-db.stagedBytes)
}

// Called under DB.writer and DB.mu. Readers already hold their own pinned
// references to the old sections and can finish after a checkpoint.
func (db *DB) clearStaged(p *partition) {
	for _, a := range p.staged {
		db.stagedBytes -= a.charge
	}
	p.staged = nil
}

func (s *seal) encode() (*part, error) {
	prior, pending := s.prior, s.prefix
	if s.limit > 0 && len(pending) > 0 {
		w := &partWriter{buffer: new(bytes.Buffer)}
		if err := w.writeBatches(pending); err != nil {
			return nil, err
		}
		a := w.asResident()
		if a.charge <= s.limit {
			return a, nil
		}
		// The segment is incompressible or the budget is nearly full.
		// Reuse the encoded bytes for an immediate disk checkpoint.
		prior = append(prior[:len(prior):len(prior)], a)
		pending = nil
	}
	w, err := createPart(s.day.dir)
	if err != nil {
		return nil, err
	}
	defer w.abort()
	for _, a := range prior {
		if err = w.appendResident(a); err != nil {
			return nil, err
		}
	}
	if err = w.writeBatches(pending); err != nil {
		return nil, err
	}
	return w.finish()
}

func (w *partWriter) asResident() *part {
	a := &part{path: "inmemory", dataEnd: w.pos, blocks: w.blocks}
	// Include the index and all separately allocated labels, enum filters
	// and metadata. Round upward for column structs and backing arrays.
	charge := int64(256 + 128*cap(a.blocks))
	for _, b := range a.blocks {
		charge += int64(160*cap(b.Columns) + 16*cap(b.labels))
		for _, key := range b.labels {
			charge += int64(len(key))
		}
		for i := range b.Columns {
			c := &b.Columns[i]
			charge += int64(len(c.Name) + len(c.Const))
			if c.Integer != nil || c.hex != nil {
				charge += 32
			}
			if c.DictItems != 0 {
				charge += int64(cap(c.Filter))
			} else if len(c.Filter) != 0 {
				c.filterAt = int64(w.buffer.Len())
				c.filterSize = uint32(len(c.Filter))
				c.filterCRC = crc32.Checksum(c.Filter, crcTable)
				w.buffer.Write(c.Filter)
				c.Filter = nil
			}
		}
	}
	a.resident = w.buffer.Bytes()
	a.size = int64(len(a.resident))
	a.charge = charge + int64(cap(a.resident))
	return a
}

// Copy the column area in one write. Commit the checksums already computed
// by the encoder. Rebase a private copy of the metadata, never an index a
// concurrent query may be traversing.
func (w *partWriter) appendResident(a *part) error {
	if a.resident == nil || a.dataEnd <= 0 || a.dataEnd > int64(len(a.resident)) {
		return errors.New("invalid compressed section")
	}
	for _, b := range a.blocks {
		b.Columns = slices.Clone(b.Columns)
		for i := range b.Columns {
			c := &b.Columns[i]
			if c.Packed > 0 {
				if c.Offset < 0 || c.Offset > a.dataEnd-int64(c.Packed) ||
					crc32.Checksum(a.resident[c.Offset:c.Offset+int64(c.Packed)], crcTable) != c.CRC {
					return errors.New("damaged staged column")
				}
				c.Offset += w.pos
			}
			if c.filterSize != 0 {
				if c.filterAt < a.dataEnd || c.filterAt > int64(len(a.resident))-int64(c.filterSize) {
					return errors.New("invalid staged token filter")
				}
				c.Filter = a.resident[c.filterAt : c.filterAt+int64(c.filterSize)]
				if crc32.Checksum(c.Filter, crcTable) != c.filterCRC {
					return errors.New("damaged staged token filter")
				}
			}
		}
		w.blocks = append(w.blocks, b)
	}
	if _, err := w.f.Write(a.resident[:a.dataEnd]); err != nil {
		return err
	}
	w.pos += a.dataEnd
	return nil
}
