package store

import (
	"context"
	"fmt"
	"hash/crc32"
	"slices"
)

// Automatic merges mainly reduce open files on busy days. Rebuilding dense
// blocks rarely reduces their number, but decodes and re-encodes every field.
// Coalesce small blocks as usual. A manual merge remains a full re-encode,
// including when the operator wants to upgrade older storage formats.
func denseParts(parts []*part) bool {
	var rows, blocks, source int64
	for _, p := range parts {
		if !p.current {
			return false
		}
		for _, b := range p.blocks {
			blocks++
			rows += int64(b.Rows)
			source += b.SourceBytes
		}
	}
	return blocks > 0 && (rows >= blocks*(maxBlockRows/2) || source >= blocks*(maxBlockSize/4))
}

func (w *partWriter) copyParts(ctx context.Context, reads *partReads, parts []*part) error {
	var buf []byte
	for _, p := range parts {
		f := &lazyPart{ctx: ctx, part: p, reads: reads, stream: true}
		err := w.copyBlocks(ctx, f, &buf)
		f.close()
		if err != nil {
			return fmt.Errorf("merging %s: %w", p.path, err)
		}
	}
	return nil
}

// Replace only the physical offsets. Verify every source column before
// publishing a new part, even if the column has never been queried.
func (w *partWriter) copyBlocks(ctx context.Context, f *lazyPart, buf *[]byte) error {
	first := len(w.blocks)
	var src int64
	for _, b := range f.part.blocks {
		if err := ctx.Err(); err != nil {
			return err
		}
		b.Columns = slices.Clone(b.Columns)
		size := 0
		for _, col := range b.Columns {
			if col.Packed == 0 {
				continue
			}
			if col.Packed > col.Raw || col.Raw > maxColumnSize || col.Offset != src+int64(size) || size+int(col.Packed) > 2*maxColumnSize {
				return fmt.Errorf("invalid column range for %q", col.Name)
			}
			size += int(col.Packed)
		}
		// The index proves contiguous storage. Read the block once,
		// then check each column and rebase its offset separately.
		data := slices.Grow((*buf)[:0], size)[:size]
		if _, err := f.ReadAt(data, src); err != nil {
			return err
		}
		for i := range b.Columns {
			c := &b.Columns[i]
			if c.Packed == 0 {
				continue
			}
			off := c.Offset - src
			if crc32.Checksum(data[off:off+int64(c.Packed)], crcTable) != c.CRC {
				return fmt.Errorf("column checksum failed for %q", c.Name)
			}
			c.Offset = w.pos + off
		}
		if _, err := w.f.Write(data); err != nil {
			return err
		}
		src += int64(size)
		w.pos += int64(size)
		w.blocks = append(w.blocks, b)
		*buf = data[:0]
	}
	// Text filters follow all of the part's column bytes. Visiting
	// them in physical order keeps the sequential reader on one range
	// and avoids fetching the same read-ahead windows for every column.
	// No part can be published until these checksums also pass.
	for _, b := range w.blocks[first:] {
		if err := ctx.Err(); err != nil {
			return err
		}
		for i := range b.Columns {
			c := &b.Columns[i]
			if c.filterSize == 0 {
				continue
			}
			bits, err := c.readFilter(f, nil)
			if err != nil {
				return err
			}
			c.Filter = bits
		}
	}
	return nil
}
