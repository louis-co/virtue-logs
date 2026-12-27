package store

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// VerifyPart validates one immutable storage part, including columns that
// ordinary indexed queries may skip. It reads from a bounded range without
// opening a live database or updating any metadata.
func VerifyPart(ctx context.Context, r io.ReaderAt, size int64, day string) (int64, error) {
	return VerifyPartTenants(ctx, r, size, day, nil)
}

// VerifyPartTenants performs the same checks as VerifyPart. After the entire
// part passes, it calls visit once per block with its tenant and checked row
// count. A tenant can occur in multiple blocks.
func VerifyPartTenants(ctx context.Context, r io.ReaderAt, size int64, day string, visit func(logdata.Tenant, int64)) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if r == nil || size < footerSize {
		return 0, errors.New("invalid part size")
	}
	src := io.NewSectionReader(r, 0, size)
	p, err := readPartIndex(src, size, "snapshot")
	if err != nil {
		return 0, err
	}
	if len(p.blocks) == 0 {
		return 0, errors.New("empty storage part")
	}
	var offset, count, filters int64
	for i, b := range p.blocks {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if time.Unix(0, b.First).UTC().Format("20060102") != day || time.Unix(0, b.Last).UTC().Format("20060102") != day {
			return 0, fmt.Errorf("block %d is outside partition %s", i, day)
		}
		// Writers lay out packed columns contiguously in sorted index
		// order. Bound the expanded block before materializing its rows.
		var raw, constants int64
		for _, c := range b.Columns {
			if c.codec == indexStream {
				raw += int64(c.expanded)
			} else if c.Const != "" {
				if c.Name == "_time" || c.Packed != 0 || c.Raw != 0 || c.Offset != 0 || c.CRC != 0 || len(c.Filter) != 0 || len(c.Const) > 512 {
					return 0, errors.New("invalid constant column")
				}
				constants += int64(b.Rows)
				raw += int64(len(c.Const)) * int64(b.Rows)
			} else {
				if c.Offset != offset {
					return 0, errors.New("non-contiguous column range")
				}
				offset += int64(c.Packed)
				raw += int64(max(c.Raw, c.expanded))
				if c.filterSize > 0 {
					if _, err := c.readFilter(src, nil); err != nil {
						return 0, fmt.Errorf("block %d: %w", i, err)
					}
					filters += int64(c.filterSize)
				}
			}
			if raw > 2*maxBlockSize || constants > 131072 {
				return 0, errors.New("invalid expanded block size")
			}
		}
		rows, err := decodeBlock(ctx, src, b, ScanOptions{})
		if err != nil {
			return 0, fmt.Errorf("block %d: %w", i, err)
		}
		if len(rows) != b.Rows || rows[0].Time != b.First || rows[len(rows)-1].Time != b.Last {
			return 0, errors.New("block timestamp or count mismatch")
		}
		count += int64(len(rows))
	}
	var indexLen [4]byte
	if _, err := src.ReadAt(indexLen[:], size-footerSize); err != nil {
		return 0, err
	}
	if offset+filters != size-footerSize-int64(binary.LittleEndian.Uint32(indexLen[:])) {
		return 0, errors.New("unreferenced storage part bytes")
	}
	if visit != nil {
		for _, b := range p.blocks {
			visit(b.Tenant, int64(b.Rows))
		}
	}
	return count, nil
}
