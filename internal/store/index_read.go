package store

import (
	"errors"
	"fmt"
	"hash/crc32"
	"io"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func (c column) decodeHex(raw []byte, rows int) (*columnData, error) {
	if len(raw) < 2 {
		return nil, errors.New("missing hex header")
	}
	width := 2 * int(raw[1])
	if raw[0]&hexFlagUUID != 0 {
		width = 36
	}
	if rows*(1+uvarintLen(uint64(width))+width) != int(c.expanded) {
		return nil, errors.New("hex expansion length mismatch")
	}
	return decodeHexValues(raw, rows)
}

func (c column) expandTemplate(raw []byte, rows int) ([]byte, error) {
	out, err := expandTemplateLimit(raw, rows, int(c.expanded))
	if err != nil {
		return nil, err
	}
	if len(out) != int(c.expanded) {
		return nil, errors.New("template expansion length mismatch")
	}
	return out, nil
}

func (c column) readFilter(f io.ReaderAt, stats *ScanStats) ([]byte, error) {
	if c.filterSize == 0 || c.filterSize > maxTokenFilterBytes {
		return nil, errors.New("invalid filter size")
	}
	raw := make([]byte, c.filterSize)
	if _, err := f.ReadAt(raw, c.filterAt); err != nil {
		return nil, err
	}
	if stats != nil {
		stats.BytesRead += uint64(len(raw))
	}
	if crc32.Checksum(raw, crcTable) != c.filterCRC {
		return nil, fmt.Errorf("filter checksum failed for %q", c.Name)
	}
	return raw, nil
}

// Reject cheaply from resident metadata before touching a text filter. A
// failed read is an error, never evidence that a matching row is absent.
// Data and filter offsets are disjoint within the same generation.
func (b block) matches(f *lazyPart, cache *columnCache, t logdata.Tenant, o ScanOptions) (bool, error) {
	if !b.mightMatch(t, o) {
		return false, nil
	}
	for _, h := range o.Hints {
		if h.Value == "" || h.Field == "_time" || h.Field == "_stream_id" {
			continue
		}
		i, ok := b.columnIndex(h.Field)
		if !ok || b.Columns[i].filterSize == 0 {
			continue
		}
		c := b.Columns[i]
		d, err := cache.load(cacheKey{part: f.part.generation(), offset: c.filterAt}, func() (*columnData, error) {
			bits, err := c.readFilter(f, o.Stats)
			if err != nil {
				return nil, err
			}
			return &columnData{filter: bits, size: int64(len(bits))}, nil
		})
		if err != nil {
			return false, err
		}
		if !mayHaveTokens(d.filter, h) {
			return false, nil
		}
	}
	return true, nil
}
