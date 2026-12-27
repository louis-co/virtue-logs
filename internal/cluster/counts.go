package cluster

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net/http"
	"unicode/utf8"

	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/store"
)

// RPC v1 clients and nodes continue to exchange ordinary scans. A count
// request is optional, bound to the same tenant and scan and never replayed.
// A distinct terminal frame makes an empty reduced response unambiguous.
type countsEnd struct {
	Version string
	Stats   store.ScanStats
	Found   int64
	Groups  uint64
}

func (s *Server) counts(ctx context.Context, w http.ResponseWriter, r *http.Request, frames io.Writer, q request) bool {
	if q.Reduce == nil || r.Header.Get(reductionHeader) != countVersion || len(r.Header.Values(reductionHeader)) != 1 {
		return false
	}
	run, ok := search.PrepareCounts(ctx, s.Reader, q.Tenant, q.Scan, *q.Reduce)
	if !ok {
		return false
	}
	w.Header().Set(reductionHeader, countVersion)
	// Low-cardinality reductions can produce their first group only at EOF.
	// Complete the HTTP handshake before doing the scan. As with a normal
	// stream, only the terminal frame signifies a successful operation.
	w.WriteHeader(http.StatusOK)
	_ = http.NewResponseController(w).Flush()
	end := countsEnd{Version: countVersion}
	found, err := run(func(groups []ql.CountGroup) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := writeCounts(frames, groups, *q.Reduce, end.Groups); err != nil {
			return err
		}
		end.Groups += uint64(len(groups))
		return nil
	})
	if ctx.Err() != nil {
		return true
	}
	if err != nil {
		_ = writeJSON(frames, msgError, completion{Error: "incomplete storage operation"})
		return true
	}
	end.Found, end.Stats = found, *q.Scan.Stats
	_ = writeJSON(frames, msgCountsEnd, end)
	return true
}

func (s *stream) readCounts(fn func(packet) error) (store.ScanStats, error) {
	var end countsEnd
	var received uint64
	for {
		kind, data, err := readBoundedFrame(s.rd, maxBatch)
		if err != nil {
			return store.ScanStats{}, unavailable()
		}
		switch kind {
		case msgCounts:
			groups, err := decodeCounts(data, *s.reduce, received)
			if err != nil {
				return store.ScanStats{}, unavailable()
			}
			received += uint64(len(groups))
			if err = fn(packet{counts: groups}); err != nil {
				return store.ScanStats{}, err
			}
		case msgCountsEnd:
			if len(data) > 4096 || json.Unmarshal(data, &end) != nil || end.Version != countVersion || end.Found < 0 || end.Groups != received ||
				(end.Stats.Partial && !s.allowPartial) || len(end.Stats.Columns) > 0 ||
				(!end.Stats.Partial && (uint64(end.Found) < received || end.Found > 0 && received == 0)) {
				return store.ScanStats{}, unavailable()
			}
			if _, err = s.rd.ReadByte(); err != io.EOF || s.conflictingDurability() {
				return store.ScanStats{}, unavailable()
			}
			s.found = end.Found
			s.node.reducedScans.Add(1)
			s.node.reducedGroups.Add(received)
			s.node.reducedRows.Add(uint64(end.Found))
			return end.Stats, nil
		default:
			return store.ScanStats{}, unavailable()
		}
	}
}

// The payload begins with the group count, both positional arities and
// the starting group index. Detect missing or repeated batches before merge.
// Group timestamps retain all 64 bits. Sparse labels can be empty. Neither
// aliases nor rate denominators are transmitted per group.
func writeCounts(w io.Writer, groups []ql.CountGroup, q search.CountRequest, start uint64) error {
	if q.Labels < 0 || q.Labels > ql.MaxCountFields || q.Values < 1 || q.Values > ql.MaxCountFields {
		return errCorrupt
	}
	for len(groups) > 0 {
		b := binary.LittleEndian.AppendUint64([]byte{0, 0, byte(q.Labels), byte(q.Values)}, start)
		n := 0
		for n < min(512, len(groups)) && len(b) < 256<<10 {
			g := groups[n]
			if len(g.Labels) != q.Labels || len(g.Values) != q.Values {
				return errCorrupt
			}
			b = binary.LittleEndian.AppendUint64(b, uint64(g.Time))
			for _, v := range g.Labels {
				if len(v) > 2<<20 || len(b)+len(v) > maxBatch || !utf8.ValidString(v) {
					return errOversized
				}
				b = binary.AppendUvarint(b, uint64(len(v)))
				b = append(b, v...)
			}
			for _, v := range g.Values {
				b = binary.AppendUvarint(b, v)
			}
			n++
		}
		if len(b) > maxBatch {
			return errOversized
		}
		binary.LittleEndian.PutUint16(b, uint16(n))
		if err := writeFrame(w, msgCounts, b); err != nil {
			return err
		}
		groups = groups[n:]
		start += uint64(n)
	}
	return nil
}

func decodeCounts(b []byte, q search.CountRequest, start uint64) ([]ql.CountGroup, error) {
	if len(b) < 12 || len(b) > maxBatch || int(b[2]) != q.Labels || int(b[3]) != q.Values || binary.LittleEndian.Uint64(b[4:]) != start ||
		q.Labels > ql.MaxCountFields || q.Values == 0 || q.Values > ql.MaxCountFields {
		return nil, errCorrupt
	}
	n := int(binary.LittleEndian.Uint16(b))
	b = b[12:]
	if n == 0 || n > 512 || n*(8+q.Labels+q.Values) > len(b) {
		return nil, errCorrupt
	}
	groups := make([]ql.CountGroup, n)
	for i := range groups {
		if len(b) < 8 {
			return nil, errCorrupt
		}
		g := &groups[i]
		g.Time = int64(binary.LittleEndian.Uint64(b))
		b = b[8:]
		g.Labels = make([]string, q.Labels)
		for j := range g.Labels {
			size, k := binary.Uvarint(b)
			if k <= 0 || size > 2<<20 || int(size) > len(b)-k {
				return nil, errCorrupt
			}
			b = b[k:]
			if !utf8.Valid(b[:size]) {
				return nil, errCorrupt
			}
			g.Labels[j] = string(b[:size])
			b = b[size:]
		}
		g.Values = make([]uint64, q.Values)
		for j := range g.Values {
			v, k := binary.Uvarint(b)
			if k <= 0 {
				return nil, errCorrupt
			}
			b = b[k:]
			g.Values[j] = v
		}
	}
	if len(b) != 0 {
		return nil, errCorrupt
	}
	return groups, nil
}
