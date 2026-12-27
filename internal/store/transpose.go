package store

import (
	"bytes"
	"encoding/binary"
	"math/bits"
	"strings"
	"sync"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

const (
	constMaxLen          = 512
	excludedColID        = ^uint32(0)
	colVariedFlag        = uint32(1) << 31
	maxPooledStates      = 4096
	maxPooledMapLen      = 4096
	maxPooledNameIDs     = 8192
	maxPooledBatchSlots  = 256
	maxPooledStaging     = 2 << 20
	maxPooledLarge       = 256
	maxPooledConstCands  = 1024
	largeStagingValueLen = 4096
)

// hotCol holds the per-column counters accessed on every row occurrence.
// 16 bytes, pointer-free (4 columns per 64B cache line, zero GC scanning).
// While varied (count&colVariedFlag != 0): size is exact encoded bytes in pass 1
// and write cursor in arena in pass 2.
// While still a constant candidate (count&colVariedFlag == 0 && last > 0):
// size holds the index into transposeScratch.constCands (or constBytes).
type hotCol struct {
	size  int
	last  uint32
	count uint32
}

type constCand struct {
	bytes   []byte
	str     string
	fromStr bool
}

type prefixFill struct {
	cid   uint32
	count uint32
	cand  uint32
}

type largeEntry struct {
	str   string
	bytes []byte
	cid   uint32
	skip  uint32
}

// An arena belongs to one in-flight encoder, until all of its column
// bytes have been written. A reader or published index must never retain
// an arena slice. Every byte of a reused span is initialized by the
// transposer, including each sparse column's first skip.
type columnArena struct{ data []byte }

const maxColumnArena = 3 << 20

var arenaPool = sync.Pool{New: func() any { return new(columnArena) }}

func (a *columnArena) take(n int) []byte {
	if a == nil || n > maxColumnArena {
		return make([]byte, n)
	}
	if cap(a.data) < n {
		const bucket = 64 << 10
		a.data = make([]byte, (n+bucket-1)&^(bucket-1))
	}
	return a.data[:n:n]
}

type transposeScratch struct {
	arena      *columnArena
	hot        []hotCol
	names      []string
	constCands []constCand
	constBytes [][]byte
	prefixes   []prefixFill
	nameToID   map[string]uint32
	nameIDs    []uint32
	batchMaps  [][]uint32
	staging    []byte
	large      []largeEntry
}

var transposePool = sync.Pool{
	New: func() any {
		return &transposeScratch{}
	},
}

func (s *transposeScratch) reset(batchSlots, colHint int) {
	if cap(s.hot) < colHint+1 {
		s.hot = make([]hotCol, 1, max(32, colHint+1))
	} else {
		s.hot = s.hot[:1]
	}
	s.hot[0] = hotCol{count: colVariedFlag} // slot 0 reserved for _time

	if cap(s.names) < colHint+1 {
		s.names = make([]string, 1, max(32, colHint+1))
	} else {
		s.names = s.names[:1]
	}
	s.names[0] = "_time"

	s.constCands = s.constCands[:0]
	s.constBytes = s.constBytes[:0]
	s.prefixes = s.prefixes[:0]

	if s.nameToID == nil {
		s.nameToID = make(map[string]uint32, max(32, colHint))
	}
	s.nameIDs = s.nameIDs[:0]
	if batchSlots > 0 {
		if cap(s.batchMaps) < batchSlots {
			s.batchMaps = make([][]uint32, batchSlots)
		} else {
			s.batchMaps = s.batchMaps[:batchSlots]
			clear(s.batchMaps)
		}
	} else {
		s.batchMaps = s.batchMaps[:0]
	}
	s.staging = s.staging[:0]
	s.large = s.large[:0]
}

func (s *transposeScratch) resetDirect(numNames int) {
	if cap(s.hot) < numNames {
		s.hot = make([]hotCol, numNames)
	} else {
		s.hot = s.hot[:numNames]
		clear(s.hot)
	}
	s.constBytes = s.constBytes[:0]
}

func (s *transposeScratch) release() {
	s.arena = nil
	// Clear all references to caller buffers before returning to the pool.
	clear(s.names)
	s.names = s.names[:0]
	clear(s.constCands)
	s.constCands = s.constCands[:0]
	clear(s.constBytes)
	s.constBytes = s.constBytes[:0]
	s.hot = s.hot[:0]
	s.prefixes = s.prefixes[:0]
	s.nameIDs = s.nameIDs[:0]
	clear(s.batchMaps)
	s.batchMaps = s.batchMaps[:0]
	clear(s.large)
	s.large = s.large[:0]
	s.staging = s.staging[:0]

	if len(s.nameToID) > maxPooledMapLen {
		s.nameToID = nil
	} else {
		clear(s.nameToID)
	}
	if cap(s.hot) > maxPooledStates {
		s.hot = nil
	}
	if cap(s.names) > maxPooledStates {
		s.names = nil
	}
	if cap(s.constCands) > maxPooledConstCands {
		s.constCands = nil
	}
	if cap(s.constBytes) > maxPooledConstCands {
		s.constBytes = nil
	}
	if cap(s.prefixes) > maxPooledConstCands {
		s.prefixes = nil
	}
	if cap(s.nameIDs) > maxPooledNameIDs {
		s.nameIDs = nil
	}
	if cap(s.batchMaps) > maxPooledBatchSlots {
		s.batchMaps = nil
	}
	if cap(s.staging) > maxPooledStaging {
		s.staging = nil
	}
	if cap(s.large) > maxPooledLarge {
		s.large = nil
	}
	transposePool.Put(s)
}

func (s *transposeScratch) batchNameMap(srcIdx uint32, n int) []uint32 {
	if m := s.batchMaps[srcIdx]; m != nil {
		return m
	}
	if cap(s.nameIDs)-len(s.nameIDs) < n {
		nextCap := max(len(s.nameIDs)*2, n, 256)
		s.nameIDs = make([]uint32, 0, nextCap)
	}
	start := len(s.nameIDs)
	m := s.nameIDs[start : start+n : start+n]
	clear(m)
	s.nameIDs = s.nameIDs[:start+n]
	s.batchMaps[srcIdx] = m
	return m
}

func uvarintLen32(x uint32) int {
	if x < 1<<7 {
		return 1
	}
	if x < 1<<14 {
		return 2
	}
	if x < 1<<21 {
		return 3
	}
	if x < 1<<28 {
		return 4
	}
	return 5
}

func uvarintLen64(x uint64) int {
	if x < 1<<7 {
		return 1
	}
	if x < 1<<14 {
		return 2
	}
	if x < 1<<21 {
		return 3
	}
	return (bits.Len64(x) + 6) / 7
}

func putUvarint32(dst []byte, pos int, x uint32) int {
	if x < 0x80 {
		dst[pos] = byte(x)
		return pos + 1
	}
	if x < 0x4000 {
		dst[pos] = byte(x) | 0x80
		dst[pos+1] = byte(x >> 7)
		return pos + 2
	}
	for x >= 0x80 {
		dst[pos] = byte(x) | 0x80
		x >>= 7
		pos++
	}
	dst[pos] = byte(x)
	return pos + 1
}

func putUvarint64(dst []byte, pos int, x uint64) int {
	if x < 0x80 {
		dst[pos] = byte(x)
		return pos + 1
	}
	if x < 0x4000 {
		dst[pos] = byte(x) | 0x80
		dst[pos+1] = byte(x >> 7)
		return pos + 2
	}
	for x >= 0x80 {
		dst[pos] = byte(x) | 0x80
		x >>= 7
		pos++
	}
	dst[pos] = byte(x)
	return pos + 1
}

func getUvarint32Slow(src []byte, pos int) (uint32, int) {
	b := src[pos]
	x := uint32(b & 0x7f)
	b1 := src[pos+1]
	if b1 < 0x80 {
		return x | uint32(b1)<<7, pos + 2
	}
	v, n := binary.Uvarint(src[pos:])
	return uint32(v), pos + n
}

func growBytes(b []byte, need int) []byte {
	nextCap := max(cap(b)*2, len(b)+need, 4096)
	nb := make([]byte, len(b), nextCap)
	copy(nb, b)
	return nb
}

func stageStringSlow(staging []byte, large []largeEntry, cid, skip uint32, v string) ([]byte, []largeEntry, int) {
	vlen := len(v)
	entryLen := uvarintLen32(skip) + uvarintLen32(uint32(vlen)) + vlen
	if vlen <= largeStagingValueLen {
		need := 20 + vlen
		if cap(staging)-len(staging) < need {
			staging = growBytes(staging, need)
		}
		pos := len(staging)
		buf := staging[:cap(staging)]
		pos = putUvarint32(buf, pos, cid)
		pos = putUvarint32(buf, pos, uint32(entryLen))
		pos = putUvarint32(buf, pos, skip)
		pos = putUvarint32(buf, pos, uint32(vlen))
		pos += copy(buf[pos:], v)
		return buf[:pos], large, entryLen
	}
	if cap(staging)-len(staging) < 6 {
		staging = growBytes(staging, 6)
	}
	pos := len(staging)
	buf := staging[:cap(staging)]
	pos = putUvarint32(buf, pos, cid)
	buf[pos] = 0
	return buf[:pos+1], append(large, largeEntry{str: v, cid: cid, skip: skip}), entryLen
}

func stageString(staging []byte, large []largeEntry, cid, skip uint32, v string) ([]byte, []largeEntry, int) {
	vlen := len(v)
	if cid < 0x80 && skip < 0x80 && vlen < 126 && cap(staging)-len(staging) >= 4+vlen {
		pos := len(staging)
		buf := staging[:pos+4+vlen]
		buf[pos] = byte(cid)
		buf[pos+1] = byte(vlen + 2)
		buf[pos+2] = byte(skip)
		buf[pos+3] = byte(vlen)
		copy(buf[pos+4:], v)
		return buf, large, vlen + 2
	}
	return stageStringSlow(staging, large, cid, skip, v)
}

func stageBytesSlow(staging []byte, large []largeEntry, cid, skip uint32, v []byte) ([]byte, []largeEntry, int) {
	vlen := len(v)
	entryLen := uvarintLen32(skip) + uvarintLen32(uint32(vlen)) + vlen
	if vlen <= largeStagingValueLen {
		need := 20 + vlen
		if cap(staging)-len(staging) < need {
			staging = growBytes(staging, need)
		}
		pos := len(staging)
		buf := staging[:cap(staging)]
		pos = putUvarint32(buf, pos, cid)
		pos = putUvarint32(buf, pos, uint32(entryLen))
		pos = putUvarint32(buf, pos, skip)
		pos = putUvarint32(buf, pos, uint32(vlen))
		pos += copy(buf[pos:], v)
		return buf[:pos], large, entryLen
	}
	if cap(staging)-len(staging) < 6 {
		staging = growBytes(staging, 6)
	}
	pos := len(staging)
	buf := staging[:cap(staging)]
	pos = putUvarint32(buf, pos, cid)
	buf[pos] = 0
	return buf[:pos+1], append(large, largeEntry{bytes: v, cid: cid, skip: skip}), entryLen
}

func stageBytes(staging []byte, large []largeEntry, cid, skip uint32, v []byte) ([]byte, []largeEntry, int) {
	vlen := len(v)
	if cid < 0x80 && skip < 0x80 && vlen < 126 && cap(staging)-len(staging) >= 4+vlen {
		pos := len(staging)
		buf := staging[:pos+4+vlen]
		buf[pos] = byte(cid)
		buf[pos+1] = byte(vlen + 2)
		buf[pos+2] = byte(skip)
		buf[pos+3] = byte(vlen)
		copy(buf[pos+4:], v)
		return buf, large, vlen + 2
	}
	return stageBytesSlow(staging, large, cid, skip, v)
}

func fillRepeatedBytes(dst []byte, pos int, count int, val []byte) int {
	p := pos
	dst[p] = 0
	p = putUvarint32(dst, p+1, uint32(len(val)))
	p += copy(dst[p:], val)
	entryLen := p - pos
	total := count * entryLen
	for filled := entryLen; filled < total; {
		filled += copy(dst[pos+filled:pos+total], dst[pos:pos+filled])
	}
	return pos + total
}

func fillRepeatedString(dst []byte, pos int, count int, val string) int {
	p := pos
	dst[p] = 0
	p = putUvarint32(dst, p+1, uint32(len(val)))
	p += copy(dst[p:], val)
	entryLen := p - pos
	total := count * entryLen
	for filled := entryLen; filled < total; {
		filled += copy(dst[pos+filled:pos+total], dst[pos:pos+filled])
	}
	return pos + total
}

func cloneConst(c *constCand) string {
	if c.fromStr {
		return strings.Clone(c.str)
	}
	return string(c.bytes)
}

func encodeTimeArena(arena []byte, rows []rowOrder) {
	tpos := 0
	prev := rows[0].Time
	for _, r := range rows {
		d := uint64(r.Time - prev)
		if d < 0x80 {
			arena[tpos] = byte(d)
			tpos++
		} else {
			tpos = putUvarint64(arena, tpos, d)
		}
		prev = r.Time
	}
}

func packedNamesClean(names []string) bool {
	for _, k := range names {
		if k == "" || k == "_time" || k == "_stream_id" {
			return false
		}
	}
	return true
}

// estimateStagingBytes samples up to 8 rows to size the staging buffer on a
// cold pool, avoiding repeated 2x slice doublings without over-allocating.
func estimateStagingBytes(batches []batch, rows []rowOrder) int {
	n := len(rows)
	samples := min(8, n)
	step := max(1, n/samples)
	sampleBytes := 0
	for s := 0; s < samples; s++ {
		r := rows[s*step]
		b := &batches[r.source]
		if p := b.packed; p != nil {
			var from, offset uint32
			if r.index > 0 {
				from = p.Rows[r.index-1].End
				if from > 0 {
					offset = p.Fields[from-1].End
				}
			}
			end := p.Rows[r.index].End
			for _, f := range p.Fields[from:end] {
				vlen := int(f.End - offset)
				if vlen > 0 && vlen <= largeStagingValueLen {
					sampleBytes += vlen + 6
				} else if vlen > largeStagingValueLen {
					sampleBytes += 4
				}
				offset = f.End
			}
		} else {
			for k, v := range b.rows[r.index].Fields {
				if k == "_time" || k == "_stream_id" || v == "" {
					continue
				}
				if len(v) <= largeStagingValueLen {
					sampleBytes += len(v) + 6
				} else {
					sampleBytes += 4
				}
			}
		}
	}
	// Scale to all rows; cap at maxPooledStaging so huge outliers grow on demand.
	est := (sampleBytes * n) / samples
	// Constant fields take 0 bytes in staging, so trim estimate slightly to avoid
	// wasting memory on constant-heavy blocks while staying in 1-2 allocations.
	est = est - est/4 + 256
	return min(maxPooledStaging, max(256, est))
}

// transposeRows transposes ordinary and packed batches for one block into
// column builders matching store.encodeBlock semantics.
//
// Constant columns (!varied && last == len(rows) && len(constant) <= 512) are
// detected without allocating sparse column bytes, and their constant string is
// copied so no reference to caller buffers is retained. All non-constant column
// buffers are packed into a single exact-sized arena slice (3-index sliced per
// column) to minimize allocations, slice doubling, and peak RSS.
func transposeRows(batches []batch, rows []rowOrder, arena *columnArena) map[string]*colBuilder {
	n := len(rows)
	if n == 0 {
		return map[string]*colBuilder{"_time": {varied: true}}
	}

	// Quick pre-scan: exact _time bytes, referenced batch range, and batch kinds.
	minSrc, maxSrc := rows[0].source, rows[0].source
	hasPacked, hasRows := false, false
	prev := rows[0].Time
	timeBytes := 0
	for _, r := range rows {
		d := uint64(r.Time - prev)
		if d < 0x80 {
			timeBytes++
		} else {
			timeBytes += uvarintLen64(d)
		}
		prev = r.Time
		if r.source < minSrc {
			minSrc = r.source
		}
		if r.source > maxSrc {
			maxSrc = r.source
		}
		if batches[r.source].packed != nil {
			hasPacked = true
		} else {
			hasRows = true
		}
	}

	s := transposePool.Get().(*transposeScratch)
	s.arena = arena
	defer s.release()

	if hasPacked && !hasRows {
		if minSrc == maxSrc {
			p := batches[minSrc].packed
			if packedNamesClean(p.Names) {
				return buildColumnsSinglePacked(s, p, rows, timeBytes)
			}
		}
		s.reset(int(maxSrc-minSrc)+1, len(batches[minSrc].packed.Names))
		return buildColumnsPacked(s, batches, rows, minSrc, timeBytes)
	}

	batchSlots := 0
	colHint := 32
	if hasPacked {
		batchSlots = int(maxSrc-minSrc) + 1
	} else {
		colHint = len(batches[rows[0].source].rows[rows[0].index].Fields)
	}
	s.reset(batchSlots, colHint)
	if cap(s.staging) == 0 {
		s.staging = make([]byte, 0, estimateStagingBytes(batches, rows))
	}
	return buildColumnsGeneral(s, batches, rows, minSrc, timeBytes)
}

// buildColumnsSinglePacked handles the common case where every row in the block
// comes from a single validated PackedRows batch. Field IDs index hot directly
// with zero nameToID map lookups or allocations, and constant candidates are
// stored only for row-0 fields.
func buildColumnsSinglePacked(s *transposeScratch, p *logdata.PackedRows, rows []rowOrder, timeBytes int) map[string]*colBuilder {
	n := len(rows)
	numNames := len(p.Names)
	s.resetDirect(numNames)
	hot := s.hot
	constBytes := s.constBytes

	pRows := p.Rows
	pFields := p.Fields
	data := p.Data

	// Pass 1: direct-indexed constant tracking and exact byte sizing.
	for i, r := range rows {
		var from, offset uint32
		if r.index > 0 {
			from = pRows[r.index-1].End
			if from > 0 {
				offset = pFields[from-1].End
			}
		}
		end := pRows[r.index].End
		fields := pFields[from:end]
		ui := uint32(i)
		for _, f := range fields {
			fEnd := f.End
			vlen := int(fEnd - offset)
			if vlen == 0 {
				continue
			}
			st := &hot[f.Name]
			if st.count&colVariedFlag != 0 {
				skip := ui - st.last
				sz := vlen + 2
				if skip >= 0x80 {
					sz += uvarintLen32(skip) - 1
				}
				if vlen >= 0x80 {
					sz += uvarintLen32(uint32(vlen)) - 1
				}
				st.size += sz
				st.last = ui + 1
				st.count++
			} else if st.last == 0 {
				if ui == 0 && vlen <= constMaxLen {
					st.size = len(constBytes)
					constBytes = append(constBytes, data[offset:fEnd])
					st.last = 1
					st.count = 1
				} else {
					st.size = uvarintLen32(ui) + uvarintLen32(uint32(vlen)) + vlen
					st.last = ui + 1
					st.count = 1 | colVariedFlag
				}
			} else {
				cb := constBytes[st.size]
				if ui == st.last && vlen == len(cb) && bytes.Equal(data[offset:fEnd], cb) {
					st.last = ui + 1
					st.count++
				} else {
					entryLen := 1 + uvarintLen32(uint32(len(cb))) + len(cb)
					st.size = int(st.last)*entryLen + uvarintLen32(ui-st.last) + uvarintLen32(uint32(vlen)) + vlen
					st.last = ui + 1
					st.count = (st.count + 1) | colVariedFlag
				}
			}
			offset = fEnd
		}
	}
	s.constBytes = constBytes

	// Count active columns and exact arena bytes.
	activeCols := 1 // _time
	totalBytes := timeBytes
	needPass2 := false
	un := uint32(n)
	for id := range numNames {
		st := &hot[id]
		if st.count == 0 {
			continue
		}
		activeCols++
		if st.count&colVariedFlag != 0 {
			totalBytes += st.size
			needPass2 = true
		} else if st.last < un {
			cb := constBytes[st.size]
			entryLen := 1 + uvarintLen32(uint32(len(cb))) + len(cb)
			totalBytes += int(st.last) * entryLen
		}
	}

	arena := s.arena.take(totalBytes)
	builders := make([]colBuilder, activeCols)
	cols := make(map[string]*colBuilder, activeCols)

	encodeTimeArena(arena, rows)
	builders[0] = colBuilder{
		data:   arena[0:timeBytes:timeBytes],
		varied: true,
	}
	cols["_time"] = &builders[0]

	off := timeBytes
	bIdx := 1
	names := p.Names
	for id := range numNames {
		st := &hot[id]
		if st.count == 0 {
			continue
		}
		b := &builders[bIdx]
		bIdx++
		b.last = int(st.last)
		if st.count&colVariedFlag != 0 {
			b.count = int(st.count &^ colVariedFlag)
			b.varied = true
			end := off + st.size
			b.data = arena[off:end:end]
			st.size = off
			st.last = 0
			off = end
		} else if st.last == un {
			b.count = int(st.count)
			b.constant = string(constBytes[st.size])
		} else {
			b.count = int(st.count)
			cb := constBytes[st.size]
			end := fillRepeatedBytes(arena, off, int(st.last), cb)
			b.data = arena[off:end:end]
			off = end
		}
		cols[names[id]] = b
	}

	if !needPass2 {
		return cols
	}

	// Pass 2: scatter varied fields directly into pre-sized arena slices.
	for i, r := range rows {
		var from, offset uint32
		if r.index > 0 {
			from = pRows[r.index-1].End
			if from > 0 {
				offset = pFields[from-1].End
			}
		}
		end := pRows[r.index].End
		fields := pFields[from:end]
		ui := uint32(i)
		for _, f := range fields {
			fEnd := f.End
			st := &hot[f.Name]
			if st.count&colVariedFlag == 0 {
				offset = fEnd
				continue
			}
			vlen := int(fEnd - offset)
			if vlen == 0 {
				continue
			}
			pos := st.size
			skip := ui - st.last
			if skip < 0x80 && vlen < 0x80 {
				arena[pos] = byte(skip)
				arena[pos+1] = byte(vlen)
				pos += 2
			} else {
				pos = putUvarint32(arena, pos, skip)
				pos = putUvarint32(arena, pos, uint32(vlen))
			}
			copy(arena[pos:], data[offset:fEnd])
			st.size = pos + vlen
			st.last = ui + 1
			offset = fEnd
		}
	}

	return cols
}

// buildColumnsPacked uses a two-pass exact-arena transposition for blocks
// backed by multiple PackedRows batches. Pass 1 binds field names once per
// source batch, detects constant columns without allocating strings, and
// computes exact encoded byte sizes without touching p.Data for varied columns.
// Pass 2 writes only non-constant varied columns directly into a single
// exact-sized arena.
func buildColumnsPacked(s *transposeScratch, batches []batch, rows []rowOrder, minSrc uint32, timeBytes int) map[string]*colBuilder {
	n := len(rows)
	hot := s.hot
	names := s.names
	constBytes := s.constBytes
	nameToID := s.nameToID

	lastSrc := ^uint32(0)
	var p *logdata.PackedRows
	var nameMap []uint32

	// Pass 1: bind names, track constant candidates, and compute exact sizes.
	for i, r := range rows {
		if r.source != lastSrc {
			lastSrc = r.source
			p = batches[lastSrc].packed
			nameMap = s.batchNameMap(lastSrc-minSrc, len(p.Names))
		}
		var from, offset uint32
		if r.index > 0 {
			from = p.Rows[r.index-1].End
			if from > 0 {
				offset = p.Fields[from-1].End
			}
		}
		end := p.Rows[r.index].End
		fields := p.Fields[from:end]
		ui := uint32(i)
		for _, f := range fields {
			fEnd := f.End
			vlen := int(fEnd - offset)
			if vlen == 0 {
				continue
			}
			cid := nameMap[f.Name]
			if cid == 0 {
				key := p.Names[f.Name]
				if key == "_time" || key == "_stream_id" || key == "" {
					nameMap[f.Name] = excludedColID
					offset = fEnd
					continue
				}
				cid = nameToID[key]
				if cid == 0 {
					cid = uint32(len(hot))
					nameToID[key] = cid
					hot = append(hot, hotCol{})
					names = append(names, key)
				}
				nameMap[f.Name] = cid
			} else if cid == excludedColID {
				offset = fEnd
				continue
			}

			st := &hot[cid]
			if st.count&colVariedFlag != 0 {
				skip := ui - st.last
				sz := vlen + 2
				if skip >= 0x80 {
					sz += uvarintLen32(skip) - 1
				}
				if vlen >= 0x80 {
					sz += uvarintLen32(uint32(vlen)) - 1
				}
				st.size += sz
				st.last = ui + 1
				st.count++
			} else if st.last == 0 {
				if ui == 0 && vlen <= constMaxLen {
					st.size = len(constBytes)
					constBytes = append(constBytes, p.Data[offset:fEnd])
					st.last = 1
					st.count = 1
				} else {
					st.size = uvarintLen32(ui) + uvarintLen32(uint32(vlen)) + vlen
					st.last = ui + 1
					st.count = 1 | colVariedFlag
				}
			} else {
				cb := constBytes[st.size]
				if ui == st.last && vlen == len(cb) && bytes.Equal(p.Data[offset:fEnd], cb) {
					st.last = ui + 1
					st.count++
				} else {
					entryLen := 1 + uvarintLen32(uint32(len(cb))) + len(cb)
					st.size = int(st.last)*entryLen + uvarintLen32(ui-st.last) + uvarintLen32(uint32(vlen)) + vlen
					st.last = ui + 1
					st.count = (st.count + 1) | colVariedFlag
				}
			}
			offset = fEnd
		}
	}

	s.hot = hot
	s.names = names
	s.constBytes = constBytes

	// Compute total arena bytes across _time and all non-constant columns.
	numCols := len(hot)
	totalBytes := timeBytes
	needPass2 := false
	un := uint32(n)
	for cid := 1; cid < numCols; cid++ {
		st := &hot[cid]
		if st.count&colVariedFlag != 0 {
			totalBytes += st.size
			needPass2 = true
		} else if st.last < un {
			cb := constBytes[st.size]
			entryLen := 1 + uvarintLen32(uint32(len(cb))) + len(cb)
			totalBytes += int(st.last) * entryLen
		}
	}

	arena := s.arena.take(totalBytes)
	builders := make([]colBuilder, numCols)
	cols := make(map[string]*colBuilder, numCols)

	encodeTimeArena(arena, rows)
	builders[0] = colBuilder{
		data:   arena[0:timeBytes:timeBytes],
		varied: true,
	}
	cols["_time"] = &builders[0]

	off := timeBytes
	for cid := 1; cid < numCols; cid++ {
		st := &hot[cid]
		b := &builders[cid]
		b.last = int(st.last)
		if st.count&colVariedFlag != 0 {
			b.count = int(st.count &^ colVariedFlag)
			b.varied = true
			end := off + st.size
			b.data = arena[off:end:end]
			st.size = off
			st.last = 0
			off = end
		} else if st.last == un {
			b.count = int(st.count)
			b.constant = string(constBytes[st.size])
		} else {
			b.count = int(st.count)
			end := fillRepeatedBytes(arena, off, int(st.last), constBytes[st.size])
			b.data = arena[off:end:end]
			off = end
		}
		cols[names[cid]] = b
	}

	if !needPass2 {
		return cols
	}

	// Remap excluded, constant, and prefix-only columns to 0 so Pass 2 skips them in O(1).
	for _, m := range s.batchMaps {
		for j, cid := range m {
			if cid == excludedColID || (cid != 0 && hot[cid].count&colVariedFlag == 0) {
				m[j] = 0
			}
		}
	}

	// Pass 2: scatter varied fields directly into pre-sized arena slices.
	lastSrc = ^uint32(0)
	for i, r := range rows {
		if r.source != lastSrc {
			lastSrc = r.source
			p = batches[lastSrc].packed
			nameMap = s.batchMaps[lastSrc-minSrc]
		}
		var from, offset uint32
		if r.index > 0 {
			from = p.Rows[r.index-1].End
			if from > 0 {
				offset = p.Fields[from-1].End
			}
		}
		end := p.Rows[r.index].End
		fields := p.Fields[from:end]
		ui := uint32(i)
		data := p.Data
		for _, f := range fields {
			fEnd := f.End
			cid := nameMap[f.Name]
			if cid == 0 {
				offset = fEnd
				continue
			}
			vlen := int(fEnd - offset)
			if vlen == 0 {
				continue
			}
			st := &hot[cid]
			pos := st.size
			skip := ui - st.last
			if skip < 0x80 && vlen < 0x80 {
				arena[pos] = byte(skip)
				arena[pos+1] = byte(vlen)
				pos += 2
			} else {
				pos = putUvarint32(arena, pos, skip)
				pos = putUvarint32(arena, pos, uint32(vlen))
			}
			copy(arena[pos:], data[offset:fEnd])
			st.size = pos + vlen
			st.last = ui + 1
			offset = fEnd
		}
	}

	return cols
}

// buildColumnsGeneral handles ordinary []logdata.Row batches and mixed
// packed+ordinary blocks. Each Row.Fields map is iterated only once; varied
// entries are appended sequentially to a pointer-free pooled staging buffer
// (with >4KiB values kept by reference in s.large to avoid double-copying),
// then scattered into a single exact-sized arena.
func buildColumnsGeneral(s *transposeScratch, batches []batch, rows []rowOrder, minSrc uint32, timeBytes int) map[string]*colBuilder {
	n := len(rows)
	hot := s.hot
	names := s.names
	constCands := s.constCands
	prefixes := s.prefixes
	nameToID := s.nameToID
	staging := s.staging
	large := s.large

	// Pass 1: single iteration over all rows and maps.
	for i, r := range rows {
		ui := uint32(i)
		source := &batches[r.source]
		if p := source.packed; p != nil {
			nameMap := s.batchNameMap(r.source-minSrc, len(p.Names))
			var from, offset uint32
			if r.index > 0 {
				from = p.Rows[r.index-1].End
				if from > 0 {
					offset = p.Fields[from-1].End
				}
			}
			end := p.Rows[r.index].End
			for _, f := range p.Fields[from:end] {
				fEnd := f.End
				vlen := int(fEnd - offset)
				if vlen == 0 {
					continue
				}
				cid := nameMap[f.Name]
				if cid == 0 {
					key := p.Names[f.Name]
					if key == "_time" || key == "_stream_id" || key == "" {
						nameMap[f.Name] = excludedColID
						offset = fEnd
						continue
					}
					cid = nameToID[key]
					if cid == 0 {
						cid = uint32(len(hot))
						nameToID[key] = cid
						hot = append(hot, hotCol{})
						names = append(names, key)
					}
					nameMap[f.Name] = cid
				} else if cid == excludedColID {
					offset = fEnd
					continue
				}

				val := p.Data[offset:fEnd]
				st := &hot[cid]
				if st.count&colVariedFlag != 0 {
					var entryLen int
					staging, large, entryLen = stageBytes(staging, large, cid, ui-st.last, val)
					st.size += entryLen
					st.last = ui + 1
					st.count++
				} else if st.last == 0 {
					if ui == 0 && vlen <= constMaxLen {
						st.size = len(constCands)
						constCands = append(constCands, constCand{bytes: val})
						st.last = 1
						st.count = 1
					} else {
						var entryLen int
						staging, large, entryLen = stageBytes(staging, large, cid, ui, val)
						st.size = entryLen
						st.last = ui + 1
						st.count = 1 | colVariedFlag
					}
				} else {
					candIdx := uint32(st.size)
					cl := &constCands[candIdx]
					match := ui == st.last && ((cl.fromStr && string(val) == cl.str) || (!cl.fromStr && bytes.Equal(val, cl.bytes)))
					if match {
						st.last = ui + 1
						st.count++
					} else {
						prefixes = append(prefixes, prefixFill{cid: cid, count: st.last, cand: candIdx})
						constLen := len(cl.bytes)
						if cl.fromStr {
							constLen = len(cl.str)
						}
						prefixEntryLen := 1 + uvarintLen32(uint32(constLen)) + constLen
						var entryLen int
						staging, large, entryLen = stageBytes(staging, large, cid, ui-st.last, val)
						st.size = int(st.last)*prefixEntryLen + entryLen
						st.last = ui + 1
						st.count = (st.count + 1) | colVariedFlag
					}
				}
				offset = fEnd
			}
			continue
		}

		for k, v := range source.rows[r.index].Fields {
			if k == "_time" || k == "_stream_id" || v == "" {
				continue
			}
			cid := nameToID[k]
			if cid == 0 {
				cid = uint32(len(hot))
				nameToID[k] = cid
				hot = append(hot, hotCol{})
				names = append(names, k)
			}
			st := &hot[cid]
			if st.count&colVariedFlag != 0 {
				var entryLen int
				staging, large, entryLen = stageString(staging, large, cid, ui-st.last, v)
				st.size += entryLen
				st.last = ui + 1
				st.count++
			} else if st.last == 0 {
				if ui == 0 && len(v) <= constMaxLen {
					st.size = len(constCands)
					constCands = append(constCands, constCand{str: v, fromStr: true})
					st.last = 1
					st.count = 1
				} else {
					var entryLen int
					staging, large, entryLen = stageString(staging, large, cid, ui, v)
					st.size = entryLen
					st.last = ui + 1
					st.count = 1 | colVariedFlag
				}
			} else {
				candIdx := uint32(st.size)
				cl := &constCands[candIdx]
				match := ui == st.last && ((cl.fromStr && v == cl.str) || (!cl.fromStr && v == string(cl.bytes)))
				if match {
					st.last = ui + 1
					st.count++
				} else {
					prefixes = append(prefixes, prefixFill{cid: cid, count: st.last, cand: candIdx})
					constLen := len(cl.bytes)
					if cl.fromStr {
						constLen = len(cl.str)
					}
					prefixEntryLen := 1 + uvarintLen32(uint32(constLen)) + constLen
					var entryLen int
					staging, large, entryLen = stageString(staging, large, cid, ui-st.last, v)
					st.size = int(st.last)*prefixEntryLen + entryLen
					st.last = ui + 1
					st.count = (st.count + 1) | colVariedFlag
				}
			}
		}
	}

	s.hot = hot
	s.names = names
	s.constCands = constCands
	s.prefixes = prefixes
	s.staging = staging
	s.large = large

	// Sum exact arena size across _time and all non-constant columns.
	numCols := len(hot)
	totalBytes := timeBytes
	un := uint32(n)
	for cid := 1; cid < numCols; cid++ {
		st := &hot[cid]
		if st.count&colVariedFlag != 0 {
			totalBytes += st.size
		} else if st.last < un {
			cl := &constCands[st.size]
			constLen := len(cl.bytes)
			if cl.fromStr {
				constLen = len(cl.str)
			}
			entryLen := 1 + uvarintLen32(uint32(constLen)) + constLen
			totalBytes += int(st.last) * entryLen
		}
	}

	arena := s.arena.take(totalBytes)
	builders := make([]colBuilder, numCols)
	cols := make(map[string]*colBuilder, numCols)

	encodeTimeArena(arena, rows)
	builders[0] = colBuilder{
		data:   arena[0:timeBytes:timeBytes],
		varied: true,
	}
	cols["_time"] = &builders[0]

	off := timeBytes
	for cid := 1; cid < numCols; cid++ {
		st := &hot[cid]
		b := &builders[cid]
		b.last = int(st.last)
		if st.count&colVariedFlag != 0 {
			b.count = int(st.count &^ colVariedFlag)
			b.varied = true
			end := off + st.size
			b.data = arena[off:end:end]
			st.size = off
			off = end
		} else if st.last == un {
			b.count = int(st.count)
			b.constant = cloneConst(&constCands[st.size])
		} else {
			b.count = int(st.count)
			cl := &constCands[st.size]
			var end int
			if cl.fromStr {
				end = fillRepeatedString(arena, off, int(st.last), cl.str)
			} else {
				end = fillRepeatedBytes(arena, off, int(st.last), cl.bytes)
			}
			b.data = arena[off:end:end]
			off = end
		}
		cols[names[cid]] = b
	}

	// Materialize any constant prefixes that later transitioned to varied.
	for _, pf := range prefixes {
		cl := &constCands[pf.cand]
		st := &hot[pf.cid]
		if cl.fromStr {
			st.size = fillRepeatedString(arena, st.size, int(pf.count), cl.str)
		} else {
			st.size = fillRepeatedBytes(arena, st.size, int(pf.count), cl.bytes)
		}
	}

	// Pass 2: scatter staged entries sequentially into arena.
	largeIdx := 0
	for p := 0; p < len(staging); {
		var cid, entryLen uint32
		if b0 := staging[p]; b0 < 0x80 {
			cid = uint32(b0)
			p++
		} else {
			cid, p = getUvarint32Slow(staging, p)
		}
		if b1 := staging[p]; b1 < 0x80 {
			entryLen = uint32(b1)
			p++
		} else {
			entryLen, p = getUvarint32Slow(staging, p)
		}
		st := &hot[cid]
		if entryLen != 0 {
			end := p + int(entryLen)
			st.size += copy(arena[st.size:], staging[p:end])
			p = end
		} else {
			le := large[largeIdx]
			largeIdx++
			pos := putUvarint32(arena, st.size, le.skip)
			if le.bytes != nil {
				pos = putUvarint32(arena, pos, uint32(len(le.bytes)))
				pos += copy(arena[pos:], le.bytes)
			} else {
				pos = putUvarint32(arena, pos, uint32(len(le.str)))
				pos += copy(arena[pos:], le.str)
			}
			st.size = pos
		}
	}

	return cols
}
