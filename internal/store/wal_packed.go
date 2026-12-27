package store

import (
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"time"

	"github.com/klauspost/compress/s2"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

const (
	walPackedMagic      = "OWL3"
	walPackedBodyHeader = 5 // 1B flags + 4B ctrlStoredLen
	walPackedMaxLayouts = 254
	walPackedOpRepeat   = 0xFE
	walPackedOpLiteral  = 0xFF
	walPackedMaxRows    = 4096
	walPackedMaxNames   = 65535
	walPackedMaxData    = 6 << 20
	walPackedMaxFields  = walPackedMaxData / 5
	walPackedMaxRowSize = 2 << 20
	walPackedMaxRowFlds = 2004

	walCodecRaw = 0
	walCodecS2  = 1
)

type walLayoutEntry struct {
	hash       uint64
	start, end uint32
}

type walLayoutInfo struct {
	start, end, fixedSize uint32
}

func hashPackedLayout(fields []logdata.PackedField) uint64 {
	var h uint64 = 14695981039346656037
	for _, f := range fields {
		h ^= uint64(f.Name) + 1
		h *= 1099511628211
	}
	if h == 0 {
		h = 1
	}
	return h
}

func samePackedLayout(a, b []logdata.PackedField) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name {
			return false
		}
	}
	return true
}

func encodeWALStream(dst, src []byte) (byte, []byte) {
	if len(src) >= 64 {
		if enc := s2.Encode(dst, src); len(enc) < len(src) {
			return walCodecS2, enc
		}
	}
	copy(dst, src)
	return walCodecRaw, dst[:len(src)]
}

func decodeWALStream(src []byte, codec byte, minLen, maxLen int, owned bool) ([]byte, error) {
	if codec == walCodecRaw {
		if len(src) < minLen || len(src) > maxLen {
			return nil, errors.New("invalid frame size")
		}
		if !owned {
			return src, nil
		}
		out := make([]byte, len(src))
		copy(out, src)
		return out, nil
	}
	decLen, err := s2.DecodedLen(src)
	if err != nil || decLen < minLen || decLen > maxLen {
		return nil, errors.New("invalid frame size")
	}
	out := make([]byte, decLen)
	out, err = s2.Decode(out, src)
	if err != nil || len(out) != decLen {
		return nil, errors.New("corrupt WAL packed stream")
	}
	return out, nil
}

// marshalPacked encodes a packed batch into a complete OWL3 WAL frame with the
// same 16-byte walHeader + 8-byte placeholder sequence layout as marshal.
// Returns (nil, nil) to opt out for non-packed, empty, or oversized batches.
func (w *walBuffer) marshalPacked(b batch) ([]byte, error) {
	p := b.packed
	if p == nil || len(b.rows) > 0 || len(p.Rows) == 0 {
		return nil, nil
	}
	numRows, numNames, numFields, dataLen := len(p.Rows), len(p.Names), len(p.Fields), len(p.Data)
	if numRows > walPackedMaxRows || numNames < 2 || numNames > walPackedMaxNames ||
		dataLen > walPackedMaxData || numFields > walPackedMaxFields || numFields < 2*numRows {
		return nil, nil
	}

	est := 32 + numNames*16 + numRows*5 + numFields + numFields/8
	if cap(w.raw) < est {
		w.raw = make([]byte, 0, min(est, walMaxRaw))
	}
	ctrl := w.raw[:0]

	// 1. Batch header.
	ctrl = binary.LittleEndian.AppendUint32(ctrl, b.tenant.Account)
	ctrl = binary.LittleEndian.AppendUint32(ctrl, b.tenant.Project)
	ctrl = binary.AppendUvarint(ctrl, uint64(numRows))
	ctrl = binary.AppendUvarint(ctrl, uint64(numNames))
	ctrl = binary.AppendUvarint(ctrl, uint64(numFields))
	ctrl = binary.AppendUvarint(ctrl, uint64(dataLen))

	// 2. Name dictionary (captured once).
	for _, name := range p.Names {
		if len(name) == 0 || len(name) > 128 {
			return nil, errInvalidPacked
		}
		ctrl = append(ctrl, byte(len(name)))
		ctrl = append(ctrl, name...)
	}

	// 3. Delta-zigzag timestamps.
	prevTS := p.Rows[0].Time
	ctrl = binary.LittleEndian.AppendUint64(ctrl, uint64(prevTS))
	for i := 1; i < numRows; i++ {
		d := p.Rows[i].Time - prevTS
		prevTS = p.Rows[i].Time
		ctrl = binary.AppendUvarint(ctrl, (uint64(d)<<1)^uint64(d>>63))
	}

	// 4. Row layouts with previous-row RLE and 254-entry layout cache.
	var slots [512]uint8
	var entries [walPackedMaxLayouts]walLayoutEntry
	nextID, prevID, repeatRun := 0, -1, 0
	tableSeeded, shortNames := false, numNames <= 256
	var start, prevStart, prevEnd uint32

	flushRepeat := func() {
		if repeatRun == 0 {
			return
		}
		if repeatRun == 1 && prevID >= 0 {
			ctrl = append(ctrl, byte(prevID))
		} else {
			ctrl = append(ctrl, walPackedOpRepeat)
			ctrl = binary.AppendUvarint(ctrl, uint64(repeatRun-1))
		}
		repeatRun = 0
	}
	emitLiteral := func(span []logdata.PackedField) error {
		ctrl = append(ctrl, walPackedOpLiteral)
		ctrl = binary.AppendUvarint(ctrl, uint64(len(span)))
		for _, f := range span {
			if f.Name >= uint32(numNames) {
				return errInvalidPacked
			}
			if shortNames {
				ctrl = append(ctrl, byte(f.Name))
			} else {
				ctrl = binary.AppendUvarint(ctrl, uint64(f.Name))
			}
		}
		return nil
	}

	for i, r := range p.Rows {
		end := r.End
		if end < start || end > uint32(numFields) || end-start < 2 || end-start > walPackedMaxRowFlds {
			return nil, errInvalidPacked
		}
		span := p.Fields[start:end]
		if i == 0 {
			if err := emitLiteral(span); err != nil {
				return nil, err
			}
			nextID, prevID, prevStart, prevEnd, start = 1, 0, start, end, end
			continue
		}
		if samePackedLayout(span, p.Fields[prevStart:prevEnd]) {
			repeatRun++
			start = end
			continue
		}
		flushRepeat()
		if !tableSeeded {
			h0 := hashPackedLayout(p.Fields[0:p.Rows[0].End])
			entries[0] = walLayoutEntry{hash: h0, start: 0, end: p.Rows[0].End}
			slots[h0&uint64(len(slots)-1)] = 1
			tableSeeded = true
		}
		h := hashPackedLayout(span)
		slotIdx := int(h & uint64(len(slots)-1))
		found, empty := -1, -1
		for range len(slots) {
			v := slots[slotIdx]
			if v == 0 {
				empty = slotIdx
				break
			}
			if e := &entries[v-1]; e.hash == h && samePackedLayout(span, p.Fields[e.start:e.end]) {
				found = int(v - 1)
				break
			}
			slotIdx = (slotIdx + 1) & (len(slots) - 1)
		}
		if found >= 0 {
			ctrl = append(ctrl, byte(found))
			prevID = found
		} else {
			if err := emitLiteral(span); err != nil {
				return nil, err
			}
			if nextID < walPackedMaxLayouts {
				entries[nextID] = walLayoutEntry{hash: h, start: start, end: end}
				if empty >= 0 {
					slots[empty] = uint8(nextID + 1)
				}
				prevID = nextID
				nextID++
			} else {
				prevID = -1
			}
		}
		prevStart, prevEnd, start = start, end, end
	}
	flushRepeat()
	if int(start) != numFields {
		return nil, errInvalidPacked
	}

	// 5. Value lengths (vlen-1 as uvarint; values are strictly non-empty).
	var dataOff uint32
	for _, f := range p.Fields {
		if f.End > uint32(dataLen) || f.End <= dataOff {
			return nil, errInvalidPacked
		}
		if v := f.End - dataOff - 1; v < 0x80 {
			ctrl = append(ctrl, byte(v))
		} else {
			ctrl = binary.AppendUvarint(ctrl, uint64(v))
		}
		dataOff = f.End
	}
	if int(dataOff) != dataLen {
		return nil, errInvalidPacked
	}
	if len(ctrl)+dataLen > walMaxRaw {
		return nil, nil
	}
	w.raw = ctrl

	// Compress control stream and p.Data directly into w.frame without copying p.Data into w.raw.
	const prefix = walHeader + 8
	const bodyStart = prefix + walPackedBodyHeader
	ctrlMax, dataMax := s2.MaxEncodedLen(len(ctrl)), s2.MaxEncodedLen(dataLen)
	if ctrlMax < len(ctrl) || dataMax < dataLen {
		return nil, nil
	}
	needCap := bodyStart + ctrlMax + dataMax
	if cap(w.frame) < needCap {
		w.frame = make([]byte, needCap)
	}
	frame := w.frame[:needCap]
	ctrlCodec, ctrlStored := encodeWALStream(frame[bodyStart:bodyStart+ctrlMax], ctrl)
	dataStart := bodyStart + len(ctrlStored)
	dataCodec, dataStored := encodeWALStream(frame[dataStart:dataStart+dataMax], p.Data)

	payloadLen := 8 + walPackedBodyHeader + len(ctrlStored) + len(dataStored)
	if payloadLen > walMaxPacked {
		return nil, nil
	}
	frame = frame[:walHeader+payloadLen]
	copy(frame, walPackedMagic)
	binary.LittleEndian.PutUint32(frame[4:8], uint32(payloadLen))
	clear(frame[8:prefix])
	frame[prefix] = ctrlCodec | (dataCodec << 2)
	binary.LittleEndian.PutUint32(frame[prefix+1:bodyStart], uint32(len(ctrlStored)))
	return frame, nil
}

// unmarshalPacked decodes an OWL3 payload (starting at the 8-byte sequence
// number, analogous to unmarshalBatch) back into a validated packed batch.
func unmarshalPacked(packed []byte, day string) (batch, uint64, error) {
	if len(packed) < 8+walPackedBodyHeader {
		return batch{}, 0, io.ErrUnexpectedEOF
	}
	if len(packed) > walMaxPacked {
		return batch{}, 0, errors.New("invalid frame size")
	}
	seq := binary.LittleEndian.Uint64(packed)
	if seq == 0 {
		return batch{}, 0, errors.New("invalid zero sequence")
	}
	dayStart, dayEnd, fastDay, err := parseWALDayBounds(day)
	if err != nil {
		return batch{}, 0, errors.New("misplaced WAL record")
	}

	body := packed[8:]
	flags := body[0]
	ctrlCodec, dataCodec := flags&0x03, (flags>>2)&0x03
	if flags&^0x0F != 0 || ctrlCodec > walCodecS2 || dataCodec > walCodecS2 {
		return batch{}, 0, errors.New("unsupported WAL packed flags")
	}
	ctrlStoredLen := binary.LittleEndian.Uint32(body[1:5])
	rest := body[walPackedBodyHeader:]
	if uint64(ctrlStoredLen) > uint64(len(rest)) {
		return batch{}, 0, io.ErrUnexpectedEOF
	}
	ctrl, err := decodeWALStream(rest[:ctrlStoredLen], ctrlCodec, 12, walMaxRaw, false)
	if err != nil {
		return batch{}, 0, err
	}
	dataStored := rest[ctrlStoredLen:]

	// 1. Batch header.
	tenant := logdata.Tenant{
		Account: binary.LittleEndian.Uint32(ctrl[0:4]),
		Project: binary.LittleEndian.Uint32(ctrl[4:8]),
	}
	pos := 8
	readUvarint := func() (uint64, bool) {
		u, n := binary.Uvarint(ctrl[pos:])
		if n <= 0 {
			return 0, false
		}
		pos += n
		return u, true
	}
	numRowsU, ok1 := readUvarint()
	numNamesU, ok2 := readUvarint()
	numFieldsU, ok3 := readUvarint()
	dataLenU, ok4 := readUvarint()
	if !ok1 || numRowsU < 1 || numRowsU > walPackedMaxRows {
		return batch{}, 0, errors.New("invalid transaction length")
	}
	if !ok2 || numNamesU < 2 || numNamesU > walPackedMaxNames ||
		!ok3 || numFieldsU < 2*numRowsU || numFieldsU > walPackedMaxRowFlds*numRowsU || numFieldsU > walPackedMaxFields ||
		!ok4 || dataLenU < numFieldsU || dataLenU > walPackedMaxData {
		return batch{}, 0, errInvalidPacked
	}
	numRows, numNames, numFields, dataLen := int(numRowsU), int(numNamesU), int(numFieldsU), int(dataLenU)
	if len(ctrl)+dataLen > walMaxRaw {
		return batch{}, 0, errors.New("invalid frame size")
	}
	if numNames*2+8+(numRows-1)+numFields > len(ctrl)-pos {
		return batch{}, 0, io.ErrUnexpectedEOF
	}

	// 2. Decode & validate name dictionary in a single contiguous string allocation.
	nameStart, nameBytes := pos, 0
	for range numNames {
		if pos >= len(ctrl) {
			return batch{}, 0, io.ErrUnexpectedEOF
		}
		l := int(ctrl[pos])
		pos++
		if l == 0 || l > 128 || l > len(ctrl)-pos {
			return batch{}, 0, errors.New("invalid field key")
		}
		nameBytes += l
		pos += l
	}
	var nameBuf strings.Builder
	nameBuf.Grow(nameBytes)
	for i, scan := 0, nameStart; i < numNames; i++ {
		l := int(ctrl[scan])
		nameBuf.Write(ctrl[scan+1 : scan+1+l])
		scan += 1 + l
	}
	allNames := nameBuf.String()
	names := make([]string, numNames)
	seenNames := make(map[string]struct{}, numNames)
	msgIdx, streamIdx := -1, -1
	for i, scan, strOff := 0, nameStart, 0; i < numNames; i++ {
		l := int(ctrl[scan])
		scan += 1 + l
		name := allNames[strOff : strOff+l]
		strOff += l
		if name == "_time" || name == "_stream_id" {
			return batch{}, 0, errInvalidPacked
		}
		if _, dup := seenNames[name]; dup {
			return batch{}, 0, errInvalidPacked
		}
		seenNames[name] = struct{}{}
		names[i] = name
		if name == "_msg" {
			msgIdx = i
		} else if name == "_stream" {
			streamIdx = i
		}
	}
	if msgIdx < 0 || streamIdx < 0 {
		return batch{}, 0, errors.New("incomplete record")
	}

	// 3. Decode & validate timestamps against UTC day.
	p := &logdata.PackedRows{
		Names:  names,
		Rows:   make([]logdata.PackedRow, numRows),
		Fields: make([]logdata.PackedField, numFields),
	}
	b := batch{tenant: tenant, packed: p}
	if len(ctrl)-pos < 8 {
		return batch{}, 0, io.ErrUnexpectedEOF
	}
	ts := int64(binary.LittleEndian.Uint64(ctrl[pos : pos+8]))
	pos += 8
	for i := range numRows {
		if i > 0 {
			zz, ok := readUvarint()
			if !ok {
				return batch{}, 0, io.ErrUnexpectedEOF
			}
			ts += int64((zz >> 1) ^ -(zz & 1))
		}
		if (fastDay && (ts < dayStart || ts >= dayEnd)) || (!fastDay && time.Unix(0, ts).UTC().Format("20060102") != day) {
			return batch{}, 0, errors.New("misplaced WAL record")
		}
		p.Rows[i].Time = ts
		b.extend(i, ts)
	}

	// 4. Decode & validate row layouts.
	var seenStack [256]uint16
	seen := seenStack[:0]
	if numNames <= len(seenStack) {
		seen = seenStack[:numNames]
	} else {
		seen = make([]uint16, numNames)
	}
	var layoutsBuf [32]walLayoutInfo
	layouts := layoutsBuf[:0]
	var prevLayout walLayoutInfo
	shortNames := numNames <= 256
	var fieldPos uint32

	for row := 0; row < numRows; {
		if pos >= len(ctrl) {
			return batch{}, 0, io.ErrUnexpectedEOF
		}
		op := ctrl[pos]
		pos++
		switch op {
		case walPackedOpLiteral:
			mU, ok := readUvarint()
			if !ok || mU < 2 || mU > walPackedMaxRowFlds || int(fieldPos)+int(mU) > numFields {
				return batch{}, 0, errInvalidPacked
			}
			m, tag := uint32(mU), uint16(row+1)
			var fixedSize uint32
			if shortNames && int(m) > len(ctrl)-pos {
				return batch{}, 0, io.ErrUnexpectedEOF
			}
			for j := range m {
				var id uint32
				if shortNames {
					id = uint32(ctrl[pos])
					pos++
					if int(id) >= numNames {
						return batch{}, 0, errInvalidPacked
					}
				} else {
					idU, ok := readUvarint()
					if !ok || idU >= uint64(numNames) {
						return batch{}, 0, errInvalidPacked
					}
					id = uint32(idU)
				}
				if seen[id] == tag {
					return batch{}, 0, errInvalidPacked
				}
				seen[id] = tag
				p.Fields[fieldPos+j].Name = id
				fixedSize += uint32(len(names[id])) + 4
			}
			if seen[msgIdx] != tag || seen[streamIdx] != tag {
				return batch{}, 0, errors.New("incomplete record")
			}
			prevLayout = walLayoutInfo{start: fieldPos, end: fieldPos + m, fixedSize: fixedSize}
			if len(layouts) < walPackedMaxLayouts {
				layouts = append(layouts, prevLayout)
			}
			fieldPos += m
			p.Rows[row].End, p.Rows[row].Size = fieldPos, fixedSize
			row++

		case walPackedOpRepeat:
			u, ok := readUvarint()
			if !ok || row == 0 || u >= uint64(numRows-row) {
				return batch{}, 0, errInvalidPacked
			}
			run, m := int(u)+1, prevLayout.end-prevLayout.start
			if uint64(run)*uint64(m) > uint64(numFields)-uint64(fieldPos) {
				return batch{}, 0, errInvalidPacked
			}
			src := p.Fields[prevLayout.start:prevLayout.end]
			for range run {
				copy(p.Fields[fieldPos:fieldPos+m], src)
				fieldPos += m
				p.Rows[row].End, p.Rows[row].Size = fieldPos, prevLayout.fixedSize
				row++
			}

		default:
			if int(op) >= len(layouts) {
				return batch{}, 0, errInvalidPacked
			}
			l := layouts[op]
			m := l.end - l.start
			if int(fieldPos)+int(m) > numFields {
				return batch{}, 0, errInvalidPacked
			}
			copy(p.Fields[fieldPos:fieldPos+m], p.Fields[l.start:l.end])
			fieldPos += m
			p.Rows[row].End, p.Rows[row].Size = fieldPos, l.fixedSize
			prevLayout = l
			row++
		}
	}
	if int(fieldPos) != numFields {
		return batch{}, 0, errInvalidPacked
	}

	// 5. Decode value lengths and compute exact per-row and batch byte accounting.
	const baseFixed = 8 + len("_time") + len("_stream_id") + 8 + logdata.StreamIDLen
	var fStart, dataOff uint32
	totalSize := 0
	for i := range p.Rows {
		r := &p.Rows[i]
		fEnd, rowStartOff := r.End, dataOff
		for j := fStart; j < fEnd; j++ {
			if pos >= len(ctrl) {
				return batch{}, 0, io.ErrUnexpectedEOF
			}
			var vlen uint32
			if v := ctrl[pos]; v < 0x80 {
				vlen = uint32(v) + 1
				pos++
			} else {
				u, n := binary.Uvarint(ctrl[pos:])
				if n <= 0 || u >= uint64(dataLen-int(dataOff)) {
					return batch{}, 0, errInvalidPacked
				}
				vlen = uint32(u) + 1
				pos += n
			}
			if int(vlen) > dataLen-int(dataOff) {
				return batch{}, 0, errInvalidPacked
			}
			dataOff += vlen
			p.Fields[j].End = dataOff
		}
		rowSize := baseFixed + logdata.FormatTimeLen(r.Time) + int(r.Size) + int(dataOff-rowStartOff)
		totalSize += rowSize
		if rowSize > walPackedMaxRowSize || totalSize > walPackedMaxData {
			return batch{}, 0, errInvalidPacked
		}
		r.Size = uint32(rowSize)
		fStart = fEnd
	}
	if int(dataOff) != dataLen || pos != len(ctrl) {
		return batch{}, 0, errors.New("unused bytes in transaction")
	}

	// 6. Decode value data directly into an owned slice after control validation succeeds.
	if p.Data, err = decodeWALStream(dataStored, dataCodec, dataLen, dataLen, true); err != nil {
		return batch{}, 0, err
	}
	b.size = totalSize
	return b, seq, nil
}

func parseWALDayBounds(day string) (start, end int64, fast bool, err error) {
	if len(day) != 8 {
		return 0, 0, false, errors.New("invalid partition day")
	}
	t, err := time.Parse("20060102", day)
	if err != nil || t.Format("20060102") != day {
		return 0, 0, false, errors.New("invalid partition day")
	}
	if y := t.Year(); y > 1677 && y < 2262 {
		return t.UnixNano(), t.Add(dayLength).UnixNano(), true, nil
	}
	return 0, 0, false, nil
}
