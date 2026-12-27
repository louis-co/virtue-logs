// Package cluster connects Open VLogs frontends and storage nodes. The
// versioned, explicitly negotiated transport is private to Open VLogs. No
// VictoriaLogs storage files or internal RPC implementations are required.
package cluster

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"unicode/utf8"

	"github.com/golang/snappy"
	"github.com/louis-co/open-vlogs/internal/deletion"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/store"
)

const (
	rpcRoot               = "/internal/rpc/"
	insertStrict          = "insert_strict"
	versionHeader         = "X-Open-VLogs-RPC"
	responseEncoding      = "X-Open-VLogs-Response-Encoding"
	reductionHeader       = "X-Open-VLogs-Reduction"
	countVersion          = "counts-v1"
	hopHeader             = "X-Open-VLogs-Hop"
	wireVersion           = "1"
	mime                  = "application/vnd.open-vlogs.rpc"
	maxHops               = 8
	maxFrame              = 16 << 20
	maxBatch              = 8 << 20
	maxFields             = 2010
	maxRows               = 8192
	maxRPCReaders         = 1024
	maxRequestHeader      = 3 << 20
	msgRequest       byte = 1
	msgRows          byte = 2
	msgEnd           byte = 3
	msgError         byte = 4
	msgLive          byte = 5
	msgHeartbeat     byte = 6
	msgCounts        byte = 7
	msgCountsEnd     byte = 8
	msgDeleteRequest byte = 9
	msgDeleteTask    byte = 10
	msgDeleteEnd     byte = 11
	// Neither a legacy insert handler nor a legacy completion can satisfy
	// a strict write, even if an intermediary rewrites the RPC path.
	msgStrictRequest byte = 12
	msgStrictEnd     byte = 13
	rawFlag          byte = 0x80
)

var table = crc32.MakeTable(crc32.Castagnoli)
var errCorrupt = errors.New("invalid Open VLogs RPC frame")
var errOversized = errors.New("RPC request size limit exceeded")

type uncompressed struct{ io.Writer }

type strictRequest struct {
	Tenant logdata.Tenant
	Rows   int // zero probes the sink and carries no rows frame
}

type request struct {
	deletes *deleteRequest
	Reduce  *search.CountRequest `json:",omitempty"`
	Tenant  logdata.Tenant
	Scan    store.ScanOptions
	Filter  string
	Now     int64
}
type completion struct {
	tasks   []deletion.Task
	Stats   store.ScanStats
	Tenants []logdata.Tenant
	Deleted int64
	Stored  int64
	Error   string
}

func writeRequest(w io.Writer, q *request) error {
	if q.deletes != nil {
		return writeJSON(w, msgDeleteRequest, q.deletes)
	}
	raw, err := json.Marshal(q)
	if err != nil {
		return err
	}
	if len(raw) > maxRequestHeader && q.Reduce != nil {
		// Preserve a valid legacy request close to the transport limit.
		q.Reduce = nil
		return writeJSON(w, msgRequest, q)
	}
	return writeFrame(w, msgRequest, raw)
}

// The nine-byte header describes exactly one independently decompressible
// frame. Validate sizes before allocating. A transport EOF is never success:
// every successful scan must finish with an explicit completion frame.
func writeFrame(w io.Writer, kind byte, b []byte) error {
	if len(b) > maxFrame {
		return errors.New("RPC frame size limit exceeded")
	}
	packed := b
	if _, plain := w.(uncompressed); plain {
		kind |= rawFlag
	} else {
		packed = snappy.Encode(nil, b)
	}
	var header [9]byte
	header[0] = kind
	binary.LittleEndian.PutUint32(header[1:], uint32(len(packed)))
	crc := crc32.Update(0, table, header[:5])
	binary.LittleEndian.PutUint32(header[5:], crc32.Update(crc, table, packed))
	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	_, err := w.Write(packed)
	return err
}
func writeJSON(w io.Writer, kind byte, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return writeFrame(w, kind, data)
}
func readFrame(r io.Reader) (byte, []byte, error) {
	return readBoundedFrame(r, maxFrame)
}

// The decoded limit is separate from the on-wire HTTP size limit. Check
// both before decoding the message into a second allocation.
func readBoundedFrame(r io.Reader, limit int64) (byte, []byte, error) {
	var header [9]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return 0, nil, err
	}
	length := binary.LittleEndian.Uint32(header[1:])
	plain := header[0]&rawFlag != 0
	if length == 0 && (!plain || header[0]&^rawFlag != msgHeartbeat) || length > uint32(snappy.MaxEncodedLen(maxFrame)) {
		return 0, nil, errCorrupt
	}
	if plain && int64(length) > min(maxFrame, limit) {
		return 0, nil, errOversized
	}
	buf := make([]byte, int(length))
	if _, err := io.ReadFull(r, buf); err != nil {
		return 0, nil, err
	}
	crc := crc32.Update(0, table, header[:5])
	if crc32.Update(crc, table, buf) != binary.LittleEndian.Uint32(header[5:]) {
		return 0, nil, errCorrupt
	}
	if plain {
		return header[0] &^ rawFlag, buf, nil
	}
	size, err := snappy.DecodedLen(buf)
	if err != nil || size > maxFrame {
		return 0, nil, errCorrupt
	}
	if int64(size) > limit {
		return 0, nil, errOversized
	}
	raw, err := snappy.Decode(nil, buf)
	if err != nil {
		return 0, nil, errCorrupt
	}
	return header[0], raw, nil
}

// Columns can be projected at the leaf, so the transport preserves absent
// fields and the independent nanosecond timestamp. No JSON double conversion.
func batchSize(rows []logdata.Row) (size, n int) {
	for n < len(rows) && n < maxRows {
		next := rows[n].Size() + 2*len(rows[n].Fields) + 8
		if next > maxBatch-size {
			break
		}
		size += next
		n++
	}
	return size, n
}
func writeRows(w io.Writer, rows []logdata.Row) error {
	for len(rows) > 0 {
		size, n := batchSize(rows)
		if n == 0 {
			return fmt.Errorf("RPC row too large")
		}
		buf := binary.AppendUvarint(make([]byte, 0, size+8), uint64(n))
		for _, row := range rows[:n] {
			buf = binary.LittleEndian.AppendUint64(buf, uint64(row.Time))
			buf = binary.AppendUvarint(buf, uint64(len(row.Fields)))
			for k, v := range row.Fields {
				buf = binary.AppendUvarint(buf, uint64(len(k)))
				buf = append(buf, k...)
				buf = binary.AppendUvarint(buf, uint64(len(v)))
				buf = append(buf, v...)
			}
		}
		if err := writeFrame(w, msgRows, buf); err != nil {
			return err
		}
		rows = rows[n:]
	}
	return nil
}
func decodeRows(b []byte) ([]logdata.Row, error) {
	readInt := func(limit int) int {
		n, w := binary.Uvarint(b)
		if w <= 0 || n > uint64(limit) {
			return -1
		}
		b = b[w:]
		return int(n)
	}
	n := readInt(maxRows)
	if n < 1 || n > len(b)/9 {
		return nil, errCorrupt
	}
	rows := make([]logdata.Row, n)
	for i := range rows {
		if len(b) < 9 {
			return nil, errCorrupt
		}
		rows[i].Time = int64(binary.LittleEndian.Uint64(b))
		b = b[8:]
		nf := readInt(maxFields)
		if nf < 0 || nf > len(b)/3 {
			return nil, errCorrupt
		}
		f := make(map[string]string, nf)
		for range nf {
			k := readInt(128)
			if k < 1 || k > len(b) || !utf8.Valid(b[:k]) {
				return nil, errCorrupt
			}
			name := string(b[:k])
			b = b[k:]
			size := readInt(2 << 20)
			if size < 0 || size > len(b) || !utf8.Valid(b[:size]) {
				return nil, errCorrupt
			}
			if _, found := f[name]; found {
				return nil, errCorrupt
			}
			f[name] = string(b[:size])
			b = b[size:]
		}
		rows[i].Fields = f
		if rows[i].Size() > 2<<20 {
			return nil, errCorrupt
		}
	}
	if len(b) != 0 {
		return nil, errCorrupt
	}
	return rows, nil
}
func validateInsert(t logdata.Tenant, rows []logdata.Row) error {
	for _, row := range rows {
		f := row.Fields
		if f["_msg"] == "" || f["_stream"] == "" || f["_time"] != logdata.FormatTime(row.Time) || f["_stream_id"] != logdata.StreamID(t, f["_stream"]) {
			return errors.New("insert requires normalized events")
		}
		if _, err := logdata.ParseStream(f["_stream"]); err != nil {
			return errors.New("invalid stream labels")
		}
	}
	return nil
}
