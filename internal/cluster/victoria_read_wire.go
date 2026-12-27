package cluster

import (
	"context"
	"encoding/binary"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/klauspost/compress/zstd"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
)

type vlScan func(context.Context, logdata.Tenant, store.ScanOptions, func([]logdata.Row) error) error

// Finish the scan and build the entire response before committing HTTP 200.
// An error after a successful batch must still fail the frontend request.
func (q *vlRead) run(ctx context.Context, scan vlScan) ([]byte, error) {
	started := time.Now()
	var stats store.ScanStats
	opts := store.ScanOptions{Start: q.filter.Start, End: q.filter.End, Stats: &stats}
	var rows []logdata.Row
	hits := make(map[string]uint64)
	schemas := make(map[string]map[string]string)
	var count, size, fields, found int
	err := scan(ctx, q.tenant, opts, func(batch []logdata.Row) error {
		for _, row := range batch {
			if err := ctx.Err(); err != nil {
				return err
			}
			count++
			fields += len(row.Fields)
			size += row.Size()
			if count > vlReadRows || fields > vlReadFields || size > vlReadBytes {
				return errVLReadLimit
			}
			f := row.Fields
			if f["_time"] != logdata.FormatTime(row.Time) || f["_msg"] == "" || f["_stream_id"] != logdata.StreamID(q.tenant, f["_stream"]) {
				return errVLReadData
			}
			for k, v := range f {
				if k == "" || v == "" || !utf8.ValidString(k) || !utf8.ValidString(v) {
					return errVLReadData
				}
			}
			labels, err := logdata.ParseStream(f["_stream"])
			if err != nil {
				return errVLReadData
			}
			for k, v := range labels {
				if v == "" || f[k] != v {
					return errVLReadData
				}
			}
			// The released storage counts field names by block, even where a
			// particular row lacks a value. We have no matching physical blocks.
			if q.op == "field_names" {
				schema := schemas[f["_stream"]]
				if schema == nil {
					schemas[f["_stream"]] = f
				} else if !maps.EqualFunc(schema, f, func(string, string) bool { return true }) {
					return errVLReadData
				}
			}
			if !q.filter.Match(row) {
				continue
			}
			found++
			switch q.op {
			case "query":
				rows = append(rows, row)
			case "field_values":
				hits[f[q.field]]++
			case "field_names":
				for k := range f {
					hits[k]++
				}
			case "stream_field_values":
				if v, ok := labels[q.field]; ok {
					hits[v]++
				}
			case "stream_field_names":
				for k := range labels {
					hits[k]++
				}
			case "streams":
				hits[f["_stream"]]++
			case "stream_ids":
				hits[f["_stream_id"]]++
			default:
				return errVLReadQuery
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if stats.Partial {
		return nil, errVLReadData
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	summary := vlSummary(stats, found, time.Since(started))
	if q.op != "query" {
		for key := range hits {
			if !strings.Contains(key, q.contains) {
				delete(hits, key)
			}
		}
		// The release can truncate metadata and return zero hits. Only
		// serve positive limits when no truncation is necessary.
		if q.metadataLimit > 0 && len(hits) >= q.metadataLimit {
			return nil, errVLReadLimit
		}
		data := binary.BigEndian.AppendUint64(nil, uint64(len(hits)))
		for _, key := range slices.Sorted(maps.Keys(hits)) {
			data = vlString(data, key)
			data = binary.BigEndian.AppendUint64(data, hits[key])
		}
		data = append(data, summary...)
		if len(data) > vlReadBytes {
			return nil, errVLReadLimit
		}
		data = q.encode(data)
		if len(data) > vlReadBytes {
			return nil, errVLReadLimit
		}
		return data, nil
	}

	// A query frame contains tagged blocks. Use one constant-column block
	// per row so sparse rows need no union schema or invented empty values.
	var data, frame []byte
	rawSize := len(summary) + 1
	finishBlock := func() error {
		if rawSize+len(frame) > vlReadBytes {
			return errVLReadLimit
		}
		if len(frame) >= 256<<10 {
			data = q.frame(data, frame)
			rawSize += len(frame)
			frame = frame[:0]
			if len(data) > vlReadBytes {
				return errVLReadLimit
			}
		}
		return ctx.Err()
	}
	if q.stats != nil {
		if err := q.stats.write(ctx, rows, &frame, finishBlock); err != nil {
			return nil, err
		}
	} else if q.rows != nil {
		if err := q.rows.write(ctx, rows, q.fields, &frame, finishBlock); err != nil {
			return nil, err
		}
	} else {
		for _, row := range rows {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			frame = vlRowBlock(frame, row, q.fields, 0)
			if err := finishBlock(); err != nil {
				return nil, err
			}
		}
	}
	if len(frame) > 0 {
		data = q.frame(data, frame)
	}
	data = q.frame(data, append([]byte{1}, summary...))
	if len(data) > vlReadBytes {
		return nil, errVLReadLimit
	}
	return data, nil
}

var vlReadEncoder, _ = zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(zstd.SpeedFastest))

func (q *vlRead) encode(data []byte) []byte {
	if q.plain {
		return data
	}
	return vlReadEncoder.EncodeAll(data, nil)
}

func (q *vlRead) frame(dst, data []byte) []byte {
	payload := q.encode(data)
	dst = binary.BigEndian.AppendUint64(dst, uint64(len(payload)))
	return append(dst, payload...)
}

func vlString(dst []byte, v string) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(v)))
	return append(dst, v...)
}

func vlConstant(dst []byte, key, value string) []byte {
	dst = vlString(dst, key)
	dst = append(dst, 0)
	return vlString(dst, value)
}

// One statistics row closes a v5 response. Completeness 3 denotes a
// successful complete scan. All 15 keys are mandatory. Physical
// counters without a local equivalent are zero.
func vlSummary(s store.ScanStats, found int, elapsed time.Duration) []byte {
	counters := []struct {
		name  string
		value uint64
	}{
		{"BytesReadColumnsHeaders", 0},
		{"BytesReadColumnsHeaderIndexes", 0},
		{"BytesReadBloomFilters", 0},
		{"BytesReadValues", 0},
		{"BytesReadTimestamps", s.TimestampBytes},
		{"BytesReadBlockHeaders", 0},
		{"BytesReadTotal", s.BytesRead},
		{"BlocksProcessed", s.BlocksRead},
		{"RowsProcessed", s.RowsRead},
		{"RowsFound", uint64(found)},
		{"ValuesRead", s.ValuesRead},
		{"TimestampsRead", 0},
		{"BytesProcessedUncompressedValues", s.RawBytes},
		{"QueryDurationNsecs", uint64(elapsed)},
		{"QueryCompleteness", 3},
	}
	data := binary.AppendUvarint([]byte{1}, uint64(len(counters)))
	for _, c := range counters {
		data = vlConstant(data, c.name, strconv.FormatUint(c.value, 10))
	}
	return data
}
