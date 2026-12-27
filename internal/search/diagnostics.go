package search

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

func (p *Plan) diagnosticStage(name, args string) (ql.Stage, error) {
	s := ql.Stage{Name: name, Apply: discard, ChangesOrder: true, DropsTime: true}
	if name == "blocks_count" {
		key := "blocks_count"
		if args != "" {
			words, err := pipeArgs(args)
			if err != nil {
				return s, err
			}
			key, err = popAlias(&words)
			if err != nil || len(words) > 0 {
				return s, errors.New("expected blocks_count [as alias]")
			}
		}
		s.Columns = []string{key}
		var batches int
		s.Apply = func(rows []ql.Row) ([]ql.Row, error) {
			if len(rows) > 0 {
				batches++
			}
			return nil, nil
		}
		s.Finish = func() ([]ql.Row, error) {
			if batches == 0 {
				return nil, nil
			}
			return []ql.Row{{Fields: map[string]string{key: strconv.Itoa(batches)}}}, nil
		}
		return s, nil
	}
	if args != "" {
		return s, fmt.Errorf("%s takes no arguments", name)
	}
	if name == "block_stats" {
		return p.blockStats(s)
	}
	s.Columns = []string{"BytesReadColumnsHeaders", "BytesReadColumnsHeaderIndexes", "BytesReadBloomFilters", "BytesReadValues", "BytesReadTimestamps", "BytesReadBlockHeaders", "BytesReadTotal", "BlocksProcessed", "RowsProcessed", "RowsFound", "ValuesRead", "TimestampsRead", "BytesProcessedUncompressedValues", "QueryDurationNsecs", "BlocksSkipped"}
	s.Finish = func() ([]ql.Row, error) {
		stats := p.Stats
		u := func(v uint64) string { return strconv.FormatUint(v, 10) }
		// Header indexes and bloom filters are already memory resident
		// when scanning these parts. Their cost is not per-query file I/O.
		timestamps := min(stats.TimestampBytes, stats.BytesRead)
		count := uint64(0)
		if timestamps > 0 {
			count = min(stats.RowsRead, stats.ValuesRead)
		}
		return []ql.Row{{Fields: map[string]string{
			"BytesReadColumnsHeaders": "0", "BytesReadColumnsHeaderIndexes": "0", "BytesReadBloomFilters": "0", "BytesReadBlockHeaders": "0",
			"BytesReadValues": u(stats.BytesRead - timestamps), "BytesReadTimestamps": u(timestamps), "BytesReadTotal": u(stats.BytesRead),
			"BlocksProcessed": u(stats.BlocksRead), "BlocksSkipped": u(stats.BlocksSkipped),
			"RowsProcessed": u(stats.RowsRead), "RowsFound": u(uint64(p.Found)),
			"ValuesRead": u(stats.ValuesRead - count), "TimestampsRead": u(count),
			"BytesProcessedUncompressedValues": u(stats.RawBytes), "QueryDurationNsecs": strconv.FormatInt(time.Since(p.started).Nanoseconds(), 10),
		}}}, nil
	}
	return s, nil
}

func blockDiagnostic(c store.ColumnStats) ql.Row {
	return ql.Row{Fields: map[string]string{
		"field": c.Name, "type": c.Kind, "rows": strconv.Itoa(c.Rows),
		"values_bytes": strconv.Itoa(c.Bytes), "bloom_bytes": strconv.Itoa(c.FilterBytes),
		"dict_items": strconv.Itoa(c.DictItems), "dict_bytes": strconv.Itoa(c.DictBytes),
		"_stream": c.Stream, "part_path": c.Part,
	}}
}

func (p *Plan) blockStats(s ql.Stage) (ql.Stage, error) {
	// A physical profile can expose hidden field names or unselected
	// streams. No physical details are requested for restricted queries.
	if len(p.Request.Hidden)+len(p.Request.Policy)+len(p.Request.Extra)+len(p.Request.ExtraStream) > 0 {
		return s, errors.New("block_stats unavailable on a restricted query")
	}
	s.Columns = []string{"field", "type", "values_bytes", "bloom_bytes", "dict_items", "dict_bytes", "rows", "_stream", "part_path"}
	if len(p.stages) > 0 {
		s.Apply = p.profileBatch
		return s, nil
	}
	matched := false
	s.Apply = func(rows []ql.Row) ([]ql.Row, error) {
		matched = matched || len(rows) > 0
		return nil, nil
	}
	s.Drain = func(emit func([]ql.Row) error) error {
		if !matched {
			return nil
		}
		cols := p.Stats.Columns
		pageSize := int(min(p.env.MaxBytes/1024, 256))
		if pageSize < 1 {
			return ErrMemory
		}
		for page := range slices.Chunk(cols, pageSize) {
			if err := p.env.Context.Err(); err != nil {
				return err
			}
			out := make([]ql.Row, len(page))
			var used int64
			for i, c := range page {
				out[i] = blockDiagnostic(c)
				used += estimate(out[i])
				if used > p.env.MaxBytes {
					return ErrMemory
				}
			}
			if err := emit(out); err != nil {
				return err
			}
			if p.stop {
				break
			}
		}
		return nil
	}
	return s, nil
}

// Enable physical details only after endpoints such as /hits have discarded
// unused stages. A later block_stats profiles transformed rows instead.
func (p *Plan) enableBlockDetails() {
	p.Scan.Details = true
	var retained int64
	p.Stats.LimitDetails(func(bytes int64) error {
		return p.reserve(&retained, bytes)
	})
}

// A transformed batch no longer has a one-to-one correspondence with
// on-disk columns. Report its actual visible fields and memory-backed
// representation without borrowing unrelated physical metadata.
func (p *Plan) profileBatch(rows []ql.Row) ([]ql.Row, error) {
	if len(rows) == 0 {
		return nil, nil
	}
	type observed struct {
		first  string
		count  int
		varied bool
	}
	seen := map[string]observed{}
	label := rows[0].Fields["_stream"]
	mixed := false
	for _, r := range rows {
		if r.Fields["_stream"] != label {
			mixed = true
		}
		for k, v := range r.Fields {
			a, ok := seen[k]
			if !ok {
				if int64(len(seen)+1) > p.env.MaxBytes/256 {
					return nil, ErrMemory
				}
				a.first = v
			}
			a.count++
			a.varied = a.varied || a.first != v
			seen[k] = a
		}
	}
	if mixed {
		label = ""
	} else if label == "" {
		label = "{}"
	}
	out := make([]ql.Row, 0, len(seen))
	var used int64
	for _, name := range slices.Sorted(maps.Keys(seen)) {
		a := seen[name]
		c := store.ColumnStats{Name: name, Part: "inmemory", Kind: "inmemory", Rows: len(rows), Stream: label}
		if !a.varied && a.count == len(rows) {
			c.Kind, c.Bytes = "const", len(a.first)
		}
		row := blockDiagnostic(c)
		used += estimate(row)
		if used > p.env.MaxBytes {
			return nil, ErrMemory
		}
		out = append(out, row)
	}
	return out, nil
}
