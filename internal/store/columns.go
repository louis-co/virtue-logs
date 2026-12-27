package store

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// ColumnBlock lazily decodes a pinned immutable block or a pending WAL batch.
// A view is valid only within the ScanBlocks callback. Read fields before
// requesting rows, so rare matches can avoid materializing unrelated data.
type ColumnBlock struct {
	ctx    context.Context
	db     *DB
	file   *lazyPart
	block  *block
	hot    []logdata.Row
	packed *logdata.PackedRows
	hotID  uint64
	stats  *ScanStats
	loaded *loadedColumns
	times  []int64
}

type loadedColumns struct {
	n    int
	name [2]string
	v    [2]Vector
	more map[string]Vector
}

func (b *ColumnBlock) Bounds() (int64, int64) { return b.block.First, b.block.Last }
func (b *ColumnBlock) Ordered() bool          { return b.hot == nil && b.packed == nil }

func (b *ColumnBlock) read(c column) (*columnData, error) {
	if c.codec == indexStream {
		return b.identities(c)
	}
	return b.readView(c, false)
}

func (b *ColumnBlock) readView(c column, shape bool) (*columnData, error) {
	if err := b.ctx.Err(); err != nil {
		return nil, err
	}
	if b.stats != nil {
		b.stats.ValuesRead += uint64(b.block.Rows)
		b.stats.RawBytes += uint64(c.Raw)
	}
	k := cacheKey{part: b.file.part.generation(), offset: c.Offset, shape: shape}
	// A grouping pass often precedes a filter over the same labels. Keep
	// small dictionaries within the same LRU and mask accounting budget.
	small := b.db.opts.CacheSmallDictionaries && c.DictItems > 0 && c.DictItems < maxMaskedCodes && c.Raw <= 16<<10
	return b.db.cache.loadColumn(k, small, func() (*columnData, error) {
		raw, err := readColumn(b.file, c, b.stats)
		if err != nil {
			return nil, err
		}
		if c.Name == "_time" {
			if b.stats != nil {
				b.stats.TimestampBytes += uint64(c.Packed)
			}
			ns, err := decodeTimes(raw, b.block)
			if err != nil {
				return nil, err
			}
			return &columnData{times: ns, size: int64(8 * len(ns))}, nil
		}
		switch c.codec {
		case indexMapped:
			src, err := b.block.dictionarySource(c)
			if err != nil {
				return nil, err
			}
			parent, err := b.Column(src.Name)
			if err != nil {
				return nil, err
			}
			return decodeMappedDictionary(raw, c, b.block.Rows, parent)
		case indexMessage:
			return b.readMessages(c, raw, shape)
		case indexHex:
			return c.decodeHex(raw, b.block.Rows)
		case indexWords:
			raw, err = c.expandWords(raw, b.block.Rows)
			if err != nil {
				return nil, err
			}
		case indexTyped:
			raw, err = c.expandTyped(raw, b.block.Rows)
			if err != nil {
				return nil, err
			}
		case indexTemplate:
			if shape {
				return c.readShapes(raw, b.block.Rows)
			}
			raw, err = c.expandTemplate(raw, b.block.Rows)
			if err != nil {
				return nil, err
			}
		}
		if c.Integer != nil {
			return decodeIntegerVector(raw, c.Integer, b.block.Rows, c.Name != "_stream")
		}
		var data *columnData
		if c.DictItems != 0 {
			data, err = decodeDictionary(raw, c, b.block.Rows)
		} else {
			data, err = decodeValues(raw, b.block.Rows)
		}
		return data, err
	})
}

func (b *ColumnBlock) find(name string) (column, bool) {
	i, ok := b.block.columnIndex(name)
	if !ok {
		return column{}, false
	}
	return b.block.Columns[i], true
}

// Times returns a read-only slice of Unix nanoseconds.
func (b *ColumnBlock) Times() ([]int64, error) {
	if b.times != nil {
		return b.times, nil
	}
	if b.packed != nil {
		b.times = make([]int64, len(b.packed.Rows))
		for i, r := range b.packed.Rows {
			b.times[i] = r.Time
		}
		return b.times, nil
	}
	if b.hot != nil {
		b.times = make([]int64, len(b.hot))
		for i, r := range b.hot {
			b.times[i] = r.Time
		}
		return b.times, nil
	}
	c, ok := b.find("_time")
	if !ok || c.Const != "" {
		return nil, errors.New("missing timestamp column")
	}
	data, err := b.read(c)
	if err != nil {
		return nil, err
	}
	b.times = data.times
	return b.times, nil
}

func (b *ColumnBlock) Column(name string) (Vector, error) {
	return b.column(name, false)
}

func (b *ColumnBlock) column(name string, shapes bool) (Vector, error) {
	if columns := b.loaded; columns != nil {
		for i := range columns.n {
			if columns.name[i] == name {
				return columns.v[i], nil
			}
		}
		if v, ok := columns.more[name]; ok {
			return v, nil
		}
	}
	var v Vector
	switch {
	case b.hot != nil:
		values := make([]string, len(b.hot))
		for i, r := range b.hot {
			values[i] = r.Fields[name]
			if b.stats != nil {
				b.stats.RawBytes += uint64(len(values[i]))
			}
		}
		if b.stats != nil {
			b.stats.ValuesRead += uint64(len(values))
		}
		v.raw = values
	case name == "_time":
		times, err := b.Times()
		if err != nil {
			return v, err
		}
		v.raw = make([]string, len(times))
		for i, ns := range times {
			v.raw[i] = logdata.FormatTime(ns)
		}
	case name == "_stream_id":
		source, err := b.Column("_stream")
		if err != nil {
			return v, err
		}
		id := func(s string) string { return logdata.StreamID(b.block.Tenant, s) }
		if value, ok := source.Constant(); ok {
			v.constant = id(value)
		} else if source.codes != nil {
			v.codes = source.codes
			v.masks = source.masks
			v.dict = make([]string, len(source.dict))
			for i, k := range source.dict {
				v.dict[i] = id(k)
			}
		} else {
			v.raw = make([]string, b.block.Rows)
			for i := range v.raw {
				v.raw[i] = id(source.At(i))
			}
		}
	case b.packed != nil:
		v = b.packedColumn(name)
	default:
		c, ok := b.find(name)
		if !ok {
			return v, nil
		}
		if shapes && (c.codec == indexTemplate || c.codec == indexMessage) {
			// Shape representatives are valid only for the current
			// predicate. Never leave them in the full-column table.
			d, err := b.readView(c, true)
			if err != nil {
				return v, err
			}
			return d.values, nil
		}
		if c.Const != "" {
			v.constant = c.Const
		} else {
			data, err := b.read(c)
			if err != nil {
				return v, err
			}
			v = data.values
		}
	}
	// Most scans touch one or two columns. A Go map pays for several
	// complete Vector values up front. Save it for wider projections.
	if b.loaded == nil {
		b.loaded = &loadedColumns{}
	}
	c := b.loaded
	if c.n < len(c.name) {
		c.name[c.n], c.v[c.n] = name, v
		c.n++
		return v, nil
	}
	if c.more == nil {
		c.more = make(map[string]Vector)
	}
	c.more[name] = v
	return v, nil
}

// SelectTime can accept a complete block from validated metadata alone.
func (b *ColumnBlock) SelectTime(start, end int64) (Selection, error) {
	all := Selection{end: b.block.Rows}
	if (start == 0 || b.block.First >= start) && (end == 0 || b.block.Last < end) {
		return all, nil
	}
	times, err := b.Times()
	if err != nil {
		return Selection{}, err
	}
	if !b.Ordered() {
		return all.Filter(func(i int) bool { return (start == 0 || times[i] >= start) && (end == 0 || times[i] < end) }), nil
	}
	if start != 0 {
		all.start = sort.Search(len(times), func(i int) bool { return times[i] >= start })
	}
	if end != 0 {
		all.end = sort.Search(len(times), func(i int) bool { return times[i] >= end })
	}
	if all.end <= all.start {
		return Selection{}, nil
	}
	return all, nil
}

// Rows materializes private maps for just the selected rows. Computed fields
// are produced only for those rows, even if the source has 4096 entries.
func (b *ColumnBlock) Rows(s Selection, columns []string, reverse bool) ([]logdata.Row, error) {
	rows := make([]logdata.Row, s.Len())
	index := func(i int) int {
		if reverse {
			i = len(rows) - 1 - i
		}
		return s.At(i)
	}
	if p := b.packed; p != nil {
		o := ScanOptions{Columns: columns}
		for i := range rows {
			rows[i] = packedProjection(p, index(i), b.block.Tenant, o)
		}
		return rows, nil
	}
	if b.hot != nil {
		for i := range rows {
			r := b.hot[index(i)]
			if columns == nil {
				r.Fields = maps.Clone(r.Fields)
			} else {
				m := make(map[string]string, len(columns))
				for _, k := range columns {
					if v := r.Fields[k]; v != "" {
						m[k] = v
					}
				}
				r.Fields = m
			}
			rows[i] = r
		}
		return rows, nil
	}
	times, err := b.Times()
	if err != nil {
		return nil, err
	}
	width := min(64, len(b.block.Columns)+1)
	if columns != nil {
		width = min(width, len(columns))
	}
	needTime := columns == nil || slices.Contains(columns, "_time")
	needID := columns == nil || slices.Contains(columns, "_stream_id")
	for i := range rows {
		ns := times[index(i)]
		fields := make(map[string]string, width)
		if needTime {
			fields["_time"] = logdata.FormatTime(ns)
		}
		rows[i] = logdata.Row{Time: ns, Fields: fields}
	}
	if needID {
		streams, err := b.Column("_stream")
		if err != nil {
			return nil, err
		}
		ids := make(map[string]string)
		for i, r := range rows {
			k := streams.At(index(i))
			id, ok := ids[k]
			if !ok {
				id = logdata.StreamID(b.block.Tenant, k)
				ids[k] = id
			}
			r.Fields["_stream_id"] = id
		}
	}
	for _, c := range b.block.Columns {
		if c.Name == "_time" || columns != nil && !slices.Contains(columns, c.Name) {
			continue
		}
		col, err := b.Column(c.Name)
		if err != nil {
			return nil, err
		}
		// A sparse projection should not render or pin a full block of
		// decimal text merely to return a handful of matching rows.
		if w := col.wide; w != nil && len(rows)*16 <= len(w.values) {
			for i, r := range rows {
				r.Fields[c.Name] = strconv.FormatUint(w.values[index(i)], 10)
			}
			continue
		}
		for i, r := range rows {
			if v := col.At(index(i)); v != "" {
				r.Fields[c.Name] = v
			}
		}
	}
	return rows, nil
}

// ScanBlocks visits blocks in the same order as Scan. The caller must apply
// its exact time range with SelectTime and verify all candidate rows.
func (db *DB) ScanBlocks(ctx context.Context, t logdata.Tenant, o ScanOptions, visit func(*ColumnBlock) error) error {
	v, err := db.columnSnapshot(ctx)
	if err != nil {
		return err
	}
	defer v.release()
	return db.scanBlocks(ctx, v, t, o, visit)
}

func (db *DB) columnSnapshot(ctx context.Context) (snapshot, error) {
	if err := ctx.Err(); err != nil {
		return snapshot{}, err
	}
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return snapshot{}, ErrClosed
	}
	return db.captureLocked(), nil
}

func (db *DB) scanBlocks(ctx context.Context, v snapshot, t logdata.Tenant, o ScanOptions, visit func(*ColumnBlock) error) error {
	// One scan visits blocks serially. Only the immutable vectors may
	// outlive a callback, never its lookup table or the block view.
	view := new(ColumnBlock)
	walk := func(b *block, hot *batch, file *lazyPart) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		ok := b.Tenant == t && (o.Start == 0 || b.Last >= o.Start) && (o.End == 0 || b.First < o.End)
		if file != nil && ok {
			var err error
			ok, err = b.matches(file, db.cache, t, o)
			if err != nil {
				return err
			}
		}
		if !ok {
			if o.Stats != nil {
				o.Stats.BlocksSkipped++
			}
			return nil
		}
		loaded := view.loaded
		if loaded != nil {
			*loaded = loadedColumns{}
		}
		*view = ColumnBlock{ctx: ctx, db: db, block: b, file: file, stats: o.Stats, loaded: loaded}
		if hot != nil {
			view.hot, view.packed, view.hotID = hot.rows, hot.packed, hot.generation
		}
		if o.Stats != nil {
			o.Stats.BlocksRead++
			o.Stats.RowsRead += uint64(b.Rows)
			if o.Details && hot != nil {
				if err := hotDetails(hot.expanded(), o); err != nil {
					return err
				}
			}
		}
		return visit(view)
	}
	hot := func() error {
		for i := range v.hot {
			batch := &v.hot[i]
			if batch.count() == 0 || batch.tenant != t {
				continue
			}
			b := &block{Tenant: t, First: batch.first, Last: batch.last, Rows: batch.count()}
			if err := walk(b, batch, nil); err != nil {
				return err
			}
		}
		return nil
	}
	if o.Reverse {
		slices.Reverse(v.parts)
		slices.Reverse(v.hot)
		if err := hot(); err != nil {
			return err
		}
	}
	scanPart := func(p *part) error {
		f := &lazyPart{part: p, ctx: ctx, reads: db.reads}
		defer f.close()
		for i := range p.blocks {
			if o.Reverse {
				i = len(p.blocks) - 1 - i
			}
			if err := walk(&p.blocks[i], nil, f); err != nil {
				return fmt.Errorf("%s block %d: %w", p.path, i, err)
			}
		}
		return nil
	}
	for _, p := range v.parts {
		if err := scanPart(p); err != nil {
			return err
		}
	}
	if !o.Reverse {
		return hot()
	}
	return ctx.Err()
}
