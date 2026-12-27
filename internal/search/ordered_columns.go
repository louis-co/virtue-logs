package search

import (
	"math"
	"slices"
	"sort"
	"strconv"

	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

// The ordinary ranking stage owns the heap, tie breaker, limit, offset,
// rank output and memory checks. An explicit sort over original events
// may use its cutoff to avoid reading blocks that cannot affect the page.
type orderedScan struct {
	spec     orderSpec
	bucket   func() *ranking
	backward bool
}

// Projection through a ranking needs the order keys and partition labels
// in addition to output fields. Whole-row order, wildcards and arbitrary
// intervening transforms must still receive complete events.
func (o *orderedScan) projected(stages []ql.Stage) []string {
	for _, stage := range stages {
		switch stage.Name {
		case "head", "limit", "offset", "skip":
			continue
		case "keep", "fields":
			if stage.Needs == nil {
				return nil
			}
			cols := append([]string{"_time"}, stage.Needs...)
			for _, k := range o.spec.keys {
				cols = append(cols, k.name)
			}
			cols = append(cols, o.spec.partition...)
			slices.Sort(cols)
			return slices.Compact(cols)
		}
		break
	}
	return nil
}

func (p *Plan) runOrderedColumns(db *store.DB, emit func([]ql.Row) error) (bool, error) {
	// /hits may have removed the sorting stage before execution. Physical
	// diagnostics must observe the original scan, including all matches.
	if len(p.stages) == 0 || p.Scan.Reverse || p.Request.Step > 0 {
		return false, nil
	}
	for _, stage := range p.stages[1:] {
		switch stage.Name {
		case "query_stats", "block_stats", "blocks_count":
			return false, nil
		}
	}
	o := p.leadingOrder
	columns := o.projected(p.stages[1:])
	single := len(o.spec.partition) == 0 && len(o.spec.keys) == 1
	timeOnly := single && o.spec.keys[0].name == "_time"
	// Computed stream IDs may be cheaper to derive for a selection
	// than for the full column. Keep ordinary materialization for them.
	keyOnly := single && !timeOnly && o.spec.keys[0].name != "_stream_id"
	if !timeOnly && !keyOnly && columns == nil {
		return false, nil
	}
	push := func(b *store.ColumnBlock, s store.Selection) error {
		// A pending write can contain many unordered events. Keep
		// materialization bounded and preserve physical order even when
		// traversing a batch from the end.
		for s.Len() > 0 {
			if err := p.env.Context.Err(); err != nil {
				return err
			}
			n := min(s.Len(), 512)
			var part store.Selection
			if o.backward {
				part = s.Slice(s.Len()-n, s.Len())
				s = s.Slice(0, s.Len()-n)
			} else {
				part = s.Slice(0, n)
				s = s.Slice(n, s.Len())
			}
			rows, err := b.Rows(part, columns, o.backward)
			if err != nil {
				return err
			}
			if err := p.push(0, rows, emit); err != nil {
				return err
			}
		}
		return nil
	}
	var err error
	if timeOnly {
		err = p.scanTimePage(db, o, push)
	} else if keyOnly {
		err = p.visitColumns(db, 0, func(b *store.ColumnBlock, s store.Selection) error {
			return p.scanKeyPage(b, s, o, push)
		})
	} else {
		// Other comparators still receive every matching event in the
		// same sequence. Only unrelated columns are omitted.
		err = p.visitColumns(db, 0, push)
	}
	if err != nil {
		return true, err
	}
	return true, p.finish(emit)
}

func (p *Plan) scanTimePage(db *store.DB, o *orderedScan, push func(*store.ColumnBlock, store.Selection) error) error {
	scan := p.Scan
	scan.Reverse = o.spec.keys[0].desc != o.spec.reverse
	o.backward = scan.Reverse
	limit := o.spec.limit + o.spec.offset
	ctx := p.env.Context
	return db.ScanBlocks(ctx, p.Request.Tenant, scan, func(b *store.ColumnBlock) error {
		lo, hi := b.Bounds()
		if heap := o.bucket(); heap != nil && len(heap.items) == limit {
			bound := heap.items[0].row.Time
			// Parts can overlap or arrive out of order. Skip only the
			// current block. Equality may affect stable ties.
			if scan.Reverse && hi < bound || !scan.Reverse && lo > bound {
				return nil
			}
		}
		s, err := b.SelectTime(scan.Start, scan.End)
		if err != nil {
			return err
		}
		if len(p.predicate.ScanTests) > 0 {
			s, err = b.Match(s, p.predicate.ScanTests)
			if err != nil {
				return err
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		p.Found += int64(s.Len())
		if !b.Ordered() || s.Len() <= limit {
			return push(b, s)
		}
		if !scan.Reverse || lo == hi {
			return push(b, s.Slice(0, limit))
		}
		// The latest k timestamps form a suffix, except at its first
		// timestamp: ties must keep the earliest encountered rows. Emit
		// the strictly later suffix, then just enough of that tie's
		// original prefix. Reverse both ranges to match the block scan.
		times, err := b.Times()
		if err != nil {
			return err
		}
		cut := s.Len() - limit
		boundary := times[s.At(cut)]
		if times[s.At(cut-1)] != boundary {
			return push(b, s.Slice(cut, s.Len()))
		}
		left := sort.Search(cut, func(i int) bool { return times[s.At(i)] >= boundary })
		right := cut + sort.Search(limit, func(i int) bool { return times[s.At(cut+i)] > boundary })
		if err := push(b, s.Slice(right, s.Len())); err != nil {
			return err
		}
		return push(b, s.Slice(left, left+right-cut))
	})
}

// For an unpartitioned ranking on a single field we only need the key
// to reject an event. Read a complete private row before inserting it,
// then compare the next key to the new root. This reproduces the exact
// sequence of heap decisions, even for a column mixing numbers and text.
func (p *Plan) scanKeyPage(b *store.ColumnBlock, s store.Selection, o *orderedScan, push func(*store.ColumnBlock, store.Selection) error) error {
	heap := o.bucket()
	fill := o.spec.offset + o.spec.limit
	if heap != nil {
		fill -= len(heap.items)
	}
	if s.Len()-fill < 32 {
		return push(b, s)
	}
	if fill > 0 {
		if err := push(b, s.Slice(0, fill)); err != nil {
			return err
		}
		s = s.Slice(fill, s.Len())
		heap = o.bucket()
	}
	key := o.spec.keys[0].name
	v, err := b.Column(key)
	if err != nil {
		return err
	}
	// Existing rows always precede the current one on a tie. Skipped
	// candidates may leave gaps in sequence numbers but never change
	// the relative order of retained rows.
	next := ranked{seq: math.MaxInt64, row: ql.Row{Fields: make(map[string]string, 1)}}
	codes := v.Codes()
	numbers := v.Unsigned16()
	descending := o.spec.keys[0].desc != o.spec.reverse
	var boundary int64
	var parsed int
	_, constant := v.Constant()
	var rejected [256]int
	generation := 1
	for j := range s.Len() {
		if j%256 == 0 {
			if err := p.env.Context.Err(); err != nil {
				return err
			}
		}
		i := s.At(j)
		if codes != nil && rejected[codes[i]] == generation {
			continue
		}
		// ql.Compare first compares two signed decimal integers as
		// int64. Dense unsigned words are already canonical decimals.
		// Parse the current boundary once, falling back to the ordinary
		// comparator if an earlier block supplied a different type.
		if numbers != nil && parsed != generation {
			boundary, err = strconv.ParseInt(heap.items[0].row.Fields[key], 10, 64)
			if err != nil {
				numbers = nil
			}
			parsed = generation
		}
		if numbers != nil {
			n := int64(numbers[i])
			if descending && n <= boundary || !descending && n >= boundary {
				continue
			}
		} else {
			next.row.Fields[key] = v.At(i)
			if heap.compare(next, heap.items[0]) >= 0 {
				if constant {
					return nil
				}
				if codes != nil {
					rejected[codes[i]] = generation
				}
				continue
			}
		}
		// Monotonic keys can replace a winner on every row. Switch
		// back to normal batches when individual reads become costly.
		if generation > 32 && (generation-1)*2 > j {
			return push(b, s.Slice(j, s.Len()))
		}
		if err := push(b, s.Slice(j, j+1)); err != nil {
			return err
		}
		generation++
	}
	return nil
}
