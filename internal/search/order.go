package search

import (
	"cmp"
	"container/heap"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/maphash"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/louis-co/open-vlogs/internal/ql"
)

type orderKey struct {
	name string
	desc bool
}
type orderSpec struct {
	keys           []orderKey
	partition      []string
	rank           string
	offset, limit  int
	reverse, empty bool
}

func ungroup(s string) string {
	if strings.HasPrefix(s, "(") && strings.HasSuffix(s, ")") {
		return strings.TrimSpace(s[1 : len(s)-1])
	}
	return s
}
func names(s string) ([]string, error) {
	items, err := ql.Split(ungroup(s), ',')
	if err != nil {
		return nil, err
	}
	if len(items) > 1 && items[len(items)-1] == "" {
		items = items[:len(items)-1]
	}
	for i, item := range items {
		key, err := ql.Unquote(item)
		if err != nil || key == "" || strings.Contains(item, "*") && key == item || strings.ContainsAny(item, " \t\n\r") && key == item {
			return nil, errors.New("invalid field list")
		}
		items[i] = key
	}
	return items, nil
}
func pageSize(name, args string) (int, error) {
	if args == "" && (name == "head" || name == "limit") {
		return 10, nil
	}
	return parseCount(args, pageCount)
}

// Inline sort options describe a single page, regardless of their order.
// Consecutive page pipes instead operate on the previous pipe's output.
// Keep the original rank and avoid collecting an entire sort for one page.
func (spec *orderSpec) foldPages(pipes *[]string) {
	for len(*pipes) > 0 {
		op, args := pipeHead((*pipes)[0])
		if op != "limit" && op != "head" && op != "offset" && op != "skip" {
			return
		}
		n, err := pageSize(op, args)
		if err != nil || n > 100_000_000 {
			return
		}
		if op == "limit" || op == "head" {
			if n == 0 {
				spec.empty = true
			}
			if spec.limit == 0 || n < spec.limit {
				spec.limit = n
			}
		} else {
			if n > 100_000_000-spec.offset {
				return
			}
			if spec.limit > 0 {
				if n >= spec.limit {
					spec.empty = true
				} else {
					spec.limit -= n
				}
			}
			spec.offset += n
		}
		*pipes = (*pipes)[1:]
	}
}

func (p *Plan) orderStage(name string, args []string, following *[]string) (ql.Stage, error) {
	spec := orderSpec{}
	shortcut := name == "first" || name == "last"
	if shortcut {
		spec.limit = 1
		spec.reverse = name == "last"
		if len(args) > 0 {
			if n, err := parseCount(args[0], decimalCount); err == nil {
				if n < 1 {
					return ql.Stage{}, errors.New("expected a positive count")
				}
				spec.limit = n
				args = args[1:]
			}
		}
	}
	if len(args) > 0 && strings.EqualFold(args[0], "by") {
		args = args[1:]
		if len(args) == 0 || !strings.HasPrefix(args[0], "(") {
			return ql.Stage{}, errors.New("sort by requires a parenthesized field list")
		}
	}
	if len(args) > 0 && strings.HasPrefix(args[0], "(") {
		fields, err := ql.Split(ungroup(args[0]), ',')
		if err != nil {
			return ql.Stage{}, err
		}
		if len(fields) > 0 && fields[len(fields)-1] == "" {
			fields = fields[:len(fields)-1]
		}
		for _, item := range fields {
			pair, err := ql.Split(item, ' ')
			if err != nil || len(pair) == 0 || len(pair) > 2 {
				return ql.Stage{}, errors.New("expected sort key followed by optional asc/desc")
			}
			k, err := ql.Unquote(pair[0])
			if err != nil || k == "" || k == pair[0] && strings.Contains(k, "*") {
				return ql.Stage{}, errors.New("invalid sort key")
			}
			key := orderKey{name: k}
			if len(pair) == 2 {
				switch strings.ToLower(pair[1]) {
				case "asc":
				case "desc":
					key.desc = true
				default:
					return ql.Stage{}, errors.New("unknown sort direction")
				}
			}
			spec.keys = append(spec.keys, key)
		}
		args = args[1:]
	}
	seen := map[string]bool{}
	for len(args) > 0 {
		op := strings.ToLower(args[0])
		args = args[1:]
		if shortcut && op != "rank" && op != "partition" {
			return ql.Stage{}, fmt.Errorf("unexpected %s argument %q", name, op)
		}
		if seen[op] && op != "rank" {
			return ql.Stage{}, fmt.Errorf("repeated sort option %q", op)
		}
		seen[op] = true
		switch op {
		case "desc":
			if seen["asc"] {
				return ql.Stage{}, errors.New("multiple sort directions")
			}
			spec.reverse = !spec.reverse
		case "asc":
			if seen["desc"] {
				return ql.Stage{}, errors.New("multiple sort directions")
			}
		case "partition":
			if len(args) > 0 && strings.EqualFold(args[0], "by") {
				args = args[1:]
			}
			if len(args) == 0 || !strings.HasPrefix(args[0], "(") {
				return ql.Stage{}, errors.New("missing partition keys")
			}
			fields, err := names(args[0])
			if err != nil {
				return ql.Stage{}, err
			}
			spec.partition = fields
			args = args[1:]
		case "limit", "offset":
			if len(args) == 0 {
				return ql.Stage{}, fmt.Errorf("missing %s", op)
			}
			n, err := parseCount(args[0], decimalCount)
			if err != nil || n > 100000000 {
				return ql.Stage{}, fmt.Errorf("invalid %s", op)
			}
			if op == "limit" {
				if spec.limit == 0 || n < spec.limit {
					spec.limit = n
				}
			} else {
				if spec.offset > 100000000-n {
					return ql.Stage{}, errors.New("sort offset too large")
				}
				spec.offset += n
			}
			args = args[1:]
		case "rank":
			spec.rank = "rank"
			if len(args) > 0 && strings.EqualFold(args[0], "as") {
				args = args[1:]
				if len(args) == 0 {
					return ql.Stage{}, errors.New("missing rank name")
				}
			}
			if len(args) > 0 && !slices.Contains([]string{"limit", "offset", "partition", "asc", "desc", "rank"}, strings.ToLower(args[0])) {
				k, err := ql.Unquote(args[0])
				if err != nil {
					return ql.Stage{}, err
				}
				spec.rank = k
				args = args[1:]
			}
		default:
			return ql.Stage{}, fmt.Errorf("unknown sort option %q", op)
		}
	}
	if len(spec.partition) > 0 && spec.limit == 0 {
		return ql.Stage{}, errors.New("a partitioned sort requires a positive limit")
	}
	if !shortcut && len(spec.partition) == 0 {
		spec.foldPages(following)
	}
	// A fully consumed page is equivalent to a standalone limit 0, which
	// cannot be applied independently to each bucket of a range query.
	if spec.empty && p.Request.Step > 0 {
		return ql.Stage{}, errors.New("range statistics cannot use a zero-length page")
	}
	// A bounded range ranking runs independently for each timestamp.
	// An unbounded sort operates on the whole result.
	if p.HasStats && p.Request.Step > 0 && spec.limit > 0 && !slices.Contains(spec.partition, "_time") {
		spec.partition = append([]string{"_time"}, spec.partition...)
	}
	if len(p.stages) == 0 && spec.limit > 0 && !spec.empty && len(spec.keys) > 0 {
		p.leadingOrder = &orderedScan{spec: spec}
	}
	stage := p.sortedStage(spec)
	stage.Name = name
	if len(p.pipeColumns) > 0 && (len(spec.keys) > 0 || spec.rank != "") {
		// Explicit sort keys lead a known projection, including when the
		// sort key is empty on every row. Downstream packers see this order.
		columns := make([]string, 0, len(p.pipeColumns)+len(spec.keys)+1)
		seen := make(map[string]bool, cap(columns))
		add := func(k string) {
			if k != "" && !seen[k] {
				columns = append(columns, k)
				seen[k] = true
			}
		}
		add(spec.rank)
		for _, k := range spec.keys {
			add(k.name)
		}
		for _, k := range p.pipeColumns {
			add(k)
		}
		stage.FieldOrder = columns
	}
	if p.HasStats && spec.rank != "" {
		stage.Metrics = []string{spec.rank}
	}
	return stage, nil
}

// A length prefix distinguishes tuples such as ["ab","c"] and ["a","bc"]
// even when arbitrary NULs or other separators occur in log values.
func encodeTuple(f map[string]string, keys []string, size int) string {
	var b strings.Builder
	b.Grow(size)
	var buf [binary.MaxVarintLen64]byte
	for _, k := range keys {
		v := f[k]
		b.Write(binary.AppendUvarint(buf[:0], uint64(len(v))))
		b.WriteString(v)
	}
	return b.String()
}

type ranked struct {
	row   ql.Row
	whole string
	seq   int64
	size  int64
}
type ranking struct {
	items     []ranked
	spec      *orderSpec
	heapReady bool
	key       string
	next      *ranking // hash collision
}

// Probe with borrowed fields. Even a single value may occur many times
// in a partition list, so only build the encoded key after reserving it.
// A matching bucket needs no new reservation, even at the exact limit.
func (p *Plan) sortBucket(buckets map[uint64]*ranking, seed maphash.Seed, spec *orderSpec, total *int64, fields map[string]string) (*ranking, error) {
	const overhead = 96
	keys := spec.partition
	var hash uint64
	var size int
	switch len(keys) {
	case 0:
		if b := buckets[0]; b != nil {
			return b, nil
		}
	case 1:
		v := fields[keys[0]]
		size = len(v)
		hash = maphash.String(seed, v)
	default:
		var buf [binary.MaxVarintLen64]byte
		var h maphash.Hash
		h.SetSeed(seed)
		for _, k := range keys {
			v := fields[k]
			prefix := binary.AppendUvarint(buf[:0], uint64(len(v)))
			if len(v) > math.MaxInt-overhead-size-len(prefix) {
				return nil, ErrMemory
			}
			size += len(prefix) + len(v)
			if int64(size)+overhead > p.env.MaxBytes {
				return nil, ErrMemory
			}
			h.Write(prefix)
			h.WriteString(v)
		}
		hash = h.Sum64()
	}
lookup:
	for b := buckets[hash]; b != nil; b = b.next {
		for _, k := range keys {
			if fields[k] != b.items[0].row.Fields[k] {
				continue lookup
			}
		}
		return b, nil
	}
	if err := p.reserve(total, int64(size)+overhead); err != nil {
		return nil, err
	}
	b := &ranking{spec: spec, next: buckets[hash]}
	if len(keys) == 1 {
		b.key = strings.Clone(fields[keys[0]])
	} else if len(keys) > 1 {
		b.key = encodeTuple(fields, keys, size)
	}
	buckets[hash] = b
	return b, nil
}

func (r *ranking) Len() int           { return len(r.items) }
func (r *ranking) Swap(i, j int)      { r.items[i], r.items[j] = r.items[j], r.items[i] }
func (r *ranking) Less(i, j int) bool { return r.compare(r.items[i], r.items[j]) > 0 }
func (r *ranking) Push(x any)         { r.items = append(r.items, x.(ranked)) }
func (r *ranking) Pop() any {
	last := r.items[len(r.items)-1]
	r.items = r.items[:len(r.items)-1]
	return last
}
func (r *ranking) compare(a, b ranked) int {
	if len(r.spec.keys) == 0 {
		if c := naturalOrder(a.whole, b.whole); c != 0 {
			if r.spec.reverse {
				return -c
			}
			return c
		}
	}
	for _, k := range r.spec.keys {
		var c int
		if k.name == "_time" && a.row.Time != 0 && b.row.Time != 0 {
			c = cmp.Compare(a.row.Time, b.row.Time)
		} else {
			av, bv := a.row.Fields[k.name], b.row.Fields[k.name]
			if r.spec.limit > 0 {
				c = ql.Compare(av, bv)
			} else {
				c = compareSortField(av, bv)
			}
		}
		if c != 0 {
			if k.desc != r.spec.reverse {
				return -c
			}
			return c
		}
	}
	return cmp.Compare(a.seq, b.seq)
}

// A small retained page row can use one private backing string. This
// releases the source columns while keeping all cells in the same row.
// A downstream projection could retain one small cell of a large row,
// so use per-string copies for piped queries and larger rows.
func (p *Plan) detachRanked(r ql.Row, cost int64) {
	bytes := cost - rowOverhead(r)
	if !p.implicitPage || bytes > 4096 || len(r.Fields) < 2 {
		detachValues(r)
		return
	}
	detachFields(r, int(bytes))
}

// With a limit the root is the worst remaining row. This keeps the explorer's
// memory bounded by the requested page size even for very large scans.
func (p *Plan) sortedStage(spec orderSpec) ql.Stage {
	buckets := map[uint64]*ranking{}
	seed := maphash.MakeSeed()
	var total, seq int64
	size := spec.offset + spec.limit
	var first *orderedScan
	if len(p.stages) == 0 && p.leadingOrder != nil {
		first = p.leadingOrder
		first.bucket = func() *ranking { return buckets[0] }
	}
	if len(p.stages) == 3 && p.stages[0].TimeGroups != nil && p.stages[1].TimeMath != nil &&
		spec.limit > 0 && !spec.empty && len(spec.keys) > 0 && len(spec.partition) == 0 {
		p.groupOrder = &orderedScan{spec: spec, bucket: func() *ranking { return buckets[0] }}
	}
	// Only defer heap construction for a bounded implicit time sort.
	// Keep the original comparison sequence for explicit sort keys and
	// the incremental cancellation checks for very large rankings.
	deferHeap := p.implicitPage && size <= 4096
	stage := ql.Stage{Name: "sort", ChangesOrder: true}
	columns := p.Columns
	unionColumns := p.unionColumns
	if spec.rank != "" {
		stage.Columns = append([]string{spec.rank}, columns...)
	}
	if spec.empty {
		stage.Apply = func([]ql.Row) ([]ql.Row, error) { p.stop = true; return nil, nil }
		return stage
	}
	stage.Apply = func(rows []ql.Row) ([]ql.Row, error) {
		for i, r := range rows {
			if i%512 == 0 {
				if err := p.env.Context.Err(); err != nil {
					return nil, err
				}
			}
			b, err := p.sortBucket(buckets, seed, &spec, &total, r.Fields)
			if err != nil {
				return nil, err
			}
			seq++
			item := ranked{row: r, seq: seq}
			if first != nil && first.backward {
				// Reversing physical scan order must never reverse which
				// tied row wins an explicit time sort.
				item.seq = -seq
			}
			if len(spec.keys) == 0 {
				item.whole = wholeRowKey(r.Fields, columns, unionColumns)
			}
			if spec.limit > 0 && len(b.items) >= size {
				// A single ordered block often already supplied the full
				// page. Build the heap only if another row competes for it.
				if deferHeap && !b.heapReady {
					heap.Init(b)
					b.heapReady = true
				}
				if b.compare(item, b.items[0]) >= 0 {
					continue
				}
				item.size = estimate(r) + int64(len(item.whole))
				if err := p.reserve(&total, item.size-b.items[0].size); err != nil {
					return nil, err
				}
				p.detachRanked(item.row, item.size)
				b.items[0] = item
				heap.Fix(b, 0)
			} else {
				item.size = estimate(r) + int64(len(item.whole))
				if err := p.reserve(&total, item.size); err != nil {
					return nil, err
				}
				p.detachRanked(item.row, item.size)
				if spec.limit > 0 && !deferHeap {
					heap.Push(b, item)
				} else {
					b.items = append(b.items, item)
				}
			}
		}
		return nil, nil
	}
	stage.Finish = func() ([]ql.Row, error) {
		out := []ql.Row{}
		ordered := make([]*ranking, 0, len(buckets))
		for _, head := range buckets {
			for b := head; b != nil; b = b.next {
				ordered = append(ordered, b)
			}
		}
		slices.SortFunc(ordered, func(a, b *ranking) int { return cmp.Compare(a.key, b.key) })
		for _, b := range ordered {
			if err := p.env.Context.Err(); err != nil {
				return nil, err
			}
			slices.SortFunc(b.items, b.compare)
			for i, x := range b.items {
				if i < spec.offset {
					continue
				}
				if spec.rank != "" && x.row.Fields[spec.rank] == "" {
					x.row.Fields[spec.rank] = strconv.Itoa(i + 1)
				}
				out = append(out, x.row)
			}
		}
		buckets = nil
		return out, nil
	}
	return stage
}
