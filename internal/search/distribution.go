package search

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
)

type distSpec struct {
	name                      string
	keys                      []string
	limit                     int
	hits, rank, filter, alias string
	keepConst                 bool
	maxValues, maxLength      int
	total                     *int // opt-in metadata counts before trimming
	foldFilter                bool
}

func defaults(name string) distSpec {
	d := distSpec{name: name, maxValues: 10000, maxLength: 256}
	if name != "uniq" {
		d.hits = "hits"
	}
	if name == "top" || name == "facets" {
		d.limit = 10
	}
	return d
}
func (p *Plan) distributionStage(name string, args []string) (ql.Stage, error) {
	d := defaults(name)
	fail := func() (ql.Stage, error) { return ql.Stage{}, fmt.Errorf("invalid %s arguments", name) }
	if len(args) > 0 && (name == "top" || name == "facets") {
		if n, err := parseCount(args[0], scaledCount); err == nil {
			if n == 0 {
				return fail()
			}
			d.limit = n
			args = args[1:]
		}
	}
	if name == "facets" {
		for len(args) > 0 {
			op := strings.ToLower(args[0])
			args = args[1:]
			if op == "keep_const_fields" {
				d.keepConst = true
				continue
			}
			if len(args) == 0 {
				return fail()
			}
			n, err := parseCount(args[0], decimalCount)
			if err != nil || n == 0 {
				return fail()
			}
			switch op {
			case "max_values_per_field":
				d.maxValues = n
			case "max_value_len":
				d.maxLength = n
			default:
				return fail()
			}
			args = args[1:]
		}
		return p.distribution(d), nil
	}
	if name != "field_names" {
		if name != "field_values" && len(args) > 0 && strings.EqualFold(args[0], "by") {
			args = args[1:]
		}
		if len(args) == 0 {
			return fail()
		}
		if name != "field_values" && slices.Contains([]string{"with", "hits", "limit", "rank"}, strings.ToLower(args[0])) {
			return fail()
		}
		part := args[0]
		args = args[1:]
		for len(args) > 0 && (strings.HasSuffix(part, ",") || strings.HasPrefix(args[0], ",")) {
			part += args[0]
			args = args[1:]
		}
		fields, err := names(part)
		if err != nil || len(fields) == 0 || name == "field_values" && len(fields) != 1 {
			return fail()
		}
		d.keys = fields
	}
	if name == "top" {
		for len(args) > 0 {
			opt := strings.ToLower(args[0])
			args = args[1:]
			if opt != "rank" && opt != "hits" {
				return fail()
			}
			var alias string
			if opt == "rank" && len(args) == 0 {
				alias = "rank"
			} else {
				var err error
				alias, err = popAlias(&args)
				if err != nil {
					return fail()
				}
			}
			if opt == "rank" {
				d.rank = alias
			} else {
				d.hits = alias
			}
		}
	}
	if (name == "field_values" || name == "field_names" || name == "uniq" && len(d.keys) == 1) && len(args) > 0 && strings.EqualFold(args[0], "filter") {
		if len(args) < 2 {
			return fail()
		}
		v, err := ql.Unquote(args[1])
		if err != nil {
			return fail()
		}
		d.filter = v
		args = args[2:]
	}
	if name == "uniq" && len(args) > 0 {
		if strings.EqualFold(args[0], "with") {
			args = args[1:]
			if len(args) == 0 || !strings.EqualFold(args[0], "hits") {
				return fail()
			}
		}
		if strings.EqualFold(args[0], "hits") {
			d.hits = "hits"
			args = args[1:]
		}
	}
	if name == "field_names" && len(args) > 0 {
		alias, err := popAlias(&args)
		if err != nil {
			return fail()
		}
		d.alias = alias
	}
	if (name == "field_values" || name == "uniq") && len(args) == 2 && strings.EqualFold(args[0], "limit") {
		n, err := parseCount(args[1], decimalCount)
		if err != nil {
			return fail()
		}
		d.limit = n
		args = nil
	}
	if len(args) > 0 {
		return fail()
	}
	// A group literally named "hits" or "rank" must keep its value.
	for d.hits != "" && slices.Contains(d.keys, d.hits) {
		d.hits += "s"
	}
	for d.rank != "" && slices.Contains(d.keys, d.rank) {
		d.rank += "s"
	}
	return p.distribution(d), nil
}

type groupCount struct {
	key  string
	data map[string]string
	n    int
}

func groupOrder(a, b *groupCount) int {
	if a.n != b.n {
		return cmp.Compare(b.n, a.n)
	}
	return cmp.Compare(a.key, b.key)
}
func (p *Plan) distribution(d distSpec) ql.Stage {
	if d.name == "facets" {
		return p.facetStage(d)
	}
	var groups []*groupCount
	scalars := map[string]*groupCount{}
	var tuples ql.TupleIndex[*groupCount]
	overflow := false
	var used int64
	keys := slices.Clone(d.keys)
	stage := ql.Stage{Name: d.name, ChangesOrder: true, DropsTime: true}
	switch d.name {
	case "field_names", "stream_field_names":
		keys = []string{"name"}
		if d.alias != "" {
			keys[0] = d.alias
		}
	case "streams":
		keys = []string{"_stream"}
	case "stream_ids":
		keys = []string{"_stream_id"}
	}
	if len(keys) > 0 {
		stage.Columns = slices.Clone(keys)
		if d.hits != "" {
			stage.Columns = append(stage.Columns, d.hits)
		}
		if d.rank != "" {
			stage.Columns = append(stage.Columns, d.rank)
		}
		if d.name != "field_names" && d.name != "stream_field_names" && d.name != "stream_field_values" {
			stage.Needs = keys
		}
	}
	record := func(fields map[string]string) error {
		var k string
		if len(keys) == 1 {
			k = fields[keys[0]]
		}
		if d.filter != "" {
			target := k
			if d.foldFilter {
				target = strings.ToLower(k)
			}
			if !strings.Contains(target, d.filter) {
				return nil
			}
		}
		var g *groupCount
		var tuple ql.Tuple
		size := int64(len(k))
		if len(keys) > 1 {
			tuple = ql.FieldTuple(fields, keys)
			size = tuple.Size()
			if entry := tuples.Lookup(tuple, size); entry != nil {
				g = entry.Value
			}
		} else {
			g = scalars[k]
		}
		if g == nil {
			if d.limit > 0 && d.name != "top" && d.total == nil && len(groups) >= d.limit {
				overflow = true
				return nil
			}
			data := make(map[string]string)
			for _, key := range keys {
				if v := fields[key]; v != "" {
					data[key] = v
				}
			}
			cost := 192 + estimate(ql.Row{Fields: data})
			if size > p.env.MaxBytes-cost {
				return ErrMemory
			}
			if err := p.reserve(&used, cost+size); err != nil {
				return err
			}
			g = &groupCount{data: data}
			if len(keys) > 1 {
				entry := tuples.Insert(tuple, size)
				entry.Value, g.key = g, entry.Key
				detachValues(ql.Row{Fields: data})
			} else {
				g.key = strings.Clone(k)
				if len(keys) == 1 && data[keys[0]] != "" {
					data[keys[0]] = g.key
				}
				scalars[g.key] = g
			}
			groups = append(groups, g)
		}
		g.n++
		return nil
	}
	var cacheKey string
	var labels map[string]string
	stage.Apply = func(rows []ql.Row) ([]ql.Row, error) {
		for i, row := range rows {
			if i%512 == 0 {
				if err := p.env.Context.Err(); err != nil {
					return nil, err
				}
			}
			fields := row.Fields
			if d.name == "stream_field_names" || d.name == "stream_field_values" {
				if fields["_stream"] != cacheKey {
					cacheKey = fields["_stream"]
					labels, _ = logdata.ParseStream(cacheKey)
				}
				fields = labels
				// An absent stream label has no value to discover. Ordinary
				// field_values intentionally counts the sparse empty group.
				if d.name == "stream_field_values" && fields[keys[0]] == "" {
					continue
				}
			}
			switch d.name {
			case "field_names", "stream_field_names":
				for k, v := range fields {
					if v == "" {
						continue
					}
					if err := record(map[string]string{keys[0]: k}); err != nil {
						return nil, err
					}
				}
			default:
				if err := record(fields); err != nil {
					return nil, err
				}
			}
		}
		return nil, nil
	}
	stage.Finish = func() ([]ql.Row, error) {
		if d.total != nil {
			*d.total = len(groups)
		}
		sorted := groups
		slices.SortFunc(sorted, groupOrder)
		groups, scalars, tuples = nil, nil, ql.TupleIndex[*groupCount]{}
		trimmed := d.limit > 0 && len(sorted) > d.limit
		if trimmed {
			sorted = sorted[:d.limit]
		}
		out := make([]ql.Row, 0, len(sorted))
		for i, g := range sorted {
			if d.hits != "" {
				n := g.n
				if overflow {
					n = 0
				}
				g.data[d.hits] = strconv.Itoa(n)
			}
			if d.rank != "" {
				g.data[d.rank] = strconv.Itoa(i + 1)
			}
			out = append(out, ql.Row{Fields: g.data})
		}
		return out, nil
	}
	return stage
}

type facetState struct {
	counts map[string]*int
	bytes  int64
}

func (p *Plan) facetStage(d distSpec) ql.Stage {
	fields := map[string]*facetState{}
	var n int
	var used int64
	stage := ql.Stage{Name: "facets", ChangesOrder: true, DropsTime: true, Columns: []string{"field_name", "field_value", "hits"}}
	stage.Apply = func(rows []ql.Row) ([]ql.Row, error) {
		n += len(rows)
		for i, row := range rows {
			if i%512 == 0 {
				if err := p.env.Context.Err(); err != nil {
					return nil, err
				}
			}
			for k, v := range row.Fields {
				if v == "" {
					continue
				}
				f, ok := fields[k]
				if !ok {
					if err := p.reserve(&used, int64(160+len(k))); err != nil {
						return nil, err
					}
					f = &facetState{counts: map[string]*int{}}
					fields[strings.Clone(k)] = f
				}
				if f.counts == nil {
					continue
				}
				count := f.counts[v]
				if d.maxLength > 0 && len(v) > d.maxLength || d.maxValues > 0 && count == nil && len(f.counts) >= d.maxValues {
					f.counts = nil
					if err := p.reserve(&used, -f.bytes); err != nil {
						return nil, err
					}
					continue
				}
				if count == nil {
					cost := int64(56 + len(v))
					if err := p.reserve(&used, cost); err != nil {
						return nil, err
					}
					f.bytes += cost
					// Updating a Go string map entry can replace the key's
					// backing string. Keep both keys and counters owned.
					count = new(int)
					f.counts[strings.Clone(v)] = count
				}
				*count++
			}
		}
		return nil, nil
	}
	stage.Finish = func() ([]ql.Row, error) {
		out := []ql.Row{}
		for _, k := range slices.Sorted(maps.Keys(fields)) {
			f := fields[k]
			if f.counts == nil {
				continue
			}
			vs := slices.SortedFunc(maps.Keys(f.counts), func(a, b string) int {
				if *f.counts[a] != *f.counts[b] {
					return cmp.Compare(*f.counts[b], *f.counts[a])
				}
				return cmp.Compare(a, b)
			})
			if d.limit > 0 && len(vs) > d.limit {
				vs = vs[:d.limit]
			}
			for _, v := range vs {
				if !d.keepConst && *f.counts[v] == n {
					continue
				}
				// Output maps coexist with the counts until Finish returns.
				if err := p.reserve(&used, 384); err != nil {
					return nil, err
				}
				out = append(out, ql.Row{Fields: map[string]string{"field_name": k, "field_value": v, "hits": strconv.Itoa(*f.counts[v])}})
			}
		}
		return out, nil
	}
	return stage
}
