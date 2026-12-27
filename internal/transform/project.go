package transform

import (
	"cmp"
	"errors"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
)

type selector struct {
	exact    map[string]bool
	prefixes []string
}

func selectFields(names []string) selector {
	s := selector{exact: map[string]bool{}}
	for _, name := range names {
		if prefix, ok := strings.CutSuffix(name, "*"); ok {
			s.prefixes = append(s.prefixes, prefix)
		} else {
			s.exact[name] = true
		}
	}
	// Discard covered prefixes. A binary search then needs to check only
	// the element immediately before the insertion point.
	slices.Sort(s.prefixes)
	dst := s.prefixes[:0]
	for _, prefix := range s.prefixes {
		if len(dst) == 0 || !strings.HasPrefix(prefix, dst[len(dst)-1]) {
			dst = append(dst, prefix)
		}
	}
	s.prefixes = dst
	return s
}

func (s selector) matches(key string) bool {
	if s.exact == nil || s.exact[key] {
		return true
	}
	i, ok := slices.BinarySearch(s.prefixes, key)
	return ok || i > 0 && strings.HasPrefix(key, s.prefixes[i-1])
}

func fieldRank(key string) int {
	switch key {
	case "_time":
		return 0
	case "_stream_id":
		return 1
	case "_stream":
		return 2
	case "_msg":
		return 3
	default:
		return 4
	}
}

// Explicit projection order survives stages which keep the selected columns.
// For newly generated names, use a stable fallback independent of map order.
func (p *parser) keyOrder() func(fields) []string {
	var position map[string]int
	if len(p.env.Columns) > 0 {
		position = make(map[string]int, len(p.env.Columns))
		for i, name := range p.env.Columns {
			position[name] = i + 1
		}
	}
	compare := func(a, b string) int {
		if len(position) > 0 {
			ai, bi := position[a], position[b]
			if ai == 0 && bi != 0 {
				return 1
			}
			if bi == 0 && ai != 0 {
				return -1
			}
			if ai != bi {
				return cmp.Compare(ai, bi)
			}
		}
		if n := cmp.Compare(fieldRank(a), fieldRank(b)); n != 0 {
			return n
		}
		return strings.Compare(a, b)
	}
	return func(f fields) []string {
		keys := slices.Collect(maps.Keys(f))
		// Logfmt includes explicitly projected empty columns as key=.
		// The sparse row itself stays unchanged for filters and JSON.
		if p.name == "pack_logfmt" {
			for name := range position {
				if _, exists := f[name]; !exists {
					keys = append(keys, name)
				}
			}
		}
		slices.SortFunc(keys, compare)
		return keys
	}
}

func uniqueColumns(names []string) []string {
	seen := make(map[string]bool, len(names))
	out := make([]string, 0, len(names))
	for _, name := range names {
		if !seen[name] {
			out = append(out, name)
			seen[name] = true
		}
	}
	return out
}

func projection(p *parser) ql.Stage {
	keep := p.name == "fields" || p.name == "keep"
	names := p.fieldList()
	sel := selectFields(names)
	apply := func(f fields, _ int) error {
		for key := range f {
			if sel.matches(key) != keep && !(p.env.PreserveBucket && key == "_time") {
				delete(f, key)
			}
		}
		return nil
	}
	stage := p.each(apply)
	stage.Project = func(f map[string]string) error { return apply(f, maxExpansion) }
	stage.DropsTime = !p.env.PreserveBucket && sel.matches("_time") != keep
	if keep && len(sel.prefixes) == 0 {
		stage.Columns = uniqueColumns(names)
		stage.Needs = slices.Clone(stage.Columns)
	} else if p.env.Columns != nil || !keep {
		// Don't leave removed names in a subsequent pack or CSV header.
		stage.Columns = []string{}
		for _, name := range p.env.Columns {
			if sel.matches(name) == keep {
				stage.Columns = append(stage.Columns, name)
			}
		}
	}
	return stage
}

func dropEmpty(p *parser) ql.Stage {
	stage := p.each(func(f fields, _ int) error {
		maps.DeleteFunc(f, func(_, v string) bool { return v == "" })
		if len(f) == 0 {
			return errDrop
		}
		return nil
	})
	// The schema is now different for every row. In particular, an old
	// projection must not reintroduce absent fields in pack_logfmt.
	stage.Columns = []string{}
	return stage
}

type mapping struct {
	src, dst string
	wildcard bool
}

func (op mapping) destination(suffix string) string {
	prefix, expand := strings.CutSuffix(op.dst, "*")
	if !op.wildcard || !expand {
		return op.dst
	}
	if prefix == "" && suffix == "" {
		return "_msg"
	}
	return prefix + suffix
}

// A copy appends new columns in source order. A move also removes its
// sources. Overwriting an existing destination retains its position.
func remapColumns(columns []string, ops []mapping, move bool) ([]string, error) {
	if len(columns) == 0 {
		return []string{}, nil
	}
	positions := make(map[string]int, len(columns))
	next := 0
	add := func(key string) {
		if _, ok := positions[key]; !ok {
			positions[key] = next
			next++
		}
	}
	ordered := func() []string {
		keys := make([]string, 0, len(positions))
		for key := range positions {
			keys = append(keys, key)
		}
		slices.SortFunc(keys, func(a, b string) int { return cmp.Compare(positions[a], positions[b]) })
		return keys
	}
	for _, key := range columns {
		add(key)
	}
	// Bound name expansion while compiling, including repeated renames.
	budget := maxInput
	for _, op := range ops {
		if op.src == op.dst {
			continue
		}
		if !op.wildcard {
			if move {
				delete(positions, op.src)
			}
			add(op.dst)
		} else {
			prefix := strings.TrimSuffix(op.src, "*")
			keys := ordered()
			if move {
				for _, key := range keys {
					if strings.HasPrefix(key, prefix) {
						delete(positions, key)
					}
				}
			}
			if !strings.HasSuffix(op.dst, "*") {
				add(op.dst)
			} else {
				for _, key := range keys {
					if suffix, ok := strings.CutPrefix(key, prefix); ok {
						to := op.destination(suffix)
						budget -= len(to)
						if len(to) > 4096 || budget < 0 {
							return nil, errBudget
						}
						add(to)
					}
				}
			}
		}
		if len(positions) > maxFields {
			return nil, errBudget
		}
	}
	return ordered(), nil
}

func rename(p *parser) ql.Stage {
	move := p.name == "mv" || p.name == "rename"
	orderedKeys := p.keyOrder()
	var ops []mapping
	dropsTime := false
	var wildcards int
	for {
		src := p.field()
		p.accept("as")
		dst := p.field()
		p.output(dst)
		if prefix, ok := strings.CutSuffix(dst, "*"); ok && strings.HasPrefix("_time", prefix) {
			p.writesTime = true
		}
		wild := strings.HasSuffix(src, "*")
		if wild {
			wildcards++
			if wildcards > 128 {
				p.fail(errors.New("too many wildcard mappings"))
			}
		}
		ops = append(ops, mapping{src, dst, wild})
		if move && (src == "_time" || wild && strings.HasPrefix("_time", strings.TrimSuffix(src, "*"))) {
			dropsTime = true
		}
		if dst == "_time" || wild && strings.HasSuffix(dst, "*") && strings.HasPrefix("_time", strings.TrimSuffix(dst, "*")) {
			dropsTime = false
		}
		if !p.accept(",") {
			break
		}
	}
	apply := func(f fields, budget int) error {
		for _, op := range ops {
			if op.src == op.dst {
				continue
			}
			if !op.wildcard {
				put(f, op.dst, f[op.src])
				if move {
					delete(f, op.src)
				}
				if len(f) > maxFields {
					return errBudget
				}
				continue
			}
			// A mapping sees the results of preceding mappings, but not
			// the names it generates itself (e.g. cp * as backup.*).
			prefix := strings.TrimSuffix(op.src, "*")
			dest, expand := strings.CutSuffix(op.dst, "*")
			changes := make(fields)
			if !expand {
				changes[dest] = ""
			}
			for _, key := range orderedKeys(f) {
				suffix, ok := strings.CutPrefix(key, prefix)
				if !ok {
					continue
				}
				to := op.destination(suffix)
				if len(to) > 4096 {
					return errBudget
				}
				budget -= len(to) + len(f[key])
				if budget < 0 {
					return errBudget
				}
				changes[to] = f[key]
				if move {
					delete(f, key)
				}
			}
			for k, v := range changes {
				put(f, k, v)
			}
			if len(f) > maxFields {
				return errBudget
			}
		}
		return nil
	}
	stage := p.each(apply)
	if p.err == nil {
		columns, err := remapColumns(p.env.Columns, ops, move)
		if err != nil {
			p.fail(err)
		}
		stage.Columns = columns
	}
	stage.Project = func(f map[string]string) error { return apply(f, maxExpansion) }
	stage.DropsTime = dropsTime
	return stage
}

func setStream(p *parser) ql.Stage {
	p.condition()
	p.replaceFloat("_stream")
	p.replaceFloat("_stream_id")
	sel := selectFields(p.fieldList())
	return p.each(func(f fields, _ int) error {
		keys := make([]string, 0, len(f))
		for k := range f {
			if sel.matches(k) {
				keys = append(keys, k)
			}
		}
		f["_stream"] = logdata.Stream(f, keys)
		delete(f, "_stream_id")
		return nil
	})
}

func timeAdd(p *parser) ql.Stage {
	offset, err := ql.Duration(p.word())
	if err != nil {
		p.fail(err)
	}
	key := p.at("at", "_time")
	p.replaceFloat(key)
	return p.each(func(f fields, _ int) error {
		stamp, err := time.Parse(time.RFC3339Nano, f[key])
		if err != nil {
			return nil
		}
		ns := stamp.UnixNano()
		d := int64(offset)
		if !time.Unix(0, ns).Equal(stamp) || d > 0 && ns > math.MaxInt64-d || d < 0 && ns < math.MinInt64-d {
			return errors.New("timestamp outside nanosecond range")
		}
		f[key] = logdata.FormatTime(ns + d)
		return nil
	})
}

func coalesce(p *parser) ql.Stage {
	orderedKeys := p.keyOrder()
	names := p.groupedFields()
	wildcards := 0
	for _, name := range names {
		if strings.HasSuffix(name, "*") {
			wildcards++
		}
	}
	if wildcards > 128 {
		p.fail(errors.New("too many wildcard candidates"))
	}
	fallback := ""
	if p.accept("default") {
		fallback = p.word()
	}
	dest := p.at("as", "_msg")
	p.output(dest)
	return p.each(func(f fields, _ int) error {
		var keys []string
		for _, name := range names {
			if prefix, wild := strings.CutSuffix(name, "*"); wild {
				if keys == nil {
					keys = orderedKeys(f)
				}
				for _, key := range keys {
					if strings.HasPrefix(key, prefix) && f[key] != "" {
						f[dest] = f[key]
						return nil
					}
				}
			} else if value := f[name]; value != "" {
				f[dest] = value
				return nil
			}
		}
		put(f, dest, fallback)
		return nil
	})
}
