package aggregate

import (
	"cmp"
	"container/heap"
	"fmt"
	"slices"
	"strings"

	"github.com/louis-co/open-vlogs/internal/ql"
)

// A bounded maximum heap keeps the lowest unique values even if a smaller
// value arrives after the limit has been reached.
type uniqueValues struct {
	seen   map[string]struct{}
	values []string
}

func (u uniqueValues) Len() int           { return len(u.values) }
func (u uniqueValues) Less(i, j int) bool { return compareValue(u.values[i], u.values[j]) > 0 }
func (u uniqueValues) Swap(i, j int)      { u.values[i], u.values[j] = u.values[j], u.values[i] }
func (u *uniqueValues) Push(v any)        { u.values = append(u.values, v.(string)) }
func (u *uniqueValues) Pop() any {
	n := len(u.values) - 1
	v := u.values[n]
	u.values = u.values[:n]
	return v
}

func compareValue(a, b string) int {
	if c := ql.CompareRank(a, b); c != 0 {
		return c
	}
	return cmp.Compare(a, b)
}

func (u *uniqueValues) add(r *run, v string, limit int) error {
	if _, ok := u.seen[v]; ok {
		return nil
	}
	if limit > 0 && u.Len() == limit {
		old := u.values[0]
		if compareValue(v, old) >= 0 {
			return nil
		}
		if err := r.reserve(int64(len(v) - len(old))); err != nil {
			return err
		}
		v = strings.Clone(v)
		delete(u.seen, old)
		u.values[0] = v
		heap.Fix(u, 0)
	} else {
		if err := r.reserve(80 + int64(len(v))); err != nil {
			return err
		}
		v = strings.Clone(v)
		if limit > 0 {
			heap.Push(u, v)
		} else {
			u.values = append(u.values, v)
		}
	}
	u.seen[v] = struct{}{}
	return nil
}

func (u *uniqueValues) result(r *run) (string, error) {
	if u == nil {
		return "[]", nil
	}
	slices.SortFunc(u.values, compareValue)
	if err := r.env.Context.Err(); err != nil {
		return "", err
	}
	return asJSON(u.values)
}

// Keep only the populated cells. A field can first appear late in the stream.
// Materialize absent cells in the final array, after applying its limit.
type columns struct {
	byName map[string][]cell
	size   int
}

type cell struct {
	row   int
	value string
}

func (c *columns) add(r *run, m *metric, fields map[string]string) error {
	if c.byName == nil {
		c.byName = make(map[string][]cell)
	}
	for _, f := range m.fields {
		if !f.prefix {
			if err := c.addCell(r, m, f.name, fields[f.name]); err != nil {
				return err
			}
			continue
		}
		for k, v := range fields {
			if !strings.HasPrefix(k, f.name) {
				continue
			}
			if err := m.trackColumn(r, k); err != nil {
				return err
			}
			if err := c.addCell(r, m, k, v); err != nil {
				return err
			}
		}
	}
	c.size++
	return nil
}

func (c *columns) addCell(r *run, m *metric, name, value string) error {
	if value == "" || m.limit > 0 && c.size >= m.limit {
		return nil
	}
	if _, ok := c.byName[name]; !ok {
		if err := r.reserve(100 + int64(len(name))); err != nil {
			return err
		}
	}
	if err := r.reserve(48 + int64(len(value))); err != nil {
		return err
	}
	c.byName[name] = append(c.byName[name], cell{c.size, strings.Clone(value)})
	return nil
}

func (c *columns) result(r *run, m *metric) (string, error) {
	if c == nil || len(m.columns) == 0 {
		return "[]", nil
	}
	width := len(m.columns)
	n := c.size * width
	if m.limit > 0 {
		n = min(n, m.limit)
	}
	if n < 0 || int64(n) > r.env.MaxBytes/24 {
		return "", fmt.Errorf("values exceeds memory budget (%d bytes): %w", r.env.MaxBytes, ql.ErrMemory)
	}
	if err := r.reserve(int64(n * 24)); err != nil {
		return "", err
	}
	out := make([]string, n)
	for j, name := range m.columns {
		if err := r.env.Context.Err(); err != nil {
			return "", err
		}
		for _, cell := range c.byName[name] {
			i := j*c.size + cell.row
			if len(r.groups) > 1 {
				i = cell.row*width + j
			}
			if i >= n {
				break
			}
			out[i] = cell.value
		}
	}
	return asJSON(out)
}

// row_min and row_max visit input columns in their first requested order
// across metrics, or in an earlier projection's order. row_any always sorts.
// Resolve this once, before the scan dependencies are sorted and compacted.
func (p *plan) orderRowLabels(input []string) {
	rank := make(map[string]int, len(input))
	for i, name := range input {
		if _, ok := rank[name]; !ok {
			rank[name] = i
		}
	}
	for _, m := range p.metrics {
		if m.kind != "row_min" && m.kind != "row_max" {
			continue
		}
		if input == nil {
			slices.Sort(m.columns)
			continue
		}
		slices.SortStableFunc(m.columns, func(a, b string) int {
			return cmp.Compare(rank[a], rank[b])
		})
	}
}

func projectedLabel(fields map[string]string, columns []string) string {
	var b strings.Builder
	b.WriteByte('{')
	for _, name := range columns {
		v := fields[name]
		if v == "" {
			continue
		}
		if b.Len() > 1 {
			b.WriteByte(',')
		}
		writeLabelString(&b, name)
		b.WriteByte(':')
		writeLabelString(&b, v)
	}
	b.WriteByte('}')
	return b.String()
}

// Escaping is part of label identity. The release escapes < and apostrophe,
// but leaves >, &, and Unicode line separators intact.
func writeLabelString(b *strings.Builder, s string) {
	const hex = "0123456789abcdef"
	b.WriteByte('"')
	for _, c := range s {
		switch c {
		case '"', '\\':
			b.WriteByte('\\')
			b.WriteByte(byte(c))
		case '\b':
			b.WriteString("\\b")
		case '\f':
			b.WriteString("\\f")
		case '\n':
			b.WriteString("\\n")
		case '\r':
			b.WriteString("\\r")
		case '\t':
			b.WriteString("\\t")
		default:
			if c < 0x20 || c == '<' || c == '\'' {
				b.WriteString("\\u00")
				b.WriteByte(hex[c>>4])
				b.WriteByte(hex[c&15])
			} else {
				b.WriteRune(c)
			}
		}
	}
	b.WriteByte('"')
}

func project(fields map[string]string, selected []field) (string, error) {
	if len(selected) == 0 || len(selected) == 1 && selected[0].prefix && selected[0].name == "" {
		if fields == nil {
			return "{}", nil
		}
		return asJSON(fields)
	}
	values := make(map[string]string, len(selected))
	for _, f := range selected {
		if f.prefix {
			for k, v := range fields {
				if v != "" && strings.HasPrefix(k, f.name) {
					values[k] = v
				}
			}
		} else if v := fields[f.name]; v != "" {
			values[f.name] = v
		}
	}
	return asJSON(values)
}

type object struct {
	body string
	keys []string
	seq  uint64
}

func (o object) size() int64 {
	n := 128 + int64(len(o.body)) + int64(len(o.keys))*16
	for _, k := range o.keys {
		n += int64(len(k))
	}
	return n
}

type objects struct {
	order   []sortField
	entries []object
	seq     uint64
}

func (o objects) Len() int           { return len(o.entries) }
func (o objects) Less(i, j int) bool { return o.compare(o.entries[i], o.entries[j]) > 0 }
func (o objects) Swap(i, j int)      { o.entries[i], o.entries[j] = o.entries[j], o.entries[i] }
func (o *objects) Push(v any)        { o.entries = append(o.entries, v.(object)) }
func (o *objects) Pop() any {
	n := len(o.entries) - 1
	v := o.entries[n]
	o.entries = o.entries[:n]
	return v
}

func (o *objects) compare(a, b object) int {
	for i, k := range o.order {
		c := ql.CompareRank(a.keys[i], b.keys[i])
		if c != 0 {
			if k.desc {
				return -c
			}
			return c
		}
	}
	return cmp.Compare(a.seq, b.seq)
}

func (o *objects) add(r *run, m *metric, fields map[string]string) error {
	full := m.limit > 0 && o.Len() >= m.limit
	if full && len(o.order) == 0 {
		return nil
	}
	x := object{seq: o.seq, keys: make([]string, len(o.order))}
	o.seq++
	for i, k := range o.order {
		x.keys[i] = fields[k.name]
	}
	if full && o.compare(x, o.entries[0]) >= 0 {
		return nil
	}
	var err error
	x.body, err = project(fields, m.fields)
	if err != nil {
		return err
	}
	size := x.size()
	if full {
		size -= o.entries[0].size()
	}
	// A sort may repeat one large input field many times. Borrow the
	// keys for comparison and sizing, then copy only the accepted state.
	if err := r.reserve(size); err != nil {
		return err
	}
	for i, key := range x.keys {
		x.keys[i] = strings.Clone(key)
	}
	if full {
		o.entries[0] = x
		heap.Fix(o, 0)
	} else {
		if m.limit > 0 && len(o.order) > 0 {
			heap.Push(o, x)
		} else {
			o.entries = append(o.entries, x)
		}
	}
	return nil
}

func (o *objects) result(r *run) (string, error) {
	if o == nil {
		return "[]", nil
	}
	if len(o.order) > 0 {
		slices.SortFunc(o.entries, o.compare)
	}
	var b strings.Builder
	b.WriteByte('[')
	for i, item := range o.entries {
		if err := r.env.Context.Err(); err != nil {
			return "", err
		}
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(item.body)
	}
	b.WriteByte(']')
	return b.String(), nil
}
