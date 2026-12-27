package transform

import (
	"encoding/json"
	"errors"
	"io"
	"iter"
	"maps"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/cespare/xxhash/v2"
	"github.com/louis-co/open-vlogs/internal/ql"
)

func measure(p *parser) ql.Stage {
	var src string
	if p.grouped() {
		sub := p.nested()
		src = sub.field()
		p.done(sub)
	} else {
		src = p.field()
	}
	dst := p.optionalField("as", "_msg")
	p.output(dst)
	return p.each(func(f fields, _ int) error {
		value := f[src]
		switch p.name {
		case "json_array_len":
			items, err := arrayValues(value)
			if err != nil {
				return err
			}
			f[dst] = strconv.Itoa(len(items))
		case "hash":
			// Only integers through 53 bits can round trip exactly through
			// the floating-point math stage and common JSON clients.
			f[dst] = strconv.FormatUint(xxhash.Sum64String(value)&((1<<53)-1), 10)
		default:
			f[dst] = strconv.Itoa(len(value))
		}
		return nil
	})
}

func makeArray(p *parser) ql.Stage {
	sep := ""
	if p.name == "split" {
		sep = p.word()
	}
	src := p.optionalField("from", "_msg", "as", "drop_duplicates")
	dst := p.optionalField("as", src, "drop_duplicates")
	p.output(dst)
	unique := p.name == "unpack_words" && p.accept("drop_duplicates")
	return p.each(func(f fields, budget int) error {
		var items iter.Seq[string]
		if p.name == "split" {
			items = strings.SplitSeq(f[src], sep)
		} else {
			items = strings.FieldsFuncSeq(f[src], func(r rune) bool { return r != '_' && !unicode.IsLetter(r) && !unicode.IsDigit(r) })
		}
		var seen map[string]bool
		if unique {
			seen = map[string]bool{}
		}
		var b strings.Builder
		b.WriteByte('[')
		n := 0
		for item := range items {
			if unique && seen[item] {
				continue
			}
			if len(item) > budget-b.Len() || n >= maxElements {
				return errBudget
			}
			if unique {
				seen[item] = true
			}
			if n > 0 {
				b.WriteByte(',')
			}
			b.WriteString(quoteJSON(item))
			if b.Len() >= budget {
				return errBudget
			}
			n++
		}
		b.WriteByte(']')
		f[dst] = b.String()
		return nil
	})
}

func arrayConcat(p *parser) ql.Stage {
	sep := ""
	if len(p.tokens) > 0 && !p.has("from") && !p.has("as") {
		sep = p.word()
	}
	src := p.optionalField("from", "_msg", "as")
	dst := p.optionalField("as", src)
	p.output(dst)
	return p.each(func(f fields, budget int) error {
		values, err := arrayValues(f[src])
		if err != nil {
			return err
		}
		for i, value := range values {
			if i != 0 {
				budget -= len(sep)
			}
			budget -= len(value)
			if budget < 0 {
				return errBudget
			}
		}
		put(f, dst, strings.Join(values, sep))
		return nil
	})
}

// Decode string elements once. Preserve other JSON values in compact form so
// a following unpack_json, unroll or math pipe can work with each element.
func arrayValues(s string) ([]string, error) {
	if len(s) > maxExpansion {
		return nil, errBudget
	}
	s = strings.TrimSpace(s)
	if !strings.HasPrefix(s, "[") || !strings.HasSuffix(s, "]") {
		return nil, nil
	}
	r := objectReader{d: json.NewDecoder(strings.NewReader(s)), input: s}
	r.d.UseNumber()
	if _, err := r.d.Token(); err != nil {
		return nil, nil
	}
	var items []string
	for r.d.More() {
		if len(items) >= maxElements {
			return nil, errBudget
		}
		t, err := r.d.Token()
		if err != nil {
			return nil, nil
		}
		var value string
		switch v := t.(type) {
		case nil:
			value = "null"
		case bool:
			value = strconv.FormatBool(v)
		case json.Number:
			value = v.String()
		case string:
			value = v
		case json.Delim:
			value, err = r.compact(1)
			if err == errBudget {
				return nil, err
			}
			if err != nil {
				return nil, nil
			}
		}
		items = append(items, value)
	}
	if _, err := r.d.Token(); err != nil {
		return nil, nil
	}
	if _, err := r.d.Token(); err != io.EOF {
		return nil, nil
	}
	return items, nil
}

func unroll(p *parser) ql.Stage {
	p.condition()
	p.accept("by")
	var names []string
	if p.grouped() {
		names = p.groupedFields()
	} else {
		names = p.fieldList()
	}
	unique := make(map[string]bool)
	columns := names[:0]
	for _, name := range names {
		p.output(name)
		if strings.HasSuffix(name, "*") {
			p.fail(errors.New("unroll requires exact field names"))
		}
		if !unique[name] {
			columns = append(columns, name)
			unique[name] = true
		}
	}
	return ql.Stage{Apply: func(rows []ql.Row) ([]ql.Row, error) {
		if err := p.env.Context.Err(); err != nil {
			return nil, err
		}
		var out []ql.Row
		remaining := p.env.MaxBytes
		for _, row := range rows {
			if err := p.env.Context.Err(); err != nil {
				return nil, err
			}
			if len(row.Fields) > maxFields || int64(row.Size()) > min(p.env.MaxBytes, maxExpansion) {
				return nil, errBudget
			}
			if p.match != nil && !p.match(row) {
				remaining -= int64(row.Size())
				if remaining < 0 {
					return nil, errBudget
				}
				out = append(out, row)
				continue
			}
			arrays := make([][]string, len(columns))
			// Empty and malformed arrays still produce one sparse row.
			count := 1
			total := 0
			for i, name := range columns {
				values, err := arrayValues(row.Fields[name])
				if err != nil {
					return nil, err
				}
				total += len(values)
				if total > maxElements {
					return nil, errBudget
				}
				arrays[i] = values
				count = max(count, len(values))
				delete(row.Fields, name)
			}
			// Reserve the repeated fields before cloning anything. Include
			// map entry overhead to keep many small rows within the budget.
			base := int64(row.Size() + len(row.Fields)*32)
			if count > 1 {
				base += 64
			}
			if base > remaining/int64(count) || count*len(columns) > maxElements*16 {
				return nil, errBudget
			}
			for i := 0; i < count; i++ {
				if err := p.env.Context.Err(); err != nil {
					return nil, err
				}
				item := row
				if i+1 < count {
					item.Fields = maps.Clone(row.Fields)
				}
				remaining -= base
				for j, values := range arrays {
					if len(values) > i && values[i] != "" {
						remaining -= int64(len(columns[j]) + len(values[i]) + 36)
						if remaining < 0 {
							return nil, errBudget
						}
						item.Fields[columns[j]] = values[i]
					}
				}
				if remaining < 0 {
					return nil, errBudget
				}
				if unique["_time"] {
					item.Time = 0
					if ts, err := time.Parse(time.RFC3339Nano, item.Fields["_time"]); err == nil {
						item.Time = ts.UnixNano()
					}
				}
				out = append(out, item)
			}
		}
		return out, nil
	}}
}
