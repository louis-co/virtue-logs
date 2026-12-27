package transform

import (
	"fmt"
	"slices"
	"strings"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
)

// BindPacking runs once after all explicit stages have been compiled. Packing
// observes column selection, but must never narrow the scan or expose hidden
// source fields. Only the packer's local key order and empty slots change.
func BindPacking(stages []ql.Stage, hidden []string) {
	for i, s := range stages {
		if s.BindPack != nil {
			s.BindPack(stages[:i], stages[i+1:], hidden)
		}
	}
}

// With exact selections on both sides, the release reads surviving output
// fields first, then remaining pack inputs. A wildcard instead depends on the
// physical block schema, which a sparse row cannot supply.
func sourcePackKeys(requested []string, dst string, before, after []ql.Stage, hidden []string) (keys []string, empty bool) {
	kept := make(fields, len(requested))
	for _, k := range requested {
		kept[k] = ""
	}
	delete(kept, dst)
	var projection []string
following:
	for _, s := range after {
		switch s.Name {
		case "fields", "keep":
			if projection == nil {
				if s.Needs == nil {
					return nil, false
				}
				projection = s.Needs
			}
		case "del", "delete", "drop", "rm":
		case "limit", "head", "offset", "skip", "sample", "drop_empty_fields", "sort", "order":
			continue
		default:
			// A later transform may consume any surviving column.
			break following
		}
		if s.Project == nil || s.Project(kept) != nil {
			return nil, false
		}
	}
	if projection == nil {
		return nil, false
	}
	visible := make(fields, len(requested))
	for _, k := range requested {
		if !logdata.Matches(hidden, k) {
			visible[k] = ""
		}
	}
	empty = true
	for _, s := range before {
		switch s.Name {
		case "del", "delete", "drop", "rm":
			if s.Project == nil || s.Project(visible) != nil {
				return nil, false
			}
		case "drop_empty_fields":
			empty = false
		case "limit", "head", "offset", "skip", "sample", "filter", "sort", "order":
		default:
			return nil, false
		}
	}
	// Removing a whole prefix can leave just an exact selection. Hiding
	// one name under a prefix still leaves an unknown source schema.
	for k := range visible {
		if strings.HasSuffix(k, "*") {
			return nil, false
		}
	}
	keys = make([]string, 0, len(visible))
	for _, k := range projection {
		_, survives := kept[k]
		if _, ok := visible[k]; survives && ok {
			keys = append(keys, k)
			delete(visible, k)
		}
	}
	for _, k := range requested {
		if _, ok := visible[k]; ok {
			keys = append(keys, k)
		}
	}
	return keys, empty
}

// A bare star selects every column once. Otherwise each matching selector
// writes a copy, including repeated names and overlapping prefixes.
func packSelection(p *parser) ([]string, func(string) int) {
	all := func(string) int { return 1 }
	if !p.accept("fields") {
		return nil, all
	}
	sub := p.nested()
	for _, tok := range sub.tokens {
		switch tok[0] {
		case '"', '\'', '`':
			continue
		}
		bare := strings.TrimSuffix(tok, "*")
		if strings.HasPrefix(tok, "!") || bare == "-" || strings.Contains(bare, "*") {
			p.fail(fmt.Errorf("invalid pack selector %q", tok))
		}
	}
	names := sub.fieldList()
	p.done(sub)
	if slices.Contains(names, "*") {
		return nil, all
	}
	exact := make(map[string]int)
	var prefixes []string
	for _, name := range names {
		if prefix, ok := strings.CutSuffix(name, "*"); ok {
			prefixes = append(prefixes, prefix)
		} else {
			exact[name]++
		}
	}
	return uniqueColumns(names), func(key string) int {
		n := exact[key]
		for _, prefix := range prefixes {
			if strings.HasPrefix(key, prefix) {
				n++
			}
		}
		return n
	}
}

func pack(p *parser) ql.Stage {
	requested, copies := packSelection(p)
	dst := p.optionalField("as", "_msg")
	p.output(dst)
	asJSON := p.name == "pack_json"
	orderedKeys := p.keyOrder()
	includeEmpty := len(p.env.Columns) > 0
	var fixed []string
	if p.env.Columns == nil && !slices.ContainsFunc(requested, func(k string) bool { return strings.HasSuffix(k, "*") }) {
		fixed = requested
	}
	stage := p.each(func(f fields, budget int) error {
		var b strings.Builder
		if asJSON {
			b.WriteByte('{')
		}
		keys := fixed
		if keys == nil {
			keys = orderedKeys(f)
		}
		for _, key := range keys {
			value := f[key]
			if value == "" && (asJSON || !includeEmpty) {
				continue
			}
			for range copies(key) {
				if err := writePackedField(&b, key, value, asJSON, budget); err != nil {
					return err
				}
			}
		}
		if asJSON {
			b.WriteByte('}')
		}
		put(f, dst, b.String())
		return nil
	})
	if !includeEmpty {
		stage.BindPack = func(before, after []ql.Stage, hidden []string) {
			// Dropping empty values preserves the relative order of an
			// explicit projection, but no longer reserves missing slots.
			if n := len(before); n >= 2 && before[n-1].Name == "drop_empty_fields" {
				prev := before[n-2]
				if (prev.Name == "fields" || prev.Name == "keep") && prev.Needs != nil {
					fixed = prev.Needs
					return
				}
			}
			if requested != nil {
				fixed, includeEmpty = sourcePackKeys(requested, dst, before, after, hidden)
			}
		}
	}
	return stage
}

func writePackedField(b *strings.Builder, key, value string, asJSON bool, budget int) error {
	if len(value)+len(key) > budget-b.Len() {
		return errBudget
	}
	if asJSON {
		if b.Len() > 1 {
			b.WriteByte(',')
		}
		name := quoteJSONBounded(key, budget-b.Len())
		if name == "" {
			return errBudget
		}
		b.WriteString(name)
		b.WriteByte(':')
		value = quoteJSONBounded(value, budget-b.Len())
		if value == "" {
			return errBudget
		}
	} else {
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(key)
		b.WriteByte('=')
		if strings.IndexFunc(value, func(r rune) bool { return r <= ' ' || r == '"' || r == '\\' }) >= 0 {
			value = quoteJSONBounded(value, budget-b.Len())
			if value == "" {
				return errBudget
			}
		}
	}
	if len(value) > budget-b.Len() {
		return errBudget
	}
	b.WriteString(value)
	return nil
}
