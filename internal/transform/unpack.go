package transform

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/ql"
)

// These flags have different behavior when a source contains a non-empty
// value for an existing column. Keep checks the old value, skip the new one.
type overwrite byte

const (
	replaceValue overwrite = iota
	keepOriginal
	skipEmpty
)

func (p *parser) policy() overwrite {
	if p.accept("keep_original_fields") {
		return keepOriginal
	}
	if p.accept("skip_empty_results") {
		return skipEmpty
	}
	return replaceValue
}

func (mode overwrite) set(f fields, key, v string) {
	if mode == keepOriginal && f[key] != "" || mode == skipEmpty && v == "" {
		return
	}
	put(f, key, v)
}

func (p *parser) optionalField(keyword, fallback string, reserved ...string) string {
	if p.accept(keyword) {
		return p.field()
	}
	if len(p.tokens) == 0 {
		return fallback
	}
	for _, s := range reserved {
		if p.has(s) {
			return fallback
		}
	}
	return p.field()
}

func unpack(p *parser) ql.Stage {
	p.condition()
	src := p.optionalField("from", "_msg", "offset", "fields", "preserve_keys", "result_prefix", "keep_original_fields", "skip_empty_results")
	zone := time.Local
	var sel selector
	if p.name == "unpack_syslog" {
		if p.accept("offset") {
			d, err := ql.Duration(p.word())
			if err != nil {
				p.fail(err)
			} else if d <= -24*time.Hour || d >= 24*time.Hour {
				p.fail(errors.New("syslog timezone offset outside one day"))
			} else {
				zone = time.FixedZone("", int(d/time.Second))
			}
		}
	} else if p.accept("fields") {
		sel = selectFields(p.groupedFields())
	}
	var preserve map[string]bool
	if p.name == "unpack_json" && p.accept("preserve_keys") {
		preserve = make(map[string]bool)
		for _, key := range p.groupedFields() {
			if strings.HasSuffix(key, "*") {
				p.fail(errors.New("preserve_keys requires exact field names"))
			}
			preserve[key] = true
		}
	}
	prefix := ""
	if p.accept("result_prefix") {
		prefix = p.word()
		if len(prefix) > 4096 {
			p.fail(errors.New("result prefix too long"))
		}
	}
	for key := range sel.exact {
		p.output(prefix + key)
	}
	mode := p.policy()
	return p.each(func(f fields, budget int) error {
		text := f[src]
		var values fields
		var err error
		if len(text) > maxExpansion {
			return errBudget
		}
		switch p.name {
		case "unpack_json":
			values, err = parseJSON(text, preserve, budget)
		case "unpack_logfmt":
			values, err = parseLogfmt(text)
		case "unpack_syslog":
			if text != "" {
				values = ingest.ParseSyslog(text, p.env.Now, zone)
			}
		}
		if err != nil {
			return err
		}
		// Exact requests include a result slot even when parsing failed.
		// Prefixes only touch matching fields which were actually found.
		for key := range sel.exact {
			if _, ok := values[key]; !ok {
				mode.set(f, prefix+key, "")
			}
		}
		for key, v := range values {
			if !sel.matches(key) {
				continue
			}
			if len(prefix)+len(key) > 4096 {
				return errBudget
			}
			budget -= len(prefix) + len(key) + len(v)
			if budget < 0 {
				return errBudget
			}
			mode.set(f, prefix+key, v)
		}
		return nil
	})
}

// Keep raw arrays and preserved objects in sender key order and use numbers
// verbatim. Decoding directly into map[string]any would discard both.
type objectReader struct {
	d         *json.Decoder
	input     string
	preserve  map[string]bool
	values    fields
	remaining int
	nodes     int
}

func parseJSON(s string, preserve map[string]bool, budget int) (fields, error) {
	if s == "" {
		return nil, nil
	}
	d := json.NewDecoder(strings.NewReader(s))
	d.UseNumber()
	if token, err := d.Token(); err != nil || token != json.Delim('{') {
		return nil, nil
	}
	r := objectReader{d: d, input: s, preserve: preserve, values: make(fields), remaining: budget}
	err := r.object("", 1)
	if err == errBudget {
		return nil, err
	}
	if err != nil {
		return nil, nil
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, nil
	}
	return r.values, nil
}

func (r *objectReader) object(prefix string, depth int) error {
	if depth > 64 {
		return errBudget
	}
	for r.d.More() {
		r.nodes++
		if r.nodes > maxElements {
			return errBudget
		}
		tok, err := r.d.Token()
		if err != nil {
			return err
		}
		k, ok := tok.(string)
		if !ok {
			return errors.New("expected object key")
		}
		if len(prefix)+len(k) > 4096 {
			return errBudget
		}
		key := prefix + k
		t, err := r.d.Token()
		if err != nil {
			return err
		}
		var value string
		switch v := t.(type) {
		case nil:
			continue
		case string:
			value = v
		case bool:
			value = strconv.FormatBool(v)
		case json.Number:
			value = v.String()
		case json.Delim:
			if v == '{' && !r.preserve[key] {
				if err := r.object(key+".", depth+1); err != nil {
					return err
				}
				continue
			}
			value, err = r.compact(depth)
			if err != nil {
				return err
			}
		}
		if key != "" {
			r.remaining -= len(key) + len(value)
			if r.remaining < 0 || len(r.values) >= maxFields {
				return errBudget
			}
			r.values[key] = value
		}
	}
	_, err := r.d.Token()
	return err
}

func (r *objectReader) compact(depth int) (string, error) {
	start := r.d.InputOffset() - 1
	for level := 1; level > 0; {
		r.nodes++
		if level+depth > 64 || r.nodes > maxElements {
			return "", errBudget
		}
		t, err := r.d.Token()
		if err != nil {
			return "", err
		}
		switch t {
		case json.Delim('{'), json.Delim('['):
			level++
		case json.Delim('}'), json.Delim(']'):
			level--
		}
	}
	raw := r.input[start:r.d.InputOffset()]
	if len(raw) > maxExpansion {
		return "", errBudget
	}
	var b bytes.Buffer
	err := json.Compact(&b, []byte(raw))
	return b.String(), err
}

// quotedPrefix consumes one quoted value without requiring the rest of a
// log line to be valid syntax. It also supports the raw backtick form.
func quotedPrefix(s string) (value, rest string, ok bool) {
	if len(s) < 2 || s[0] != '"' && s[0] != '\'' && s[0] != 96 {
		return "", s, false
	}
	for i := 1; i < len(s); i++ {
		if s[i] == '\\' && s[0] != 96 {
			i++
			continue
		}
		if s[i] == s[0] {
			v, err := ql.Unquote(s[:i+1])
			if err != nil {
				return "", s, false
			}
			return v, s[i+1:], true
		}
	}
	return "", s, false
}

func parseLogfmt(s string) (fields, error) {
	out := make(fields)
	for s != "" {
		s = strings.TrimLeft(s, " ")
		if s == "" {
			break
		}
		i := strings.IndexAny(s, " =")
		if i < 0 {
			i = len(s)
		}
		if i > 4096 {
			return nil, errBudget
		}
		k := s[:i]
		s = s[i:]
		v := ""
		if strings.HasPrefix(s, "=") {
			s = s[1:]
			if value, tail, ok := quotedPrefix(s); ok {
				v, s = value, tail
				if s != "" && s[0] != ' ' {
					s = ""
				}
			} else {
				v, s, _ = strings.Cut(s, " ")
			}
		}
		if k != "" {
			out[k] = v
		}
		if len(out) > maxFields {
			return nil, errBudget
		}
	}
	return out, nil
}
