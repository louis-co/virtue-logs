// Package transform compiles the row transformation pipes of LogsQL.
package transform

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/ql"
)

const (
	maxFields    = 4096
	maxTokens    = 8192
	maxInput     = 1 << 20
	maxExpansion = 64 << 20
	maxElements  = 1 << 16
)

// Keep recognition and compilation in the same registry so an unsupported
// pipe cannot be silently interpreted as a filter.
var compilers = map[string]func(*parser) ql.Stage{
	"math": calculate, "eval": calculate,
	"replace": replace, "replace_regexp": replace, "collapse_nums": collapse,
	"split": makeArray, "unpack_words": makeArray, "json_array_concat": arrayConcat, "unroll": unroll,
	"hash": measure, "len": measure, "json_array_len": measure,
	"format": format, "pack_json": pack, "pack_logfmt": pack, "decolorize": decolorize,
	"extract": extract, "extract_regexp": extractRegexp,
	"unpack_json": unpack, "unpack_logfmt": unpack, "unpack_syslog": unpack,
	"fields": projection, "keep": projection, "delete": projection,
	"del": projection, "rm": projection, "drop": projection,
	"rename": rename, "mv": rename, "copy": rename, "cp": rename,
	"drop_empty_fields": dropEmpty, "set_stream_fields": setStream,
	"time_add": timeAdd, "coalesce": coalesce,
}

func keyword(text string) (string, string) {
	s := strings.TrimSpace(text)
	i := strings.IndexAny(s, " \r\n\t(")
	if i < 0 {
		i = len(s)
	}
	return strings.ToLower(s[:i]), strings.TrimSpace(s[i:])
}

// Recognizes reports whether text starts with the name or alias of a
// transformation stage. Compile checks the arguments.
func Recognizes(text string) bool {
	name, _ := keyword(text)
	return compilers[name] != nil
}

func Compile(text string, env ql.Env) (ql.Stage, error) {
	if len(text) > maxInput {
		return ql.Stage{}, errors.New("transform is too long")
	}
	name, args := keyword(text)
	fn := compilers[name]
	if fn == nil {
		return ql.Stage{}, fmt.Errorf("unknown transformation %q", name)
	}
	if env.Context == nil {
		env.Context = context.Background()
	}
	if err := env.Context.Err(); err != nil {
		return ql.Stage{}, err
	}
	if env.Now.IsZero() {
		env.Now = time.Now()
	}
	if env.MaxBytes <= 0 {
		env.MaxBytes = 256 << 20
	}
	p := &parser{name: name, env: env, raw: args}
	p.tokens, p.err = tokenize(args)
	if p.err != nil {
		return ql.Stage{}, fmt.Errorf("%s: %w", name, p.err)
	}
	stage := fn(p)
	p.finish()
	if p.err != nil {
		return ql.Stage{}, fmt.Errorf("%s: %w", name, p.err)
	}
	stage.Name = name
	stage.WritesTime = p.writesTime
	var err error
	stage.FloatColumns, err = p.floatColumns(stage)
	if err != nil {
		return ql.Stage{}, err
	}
	if len(p.outputs) != 0 && stage.Columns == nil {
		stage.Columns = uniqueColumns(slices.Concat(env.Columns, p.outputs))
		if len(stage.Columns) > maxFields {
			return ql.Stage{}, errBudget
		}
	}
	return stage, nil
}

// Quoted strings and parenthesized groups stay intact. A filter or function
// argument list is parsed only by the code responsible for that syntax.
func tokenize(s string) ([]string, error) {
	var out []string
	for len(s) > 0 {
		if len(out) >= maxTokens {
			return nil, errors.New("too many arguments")
		}
		n := 0
		switch s[0] {
		case ' ', '\t', '\r', '\n':
			s = s[1:]
			continue
		case ',', ')':
			if s[0] == ')' {
				return nil, errors.New("unexpected ')'")
			}
			n = 1
		case '(', '"', '\'', 96:
			group := s[0] == '('
			depth := 0
			var quote byte
			for n < len(s) {
				c := s[n]
				n++
				if quote != 0 {
					if c == '\\' && quote != 96 && n < len(s) {
						n++
						continue
					}
					if c == quote {
						quote = 0
					}
				} else {
					switch c {
					case '"', '\'', 96:
						quote = c
					case '(', '[':
						depth++
					case ')', ']':
						depth--
					}
				}
				if depth > 128 {
					return nil, errors.New("too many nested groups")
				}
				if depth == 0 && quote == 0 {
					break
				}
			}
			if quote != 0 || depth != 0 || group && s[n-1] != ')' {
				return nil, errors.New("unterminated string or group")
			}
			if !group && n < len(s) && s[n] == '*' {
				n++
			}
		default:
			n = strings.IndexAny(s, " \r\n\t,()\"'\x60")
			if n < 0 {
				n = len(s)
			}
		}
		out = append(out, s[:n])
		s = s[n:]
	}
	return out, nil
}

type parser struct {
	name, raw  string
	env        ql.Env
	tokens     []string
	err        error
	match      func(ql.Row) bool
	writesTime bool
	outputs    []string
	replaced   []string
}

// Propagate types once at compile time. Rows retain the same canonical
// strings used for output, with no per-row type table or numeric parsing.
func (p *parser) floatColumns(stage ql.Stage) (map[string]bool, error) {
	input := p.env.FloatColumns
	switch stage.Name {
	case "math", "eval":
		out := maps.Clone(input)
		if out == nil {
			out = make(map[string]bool, len(stage.Metrics))
		}
		for _, name := range stage.Metrics {
			out[name] = true
		}
		if len(out) > maxFields {
			return nil, errBudget
		}
		return out, nil
	case "split", "unpack_words", "unpack_json", "unpack_logfmt", "unpack_syslog", "unroll":
		// These stages materialize the whole row as strings.
		return nil, nil
	}
	if stage.Project != nil && len(input) != 0 {
		// Apply the same ordered mappings as the row, including overwrites.
		roles := make(fields, len(input))
		for _, name := range p.env.Columns {
			roles[name] = "string"
		}
		for name := range input {
			roles[name] = "float"
		}
		if err := stage.Project(roles); err != nil {
			return nil, err
		}
		out := make(map[string]bool, len(input))
		for name, role := range roles {
			if role == "float" {
				out[name] = true
			}
		}
		return out, nil
	}
	if len(p.replaced) == 0 {
		return input, nil
	}
	out := maps.Clone(input)
	for _, name := range p.replaced {
		delete(out, name)
	}
	return out, nil
}

func (p *parser) replaceFloat(name string) {
	// A conditional assignment can also introduce a string. Only mark
	// columns whose type is known for the entire pipeline stage.
	if p.env.FloatColumns[name] {
		p.replaced = append(p.replaced, name)
	}
}

// Chart endpoints need to know about possible writes before reading rows.
// Checking the output value alone would miss conditional writes and no-ops.
func (p *parser) output(name string) {
	p.replaceFloat(name)
	if name == "_time" {
		p.writesTime = true
	}
	// Extend a known projection in assignment order. Dynamic unpackers
	// emit keys in payload order and may not emit any columns at all.
	if name != "" && len(p.env.Columns) > 0 && p.match == nil && !strings.HasPrefix(p.name, "unpack_") {
		p.outputs = append(p.outputs, name)
	}
}

func (p *parser) fail(err error) {
	if p.err == nil {
		p.err = err
	}
}

func (p *parser) finish() {
	if len(p.tokens) > 0 {
		p.fail(fmt.Errorf("unexpected argument %q", p.tokens[0]))
	}
}

func (p *parser) has(s string) bool {
	return len(p.tokens) > 0 && strings.EqualFold(p.tokens[0], s)
}

func (p *parser) accept(s string) bool {
	if !p.has(s) {
		return false
	}
	p.tokens = p.tokens[1:]
	return true
}

func (p *parser) grouped() bool {
	return len(p.tokens) > 0 && p.tokens[0][0] == '('
}

func (p *parser) group() string {
	if !p.grouped() {
		p.fail(errors.New("expected '(...)'"))
		return ""
	}
	token := p.tokens[0]
	p.tokens = p.tokens[1:]
	return strings.TrimSpace(token[1 : len(token)-1])
}

func (p *parser) nested() *parser {
	sub := &parser{env: p.env, raw: p.group()}
	sub.tokens, sub.err = tokenize(sub.raw)
	return sub
}

func (p *parser) done(sub *parser) {
	sub.finish()
	if sub.err != nil {
		p.fail(sub.err)
	}
}

func (p *parser) word() string {
	if len(p.tokens) == 0 || p.has(",") || p.grouped() {
		p.fail(errors.New("expected a value"))
		return ""
	}
	s := p.tokens[0]
	p.tokens = p.tokens[1:]
	suffix := ""
	if len(s) > 1 && (s[0] == '"' || s[0] == '\'' || s[0] == 96) && s[len(s)-1] == '*' {
		suffix = "*"
		s = s[:len(s)-1]
	}
	v, err := ql.Unquote(s)
	if err != nil {
		p.fail(err)
	}
	return v + suffix
}

func (p *parser) field() string {
	v := p.word()
	if len(v) > 4096 {
		p.fail(errors.New("field name too long"))
	}
	if v == "" {
		return "_msg"
	}
	return v
}

func (p *parser) at(keyword, fallback string) string {
	if p.accept(keyword) {
		return p.field()
	}
	return fallback
}

func (p *parser) fieldList() []string {
	var names []string
	for {
		names = append(names, p.field())
		if !p.accept(",") {
			break
		}
	}
	return names
}

func (p *parser) groupedFields() []string {
	sub := p.nested()
	v := sub.fieldList()
	p.done(sub)
	return v
}

func (p *parser) condition() {
	if !p.accept("if") {
		return
	}
	expr := p.group()
	if expr == "" {
		p.fail(errors.New("expected a non-empty filter"))
		return
	}
	if p.env.Compile == nil {
		p.fail(errors.New("conditional stage requires a filter compiler"))
		return
	}
	f, err := p.env.Compile(expr)
	if err != nil {
		p.fail(err)
		return
	}
	if f.Match == nil {
		p.fail(errors.New("empty filter"))
		return
	}
	p.match = f.Match
}

var errDrop = errors.New("drop empty row")
var errBudget = errors.New("transformation exceeds output size limit")

type fields = map[string]string
type rowFunc func(fields, int) error

// All ordinary transforms are row-local. Ownership of each batch is
// transferred to the stage by the pipeline, including the field maps.
func (p *parser) each(fn rowFunc) ql.Stage {
	return ql.Stage{Apply: func(rows []ql.Row) ([]ql.Row, error) {
		if err := p.env.Context.Err(); err != nil {
			return nil, err
		}
		out := rows[:0]
		remaining := p.env.MaxBytes
		for _, r := range rows {
			if err := p.env.Context.Err(); err != nil {
				return nil, err
			}
			if r.Fields == nil {
				r.Fields = make(fields)
			}
			if len(r.Fields) > maxFields || r.Size() > maxExpansion {
				return nil, errBudget
			}
			if p.match == nil || p.match(r) {
				prev := r.Fields["_time"]
				if err := fn(r.Fields, int(min(remaining, maxExpansion))); err != nil {
					if err == errDrop {
						continue
					}
					return nil, fmt.Errorf("%s: %w", p.name, err)
				}
				if next := r.Fields["_time"]; next != prev {
					if t, err := time.Parse(time.RFC3339Nano, next); err == nil {
						r.Time = t.UnixNano()
					} else {
						r.Time = 0
					}
				}
			}
			size := r.Size()
			remaining -= int64(size)
			if len(r.Fields) > maxFields || size > maxExpansion || remaining < 0 {
				return nil, errBudget
			}
			out = append(out, r)
		}
		clear(rows[len(out):])
		return out, nil
	}}
}

// Empty values use the storage layer's sparse representation. Reads of
// absent fields and empty strings are equivalent in expressions.
func put(f fields, k, v string) {
	if v == "" {
		delete(f, k)
	} else {
		f[k] = v
	}
}
