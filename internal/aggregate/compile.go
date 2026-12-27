// Package aggregate implements LogsQL reductions and time-ordered annotations.
package aggregate

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"github.com/louis-co/open-vlogs/internal/ql"
)

const (
	maxExpressions = 256
	maxQueryBytes  = 1 << 20
	defaultBudget  = 128 << 20
)

type plan struct {
	name    string
	env     ql.Env
	keys    []groupKey
	metrics []metric
	seconds float64
}

type metric struct {
	kind, name, source string
	fields             []field
	columnSet          map[string]bool
	columns            []string
	phi                float64
	phiLiteral         string
	limit, offset      int
	order              []sortField
	filter             *ql.Filter
	columnStddev       bool
}

type field struct {
	name   string
	prefix bool
}
type sortField struct {
	name string
	desc bool
}

func statsFunction(s string) bool {
	switch s {
	case "any", "avg", "count", "count_empty", "count_uniq", "count_uniq_hash", "field_max", "field_min", "histogram", "json_values", "max", "median", "min", "quantile", "rate", "rate_sum", "row_any", "row_max", "row_min", "stddev", "sum", "sum_len", "uniq_values", "values":
		return true
	}
	return false
}

// Recognizes intentionally leaves first/last as ordinary sort pipes outside
// running_stats and total_stats. A parenthesized filter is not a stats pipe.
func Recognizes(text string) bool {
	c := cursor(strings.TrimSpace(text))
	if c.take("stats") || c.take("running_stats") || c.take("total_stats") {
		return true
	}
	by := c.take("by")
	if strings.HasPrefix(string(c), "(") {
		if _, err := c.group(); err != nil {
			return by
		}
	} else if by {
		return false
	}
	word := c.word()
	return statsFunction(strings.ToLower(word)) && strings.HasPrefix(string(c), "(")
}

// Compile returns a stateful, single-use stage. Call Apply once per input
// batch, then Finish to emit the groups or annotated windows.
func Compile(text string, env ql.Env) (ql.Stage, error) {
	if len(text) > maxQueryBytes {
		return ql.Stage{}, fmt.Errorf("aggregate expression exceeds 1 MiB")
	}
	if env.Context == nil {
		env.Context = context.Background()
	}
	if err := env.Context.Err(); err != nil {
		return ql.Stage{}, err
	}
	if env.MaxBytes <= 0 {
		env.MaxBytes = defaultBudget
	}
	p := &plan{name: "stats", env: env, seconds: 1}
	if env.Start != 0 && env.End > env.Start {
		p.seconds = (float64(env.End/1e9) - float64(env.Start/1e9)) + (float64(env.End%1e9)-float64(env.Start%1e9))/1e9
	}
	if err := p.parse(ql.Clean(text)); err != nil {
		return ql.Stage{}, fmt.Errorf("%s: %w", p.name, err)
	}
	return p.stage(), nil
}

func (p *plan) parse(text string) error {
	c := cursor(strings.TrimSpace(text))
	switch {
	case c.take("total_stats"):
		p.name = "total_stats"
	case c.take("running_stats"):
		p.name = "running_stats"
	default:
		c.take("stats")
	}
	by := c.take("by")
	if by || strings.HasPrefix(string(c), "(") {
		raw, err := c.group()
		if err != nil {
			return fmt.Errorf("expected by (field, ...): %w", err)
		}
		keys, err := parseKeys(raw, p.name == "stats")
		if err != nil {
			return err
		}
		p.keys = keys
	}
	if p.name == "stats" && p.env.Step > 0 {
		// The range API's step takes precedence over an explicit _time bucket.
		p.keys = slices.DeleteFunc(p.keys, func(k groupKey) bool { return k.name == "_time" })
		p.keys = append([]groupKey{{name: "_time", step: p.env.Step, offset: p.env.Offset}}, p.keys...)
	}
	if len(p.keys) > maxExpressions {
		return fmt.Errorf("too many group keys")
	}
	used := make(map[string]bool)
	for _, k := range p.keys {
		if p.name == "stats" {
			used[k.name] = true
			if k.name == "_time" && k.step > 0 {
				p.seconds = k.step.Seconds()
			}
		}
	}
	parts, err := ql.Split(string(c), ',')
	if err != nil {
		return err
	}
	for _, part := range parts {
		if err := p.env.Context.Err(); err != nil {
			return err
		}
		ms, err := p.parseMetric(cursor(part))
		if err != nil {
			return err
		}
		for _, m := range ms {
			if used[m.name] {
				return fmt.Errorf("duplicate result name or group key %q", m.name)
			}
			if len(p.metrics) >= maxExpressions {
				return fmt.Errorf("more than %d aggregate expressions", maxExpressions)
			}
			m.prepareFields()
			m.columnStddev = m.kind == "stddev" && len(m.fields) > 1 && len(p.keys) == 0 && m.filter == nil &&
				!slices.ContainsFunc(m.fields, func(f field) bool { return f.prefix })
			p.metrics = append(p.metrics, m)
			used[m.name] = true
		}
	}
	return nil
}

// Selectors denote the union of matching columns, even if a prefix also
// covers another selector. Resolve overlaps after generating the display name.
func (m *metric) prepareFields() {
	fields := make([]field, 0, len(m.fields))
	for i, f := range m.fields {
		covered := false
		for j, other := range m.fields {
			if (f == other && j < i) || (f != other && other.prefix && strings.HasPrefix(f.name, other.name)) {
				covered = true
				break
			}
		}
		if !covered {
			fields = append(fields, f)
		}
	}
	m.fields = fields
	switch m.kind {
	case "row_max", "row_min", "row_any":
		// Only exact projections have a fixed set of columns. Leave whole
		// rows and prefix matches on the existing map-based path.
		for _, f := range fields {
			if f.prefix {
				return
			}
		}
		for _, f := range fields {
			m.columns = append(m.columns, f.name)
		}
		if m.kind == "row_any" {
			slices.Sort(m.columns)
		}
	case "values", "min", "median", "quantile":
		for _, f := range fields {
			if f.prefix {
				if m.columnSet == nil {
					m.columnSet = make(map[string]bool)
				}
			} else {
				m.columns = append(m.columns, f.name)
			}
		}
	}
}

// Track sparse prefix matches across batches and groups. Empty cells count
// toward rank and minimum, even if another group introduced the column.
func (m *metric) trackColumn(r *run, name string) error {
	if m.columnSet == nil || m.columnSet[name] {
		return nil
	}
	if err := r.reserve(80 + int64(len(name))); err != nil {
		return err
	}
	m.columnSet[name] = true
	m.columns = append(m.columns, name)
	return nil
}

func (p *plan) parseMetric(c cursor) ([]metric, error) {
	kind := strings.ToLower(c.word())
	window := p.name != "stats"
	if window {
		switch kind {
		case "count", "first", "last", "min", "max", "sum":
		default:
			return nil, fmt.Errorf("unknown %s function %q", p.name, kind)
		}
	} else if !statsFunction(kind) {
		return nil, fmt.Errorf("unknown aggregate function %q", kind)
	}
	args, err := c.group()
	if err != nil {
		return nil, fmt.Errorf("%s: %w", kind, err)
	}
	m := metric{kind: kind}
	if err := m.arguments(args); err != nil {
		return nil, fmt.Errorf("%s: %w", kind, err)
	}
	if kind == "json_values" && (c.take("sort") || c.take("order")) {
		c.take("by")
		raw, err := c.group()
		if err != nil {
			return nil, fmt.Errorf("json_values sort: %w", err)
		}
		m.order, err = parseOrder(raw)
		if err != nil {
			return nil, err
		}
	}
	switch kind {
	case "count_uniq", "count_uniq_hash", "values", "uniq_values", "json_values":
		if c.take("limit") {
			m.limit, err = c.uint()
			if err != nil {
				return nil, fmt.Errorf("limit: %w", err)
			}
		}
	case "first", "last":
		if c.take("offset") {
			m.offset, err = c.uint()
			if err != nil {
				return nil, fmt.Errorf("offset: %w", err)
			}
		}
	}
	condition := ""
	if !window && c.take("switch") {
		raw, err := c.group()
		if err != nil {
			return nil, err
		}
		if c != "" {
			return nil, fmt.Errorf("unexpected text after switch")
		}
		return p.parseSwitch(m, raw)
	}
	if !window && c.take("if") {
		expr, err := c.group()
		if err != nil {
			return nil, err
		}
		m.filter, err = p.condition(expr)
		if err != nil {
			return nil, err
		}
		condition = " if (" + expr + ")"
	}
	if c != "" {
		m.name, err = c.alias()
		if err != nil {
			return nil, err
		}
	} else {
		m.name = m.canonical() + condition
	}
	return []metric{m}, nil
}

func (m *metric) arguments(raw string) error {
	parts, err := commaList(raw)
	if err != nil {
		return err
	}
	if m.kind == "quantile" {
		if len(parts) == 0 {
			return fmt.Errorf("missing percentile fraction")
		}
		m.phiLiteral = parts[0]
		literal := strings.TrimPrefix(m.phiLiteral, "-")
		if literal == "" || literal[0] == '.' || literal[len(literal)-1] == '.' || strings.Trim(literal, "0123456789.") != "" {
			return fmt.Errorf("expected a decimal fraction")
		}
		phi, err := strconv.ParseFloat(m.phiLiteral, 64)
		if err != nil || math.IsNaN(phi) || phi < 0 || phi > 1 {
			return fmt.Errorf("fraction must be between 0 and 1")
		}
		m.phi = phi
		parts = parts[1:]
	}
	if m.kind == "median" {
		m.phi = 0.5
	}
	for _, expr := range parts {
		f, err := parseField(expr)
		if err != nil {
			return err
		}
		m.fields = append(m.fields, f)
	}
	n := len(m.fields)
	switch m.kind {
	case "any", "histogram", "first", "last":
		if n != 1 || m.fields[0].prefix {
			return fmt.Errorf("expected one field without a wildcard")
		}
	case "field_min", "field_max":
		if n != 2 || m.fields[0].prefix || m.fields[1].prefix {
			return fmt.Errorf("expected a selector field and a return field")
		}
		m.source, m.fields = m.fields[0].name, m.fields[1:]
	case "row_min", "row_max":
		if n == 0 || m.fields[0].prefix {
			return fmt.Errorf("expected a selector field")
		}
		m.source, m.fields = m.fields[0].name, m.fields[1:]
	case "count_uniq", "count_uniq_hash":
		if n == 0 {
			return fmt.Errorf("expected at least one field")
		}
		for _, f := range m.fields {
			if f.prefix {
				return fmt.Errorf("distinct counts require explicit field names")
			}
		}
	case "rate":
		if n != 0 {
			return fmt.Errorf("rate takes no arguments")
		}
	}
	if n == 0 && m.kind != "rate" {
		m.fields = []field{{prefix: true}}
	}
	return nil
}

func parseField(text string) (field, error) {
	prefix := strings.HasSuffix(text, "*")
	if prefix {
		text = strings.TrimSpace(strings.TrimSuffix(text, "*"))
	}
	if text == "" && prefix {
		return field{prefix: true}, nil
	}
	v, err := identifier(text)
	if err != nil {
		return field{}, err
	}
	return field{name: v, prefix: prefix}, nil
}

func (p *plan) condition(text string) (*ql.Filter, error) {
	if p.env.Compile == nil {
		return nil, fmt.Errorf("filter compiler unavailable for conditional aggregation")
	}
	f, err := p.env.Compile(text)
	if err != nil {
		return nil, fmt.Errorf("conditional aggregation: %w", err)
	}
	if f.Match == nil {
		return nil, fmt.Errorf("filter returned no predicate")
	}
	return &f, nil
}

// Cases are independent. An event that matches two filters contributes to
// both. The default condition is the complement of their union.
func (p *plan) parseSwitch(m metric, raw string) ([]metric, error) {
	parts, err := commaList(raw)
	if err != nil {
		return nil, err
	}
	if len(parts) == 0 {
		return nil, fmt.Errorf("empty switch")
	}
	var out []metric
	var conditions []*ql.Filter
	defaultIndex := -1
	for _, part := range parts {
		c := cursor(part)
		item := m
		switch {
		case c.take("default"):
			if defaultIndex >= 0 {
				return nil, fmt.Errorf("duplicate default in switch")
			}
			defaultIndex = len(out)
		case c.take("case") || c.take("if"):
			expr, err := c.group()
			if err != nil {
				return nil, err
			}
			item.filter, err = p.condition(expr)
			if err != nil {
				return nil, err
			}
			conditions = append(conditions, item.filter)
		default:
			return nil, fmt.Errorf("switch expects case, if, or default")
		}
		item.name, err = c.alias()
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	if defaultIndex >= 0 {
		out[defaultIndex].filter = &ql.Filter{Fields: []string{}, Match: func(r ql.Row) bool {
			for _, f := range conditions {
				if f.Match(r) {
					return false
				}
			}
			return true
		}}
	}
	return out, nil
}

func (p *plan) stage() ql.Stage {
	r := &run{plan: p, byKey: make(map[string]*group)}
	s := ql.Stage{Name: p.name, ChangesOrder: true, Apply: r.apply, Finish: r.finish}
	if r.needsStreams() {
		s.Numeric = r
	}
	if p.additive() {
		s.Counts = r
	}
	if r.acceptsColumns() {
		s.ConsumeColumns = r.consumeColumns
		if r.scalarCount() {
			s.ConsumeCount = r.consumeCount
		}
		if r.supportsTimeGroups() {
			groups := &groupedTimes{run: r}
			s.TimeGroups = &ql.TimeGroupReducer{Consume: groups.consumeBlock, Finish: groups.finishTimes}
			s.ConsumeColumns = r.consumeTimeGroups
		}
	} else if t, ok := r.timeCounts("_time"); ok {
		s.ConsumeColumns = t.direct
	}
	var needs []string
	all := false
	for _, key := range p.keys {
		if p.name == "stats" {
			s.Groups = append(s.Groups, key.name)
			s.Columns = append(s.Columns, key.name)
		} else {
			s.WindowKeys = append(s.WindowKeys, key.name)
		}
		needs = append(needs, key.name)
	}
	s.DropsTime = p.name == "stats" && !slices.Contains(s.Groups, "_time")
	orderRows, orderSums := false, false
	for _, m := range p.metrics {
		if p.name == "stats" {
			s.Columns = append(s.Columns, m.name)
			if (m.kind == "sum" || m.kind == "rate_sum") && len(m.fields) > 1 {
				orderSums = true
			}
		}
		if strings.HasPrefix(m.kind, "row_") {
			s.Groups = append(s.Groups, m.name)
		} else {
			s.Metrics = append(s.Metrics, m.name)
		}
		if m.kind == "histogram" {
			s.Histograms = append(s.Histograms, m.name)
		}
		if len(m.fields) == 0 && strings.HasPrefix(m.kind, "row_") {
			all = true
		}
		for _, f := range m.fields {
			if !f.prefix {
				needs = append(needs, f.name)
			} else if !(f.name == "" && (m.kind == "count" || m.kind == "count_empty")) {
				all = true
			}
		}
		if m.source != "" {
			// The return fields establish input order before the selector.
			needs = append(needs, m.source)
			if len(m.columns) > 1 {
				orderRows = true
			}
		}
		for _, f := range m.order {
			needs = append(needs, f.name)
		}
		if m.filter != nil {
			if m.filter.Fields == nil {
				all = true
			}
			needs = append(needs, m.filter.Fields...)
		}
	}
	if orderRows || orderSums {
		input := needs[len(p.keys):]
		if orderSums {
			r.orderSumInputs(input)
		}
		if orderRows {
			if all {
				input = nil
			}
			p.orderRowLabels(input)
		}
		s.BindPack = func(before, _ []ql.Stage, _ []string) {
			for i := len(before) - 1; i >= 0; i-- {
				prev := before[i]
				if prev.Columns == nil {
					continue
				}
				if (prev.Name == "fields" || prev.Name == "keep") && prev.Needs != nil {
					if orderSums {
						r.orderSumInputs(prev.Needs)
					}
					if orderRows {
						p.orderRowLabels(prev.Needs)
					}
				}
				break
			}
		}
	}
	if p.name == "stats" && !all {
		// Stream boundaries determine constant-column and per-row numeric
		// semantics, even when a different metric forces the row fallback.
		// This is a scan dependency, never a user-selected metric operand.
		if r.needsStreams() {
			needs = append(needs, "_stream")
		}
		if len(needs) == 0 {
			needs = []string{"_time"}
		}
		slices.Sort(needs)
		s.Needs = slices.Compact(needs)
	}
	return s
}

func (m metric) canonical() string {
	args := make([]string, 0, len(m.fields)+1)
	if m.kind == "quantile" {
		args = append(args, m.phiLiteral)
	}
	if m.source != "" {
		args = append(args, quoteName(m.source))
	}
	for _, f := range m.fields {
		if f.prefix && f.name == "" {
			if m.kind != "row_min" && m.kind != "row_max" && m.kind != "quantile" {
				args = append(args, "*")
			}
			continue
		}
		s := quoteName(f.name)
		if f.prefix {
			s += "*"
		}
		args = append(args, s)
	}
	result := m.kind + "(" + strings.Join(args, ", ") + ")"
	if len(m.order) > 0 {
		var keys []string
		for _, key := range m.order {
			s := quoteName(key.name)
			if key.desc {
				s += " desc"
			}
			keys = append(keys, s)
		}
		result += " sort by (" + strings.Join(keys, ", ") + ")"
	}
	if m.limit > 0 {
		result += " limit " + strconv.Itoa(m.limit)
	}
	if m.offset > 0 {
		result += " offset " + strconv.Itoa(m.offset)
	}
	return result
}

func quoteName(s string) string {
	lower := strings.ToLower(s)
	if statsFunction(lower) {
		return strconv.Quote(s)
	}
	switch lower {
	case "i", "and", "or", "not", "by", "as", "if", "limit", "offset", "stats", "sort", "in", "filter", "where", "fields", "first", "last":
		return strconv.Quote(s)
	}
	for _, r := range s {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_' {
			return strconv.Quote(s)
		}
	}
	return s
}

func parseOrder(raw string) ([]sortField, error) {
	keys, err := commaList(raw)
	if err != nil {
		return nil, err
	}
	if len(keys) == 0 {
		return nil, fmt.Errorf("empty sort list")
	}
	var result []sortField
	for _, key := range keys {
		parts, err := ql.Split(key, ' ')
		if err != nil || len(parts) < 1 || len(parts) > 2 {
			return nil, fmt.Errorf("invalid sort field %q", key)
		}
		name, err := identifier(parts[0])
		if err != nil {
			return nil, err
		}
		desc := len(parts) > 1 && strings.EqualFold(parts[1], "desc")
		if len(parts) > 1 && !desc && !strings.EqualFold(parts[1], "asc") {
			return nil, fmt.Errorf("invalid sort direction")
		}
		result = append(result, sortField{name, desc})
	}
	return result, nil
}
