package cluster

import (
	"context"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/predicate"
	"github.com/louis-co/open-vlogs/internal/ql"
)

const vlInterval = `[0-9]+(?:\.[0-9]{1,9})?(?:ns|ms|s|m|h|d|w)?`

var (
	vlStatsTime = regexp.MustCompile(`^_time:(` + vlInterval + `)(?: offset (-?` + vlInterval + `))?$`)
	vlStatsCall = regexp.MustCompile(`^(count|count_empty|sum_len|sum|avg|min|max)\(([^()]+)\)$`)
)

// Admit only reductions with a known v5 intermediate representation.
func compileVLStats(ctx context.Context, raw string, bounds ql.Filter, ns int64, remaining int) *vlStatsPlan {
	if ctx.Err() != nil {
		return nil
	}
	p := &vlStatsPlan{}
	used := make(map[string]bool)
	exprs := raw
	if by, ok := strings.CutPrefix(raw, "by ("); ok {
		var group string
		group, exprs, ok = strings.Cut(by, ") ")
		if !ok {
			return nil
		}
		for part := range strings.SplitSeq(group, ",") {
			part = strings.TrimSpace(part)
			name := strings.Trim(part, `"`)
			if !vlStatsName(part) {
				if !p.timeGroup(part, bounds) {
					return nil
				}
				name = "_time"
			}
			if len(p.groups) >= ql.MaxCountFields || used[name] {
				return nil
			}
			p.groups = append(p.groups, name)
			used[name] = true
		}
	}
	metrics, err := ql.Split(exprs, ',')
	if err != nil || len(metrics) > ql.MaxCountFields {
		return nil
	}
	for _, metric := range metrics {
		parts, err := ql.Split(metric, ' ')
		if err != nil || len(parts) != 3 && len(parts) != 5 {
			return nil
		}
		m, ok := parseVLStatsCall(parts[0])
		if !ok {
			return nil
		}
		alias := parts[len(parts)-1]
		expression := strings.Join(parts[:len(parts)-2], " ")
		if parts[len(parts)-2] != "as" || !vlStatsName(alias) && alias != strconv.Quote(expression) {
			return nil
		}
		m.name, err = ql.Unquote(alias)
		if err != nil || used[m.name] {
			return nil
		}
		used[m.name] = true
		if len(parts) == 5 {
			if parts[1] != "if" || !strings.HasPrefix(parts[2], "(") || !strings.HasSuffix(parts[2], ")") {
				return nil
			}
			expr := parts[2][1 : len(parts[2])-1]
			terms, err := ql.Split(expr, ' ')
			remaining -= len(terms)
			if err != nil || len(terms) == 0 || remaining < 0 {
				return nil
			}
			for _, term := range terms {
				if !vlSimpleTerm(term) {
					return nil
				}
			}
			f, err := predicate.Compile(expr, ql.Env{Context: ctx, Now: time.Unix(0, ns).UTC()})
			if err != nil || f.Match == nil {
				return nil
			}
			m.match = f.Match
		}
		p.metrics = append(p.metrics, m)
	}
	return p
}

func vlStatsName(raw string) bool {
	return vlFieldName.MatchString(raw) || len(raw) >= 3 && raw[0] == '"' && raw[len(raw)-1] == '"' && vlFieldName.MatchString(raw[1:len(raw)-1])
}

func (p *vlStatsPlan) timeGroup(raw string, bounds ql.Filter) bool {
	m := vlStatsTime.FindStringSubmatch(raw)
	if m == nil {
		return false
	}
	// hits uses durations, stats_query_range uses integer nanoseconds.
	// Stay within exact integer range and avoid overflowing shifted times.
	const maxNS = float64(vlReadWindow)
	step, ok := ql.Number(m[1])
	if !ok || step < 1 || step > maxNS || step != math.Trunc(step) {
		return false
	}
	p.step = time.Duration(step)
	if m[2] == "" {
		return true
	}
	offset, ok := ql.Number(m[2])
	p.offset = time.Duration(offset)
	return ok && math.Abs(offset) <= maxNS && offset == math.Trunc(offset) &&
		int64(offset) >= -bounds.Start && int64(offset) <= math.MaxInt64-bounds.End
}

func parseVLStatsCall(call string) (vlStatsMetric, bool) {
	var metric vlStatsMetric
	if call == "rate()" || call == "count(*)" {
		metric.kind, _, _ = strings.Cut(call, "(")
		return metric, true
	}
	m := vlStatsCall.FindStringSubmatch(call)
	if m == nil {
		return metric, false
	}
	metric.kind = m[1]
	fields := strings.Split(m[2], ",")
	numeric := m[1] == "sum" || m[1] == "avg" || m[1] == "min" || m[1] == "max"
	if len(fields) > ql.MaxCountFields || numeric && len(fields) != 1 {
		return metric, false
	}
	for _, field := range fields {
		field = strings.TrimSpace(field)
		if !vlStatsName(field) {
			return metric, false
		}
		// The release can use a different representation of system fields.
		name := strings.Trim(field, `"`)
		if (numeric || m[1] == "sum_len") && (name == "_time" || name == "_stream" || name == "_stream_id") {
			return metric, false
		}
		if !slices.Contains(metric.fields, name) {
			metric.fields = append(metric.fields, name)
		}
	}
	return metric, true
}
