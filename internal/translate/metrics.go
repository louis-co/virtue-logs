package translate

import (
	"slices"
	"strconv"
	"strings"

	"github.com/louis-co/open-vlogs/internal/ql"
)

// A range function produces a per-stream series. An outer aggregation
// combines those series. Only distributive cases may safely skip that step.
func (p *parser) metric() string {
	if p.take("(") {
		q := p.metric()
		p.need(")")
		return q
	}
	if p.is("topk") || p.is("bottomk") {
		desc := p.take("topk")
		if !desc {
			p.need("bottomk")
		}
		p.need("(")
		n := p.integer(true)
		p.need(",")
		q := p.metric()
		p.need(")")
		order := "value"
		if desc {
			order += " desc"
		}
		return q + " | sort by (" + order + ") | limit " + n
	}
	var combine string
	var groups []string
	switch {
	case p.is("sum"), p.is("min"), p.is("max"), p.is("avg"), p.is("count"):
		combine = strings.ToLower(p.next().text)
		groups = p.grouping()
		p.need("(")
	}
	fn := strings.ToLower(p.identifier())
	p.need("(")
	var phi string
	if fn == "quantile_over_time" {
		phi = p.probability()
		p.need(",")
	}
	q := p.stream()
	p.need("[")
	if p.peek().kind != 'n' {
		p.fail("expected a fixed range duration")
	}
	window := p.interval(p.next().text)
	p.need("]")
	timeFilter := "_time:" + window
	if p.take("offset") {
		if p.peek().kind != 'n' {
			p.fail("expected a fixed offset duration")
		}
		timeFilter += " offset " + p.interval(p.next().text)
	}
	p.need(")")
	by := p.grouping()
	if combine != "" {
		p.need(")")
		if p.is("by") {
			if groups != nil {
				p.fail("duplicate aggregation grouping")
			}
			groups = p.grouping()
		}
	}
	var expr string
	needValue, additive := false, false
	switch fn {
	case "count_over_time":
		expr = "count()"
		additive = true
	case "rate":
		expr = "rate()"
		if q.unwrap != "" {
			expr = "rate_sum(" + q.unwrap + ")"
			needValue = true
		}
		additive = true
	case "bytes_over_time", "bytes_rate":
		expr = "sum_len(_msg)"
		additive = true
	case "first_over_time", "last_over_time":
		fn := map[string]string{"first_over_time": "field_min", "last_over_time": "field_max"}[fn]
		expr = fn + "(_time, " + q.unwrap + ")"
		needValue = true
	case "avg_over_time", "sum_over_time", "max_over_time", "min_over_time", "stddev_over_time":
		expr = strings.TrimSuffix(fn, "_over_time") + "(" + q.unwrap + ")"
		needValue = true
		additive = fn == "sum_over_time"
	case "quantile_over_time":
		expr = "quantile(" + phi + ", " + q.unwrap + ")"
		needValue = true
		p.warn(quantileWarning)
	default:
		p.fail("unsupported LogQL metric function %q", fn)
	}
	if needValue != (q.unwrap != "") {
		p.fail("%s has an incompatible or missing unwrap stage", fn)
	}
	if by != nil && !needValue {
		p.fail("apply by(...) to an outer aggregation for %s", fn)
	}
	if by == nil {
		by = []string{"_stream"}
	}
	if combine == "sum" && additive && len(by) == 1 && by[0] == "_stream" {
		by = groups
		combine = ""
	} else if combine != "" {
		for _, key := range groups {
			if slices.Contains(by, key) {
				continue
			}
			if !slices.Contains(by, "_stream") {
				p.fail("outer group field %q was removed by the inner aggregation", key)
			}
			by = append(by, key)
		}
	}
	if slices.Contains(by, "_stream") && (q.parsed || len(q.pipes) > 0) {
		p.warn("Grouped by the stored _stream. Parsed and reformatted labels do not create new streams. Group by explicit fields if needed.")
	}
	p.warn("The range filter evaluates one lookback window. For a chart, check the request step and interval instead of assuming overlapping Loki windows.")
	query := timeFilter + " " + q.render() + " | " + stats(by, expr+" as value")
	if fn == "bytes_rate" {
		d, _ := ql.Duration(window)
		query += " | math value / " + strconv.FormatFloat(d.Seconds(), 'f', -1, 64) + " as value"
	}
	if combine != "" {
		query += " | " + stats(groups, combine+"(value) as value")
	}
	return query
}

func (p *parser) grouping() []string {
	if p.is("without") {
		p.fail("without(...) requires a complete stream label inventory")
	}
	if !p.take("by") {
		return nil
	}
	p.need("(")
	names := []string{}
	for {
		label := field(p.label())
		if label == "value" {
			p.fail("group label value conflicts with the generated metric name")
		}
		if slices.Contains(names, label) {
			p.fail("duplicate group label %q", label)
		}
		names = append(names, label)
		if !p.take(",") {
			break
		}
	}
	p.need(")")
	return names
}
