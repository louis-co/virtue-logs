package translate

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
)

type projection struct {
	source, name               string
	aggregate, bucket, compute string
}

func (p *parser) sql() string {
	q, columns := p.sqlSelect(false)
	for p.take("union") {
		p.need("all")
		other, keys := p.sqlSelect(true)
		if !slices.Equal(columns, keys) {
			p.fail("UNION ALL needs identical output columns")
		}
		p.warn("UNION ALL concatenates results by field name. Check ordering across branches.")
		q += " | union (" + other + ")"
	}
	return q
}

func (p *parser) sqlSelect(unionBranch bool) (string, []string) {
	aliases, aggregates := p.aliases, p.aggregates
	p.aliases = nil
	p.aggregates = nil
	defer func() { p.aliases = aliases; p.aggregates = aggregates }()
	p.need("select")
	distinct := p.take("distinct")
	var items []projection
	var columns []string
	hasStats := false
	if p.take("*") {
		columns = []string{"*"}
		if distinct {
			p.fail("DISTINCT requires an explicit list of columns")
		}
	} else {
		for {
			item := p.projection()
			if slices.Contains(columns, item.name) {
				p.fail("duplicate output %q, use distinct aliases", item.name)
			}
			items = append(items, item)
			columns = append(columns, item.name)
			hasStats = hasStats || item.aggregate != ""
			if !p.take(",") {
				break
			}
		}
	}
	p.need("from")
	if p.is("where") || p.is("order") || p.is("group") || p.is("having") || p.is("limit") || p.is("join") || p.is("select") {
		p.fail("expected a table name after FROM")
	}
	table := p.identifier()
	if p.table != "" && p.table != table {
		p.fail("multiple tables cannot share an inferred log scope")
	}
	p.table = table
	p.warn(fmt.Sprintf("FROM %s does not select a tenant or stream. Set the tenant and add a stream selector if the table represents only part of the data.", table))
	if p.is("join") || p.is("inner") || p.is("left") || p.is("right") || p.is("full") || p.is("cross") || p.is("as") || p.is(",") {
		p.fail("joins and table aliases require an explicit stream mapping")
	}
	filter := "*"
	if p.take("where") {
		filter = p.condition()
	}

	var groups []string
	var groupFields []string
	if p.take("group") {
		p.need("by")
		for {
			var key, source string
			switch {
			case p.peek().kind == 'n':
				i := p.ordinal(len(items))
				item := items[i]
				if item.source == "" {
					p.fail("GROUP BY must reference a field or time bucket")
				}
				key, source = item.groupKey(), item.source
			case p.bucketFunction():
				d := p.timeBucket()
				key, source = "_time:"+d, "_time"
			default:
				raw := p.identifier()
				source = p.sourceName(raw)
				key = field(source)
				for _, item := range items {
					if item.name == raw && item.source != "" {
						source = item.source
						key = item.groupKey()
						break
					}
				}
			}
			if slices.Contains(groupFields, source) {
				p.fail("duplicate GROUP BY field %q", source)
			}
			groups = append(groups, key)
			groupFields = append(groupFields, source)
			if !p.take(",") {
				break
			}
		}
	}

	p.aliases = map[string]string{}
	p.aggregates = map[string]string{}
	for _, name := range groupFields {
		p.aliases[name] = name
	}
	var measures, after []string
	for _, item := range items {
		if item.name != item.source && slices.Contains(groupFields, item.name) {
			p.fail("alias %q shadows a grouping field", item.name)
		}
		p.aliases[item.name] = item.name
		if item.source != "" {
			p.aliases[item.source] = item.source
		}
		if item.aggregate != "" {
			p.aggregates[item.aggregate] = item.name
			measures = append(measures, item.aggregate+" as "+field(item.name))
		} else {
			if item.bucket != "" && len(groups) == 0 {
				p.fail("time buckets must appear in GROUP BY")
			}
			if hasStats || len(groups) > 0 {
				if item.source == "" || !slices.Contains(groups, item.groupKey()) {
					p.fail("selected field %q must appear in GROUP BY", item.name)
				}
			}
			if item.compute != "" {
				after = append(after, item.compute+" as "+field(item.name))
			} else if item.source != item.name {
				after = append(after, "copy "+field(item.source)+" as "+field(item.name))
			}
		}
		for _, other := range items {
			if item.name == other.source && item.name != item.source {
				p.fail("alias %q shadows a selected source field", item.name)
			}
		}
	}
	if len(items) == 0 && len(groups) > 0 {
		p.fail("GROUP BY requires explicit output columns")
	}
	if distinct && (hasStats || len(groups) > 0) {
		p.fail("DISTINCT with aggregation is unsupported")
	}
	stages := []string{filter}
	if hasStats {
		stages = append(stages, stats(groups, strings.Join(measures, ", ")))
	} else if len(groups) > 0 {
		for _, key := range groups {
			if strings.HasPrefix(key, "_time:") {
				p.fail("time buckets need a measurement")
			}
		}
		stages = append(stages, "uniq by ("+strings.Join(groups, ", ")+")")
	}
	stages = append(stages, after...)
	if distinct {
		stages = append(stages, "uniq by ("+fields(columns)+")")
	}
	if p.take("having") {
		if !hasStats {
			p.fail("HAVING requires an aggregate")
		}
		stages = append(stages, "filter "+p.condition())
	}
	ordered := p.take("order")
	if ordered {
		p.need("by")
		var keys []string
		for {
			var name string
			if p.peek().kind == 'n' {
				name = columns[p.ordinal(len(items))]
			} else {
				name = p.conditionField()
			}
			if (hasStats || distinct || len(groups) != 0) && !slices.Contains(columns, name) && !slices.Contains(groupFields, name) {
				p.fail("unknown sort field %q after aggregation", name)
			}
			key := field(name)
			if p.take("desc") {
				key += " desc"
			} else {
				p.take("asc")
			}
			keys = append(keys, key)
			if !p.take(",") {
				break
			}
		}
		stages = append(stages, "sort by ("+strings.Join(keys, ", ")+")")
	}
	limit, offset := "", ""
	if p.take("limit") {
		limit = p.integer(true)
		if p.take(",") {
			p.fail("use LIMIT n OFFSET m")
		}
	}
	if p.take("offset") {
		offset = p.integer(false)
	}
	if (ordered || offset != "" || limit != "") && (unionBranch || p.is("union")) {
		p.fail("apply sorting and limits manually after UNION ALL")
	}
	if offset != "" && offset != "0" {
		stages = append(stages, "offset "+offset)
	}
	if limit != "" {
		stages = append(stages, "limit "+limit)
	}
	if len(items) > 0 && (!hasStats || len(after) > 0 || len(groups)+len(measures) != len(columns)) {
		stages = append(stages, "fields "+fields(columns))
	}
	return strings.Join(stages, " | "), columns
}
func (p *parser) ordinal(n int) int {
	value, _ := strconv.Atoi(p.integer(true))
	if value > n {
		p.fail("column number exceeds selected fields")
	}
	return value - 1
}
func (item projection) groupKey() string {
	if item.bucket != "" {
		return "_time:" + item.bucket
	}
	return field(item.source)
}
func (p *parser) bucketFunction() bool {
	return p.is("date_trunc") || p.is("time_bucket") || p.is("toStartOfMinute") || p.is("toStartOfHour") || p.is("toStartOfDay")
}
func (p *parser) timeBucket() string {
	kind := strings.ToLower(p.next().text)
	p.need("(")
	var duration string
	switch kind {
	case "date_trunc":
		unit := strings.ToLower(p.literal())
		duration = map[string]string{"second": "1s", "minute": "1m", "hour": "1h", "day": "1d", "month": "month", "year": "year"}[unit]
		if duration == "" {
			p.fail("unsupported DATE_TRUNC unit %q", unit)
		}
		p.need(",")
	case "time_bucket":
		duration = p.sqlInterval()
		p.need(",")
	default:
		duration = map[string]string{"tostartofminute": "1m", "tostartofhour": "1h", "tostartofday": "1d"}[kind]
	}
	if p.sourceName(p.identifier()) != "_time" {
		p.fail("time buckets require the event timestamp")
	}
	p.need(")")
	p.warn("Buckets use LogsQL time boundaries and omit intervals with no events. Check timezone and bucket alignment.")
	return duration
}
func (p *parser) projection() projection {
	var item projection
	switch {
	case p.bucketFunction():
		item.bucket = p.timeBucket()
		item.source = "_time"
		item.name = "bucket"
	case p.take("concat"):
		p.need("(")
		var b strings.Builder
		for {
			if p.peek().kind == 's' || p.peek().kind == 'q' {
				v, _ := p.value()
				if strings.Contains(v, "<") {
					p.fail("CONCAT literals containing < need manual format escaping")
				}
				b.WriteString(v)
			} else {
				b.WriteString("<" + p.sourceName(p.identifier()) + ">")
			}
			if !p.take(",") {
				break
			}
		}
		p.need(")")
		item.compute = "format " + quote(b.String())
	case p.peek().kind == 'i' && p.tokens[p.index+1].text == "(":
		item.name = strings.ToLower(p.peek().text)
		item.aggregate = p.sqlAggregate()
	default:
		item.source = p.sourceName(p.identifier())
		item.name = item.source
		if p.is("+") || p.is("-") || p.is("*") || p.is("/") || p.is("%") {
			parts := []string{field(item.source)}
			for p.is("+") || p.is("-") || p.is("*") || p.is("/") || p.is("%") {
				parts = append(parts, p.next().text)
				if p.peek().kind == 'n' {
					parts = append(parts, p.number())
				} else {
					parts = append(parts, field(p.sourceName(p.identifier())))
				}
			}
			item = projection{compute: "math " + strings.Join(parts, " ")}
			p.warn("Math uses LogsQL numeric conversion. Check division, missing fields and units.")
		}
	}
	if p.take("as") || !p.is("from") && (p.peek().kind == 'i' || p.peek().kind == 'q') {
		item.name = p.identifier()
	}
	if item.name == "" {
		p.fail("computed columns require an alias")
	}
	if item.name != item.source && (item.name == "_time" || item.name == "_stream" || item.name == "_stream_id" || item.name == "_msg") {
		p.fail("alias %q would replace a built-in field", item.name)
	}
	return item
}

func (p *parser) sqlAggregate() string {
	t := p.next()
	fn := strings.ToLower(t.text)
	p.need("(")
	var result string
	switch fn {
	case "count":
		switch {
		case p.take("*"):
			result = "count()"
		case p.take("distinct"):
			result = "count_uniq(" + field(p.sourceName(p.identifier())) + ")"
		case p.peek().kind == 'n':
			if p.number() != "1" {
				p.fail("use COUNT(*) to count rows")
			}
			result = "count()"
		default:
			result = "count(" + field(p.sourceName(p.identifier())) + ")"
		}
		if result != "count()" {
			p.warn("Counts of a field skip missing and empty values.")
		}
	case "count_if", "countif":
		result = "count() if (" + p.condition() + ")"
	case "sum", "min", "max", "avg", "median", "histogram", "stddev_pop", "sum_len":
		if fn == "stddev_pop" {
			fn = "stddev"
		}
		result = fn + "(" + field(p.sourceName(p.identifier())) + ")"
		if fn == "histogram" {
			p.warn("histogram() returns LogsQL logarithmic bins for nonnegative numeric values.")
		}
		if fn == "median" {
			p.warn(quantileWarning)
		}
	case "quantile":
		phi := p.probability()
		p.need(",")
		result = "quantile(" + phi + ", " + field(p.sourceName(p.identifier())) + ")"
		p.warn(quantileWarning)
	case "percentile_cont", "percentile_disc":
		phi := p.probability()
		p.need(")")
		p.need("within")
		p.need("group")
		p.need("(")
		p.need("order")
		p.need("by")
		result = "quantile(" + phi + ", " + field(p.sourceName(p.identifier())) + ")"
		p.take("asc")
		p.warn(quantileWarning)
	default:
		p.failAt(t.pos, "unsupported SQL function %q", t.text)
	}
	p.need(")")
	if p.take("filter") {
		if strings.Contains(result, " if (") {
			p.fail("duplicate aggregate condition")
		}
		p.need("(")
		p.need("where")
		result += " if (" + p.condition() + ")"
		p.need(")")
	}
	return result
}

const quantileWarning = "LogsQL quantiles select ranked values without SQL or Loki interpolation. Compare the result on a known sample."
