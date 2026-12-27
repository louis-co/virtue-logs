package search

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
)

// The HTTP APIs count whole buckets. Round the implicit time filter before
// compilation so nested queries share the same interval and the planner
// charges the complete scan to MaxTimeRange. Explicit LogsQL predicates and
// server policy filters remain independent, narrower constraints.
func alignTimeBounds(r *Request, api string, v url.Values) error {
	if api == "hits" || api == "stats_query_range" {
		// The explorer needs the first and last partial buckets to match the
		// exact rows visible in its table. Keep whole buckets for existing
		// API clients, including Grafana and Perses.
		exact, err := boolParam(v, "exact_time_range", false)
		if err != nil {
			return err
		}
		if exact {
			return nil
		}
	}
	if v.Get("step") == "" || api == "tail" || r.Start != 0 && r.End != 0 && r.Start >= r.End {
		return nil
	}
	step, err := ql.Duration(v.Get("step"))
	if api == "hits" || api == "stats_query_range" {
		// Preserve clients which pass Prometheus-style numeric seconds.
		step, err = stepArg(v)
		if err != nil {
			return err
		}
	}
	if err != nil || step <= 0 {
		return nil
	}
	var offset time.Duration
	if raw := v.Get("offset"); raw != "" && api != "query" {
		if api == "hits" || api == "stats_query_range" {
			offset, err = durationParam(raw)
		} else {
			offset, err = ql.Duration(raw)
		}
		if err != nil {
			offset = 0
		}
	}
	d := int64(step)
	if r.Start != 0 {
		delta := ql.BucketRemainder(r.Start, step, offset)
		if r.Start < math.MinInt64+delta {
			return errors.New("aligned start outside timestamp range")
		}
		if r.Start-delta != 0 {
			r.Start -= delta
		}
	}
	if r.End != 0 {
		if x := ql.BucketRemainder(r.End, step, offset); x > 0 {
			delta := d - x
			if r.End > math.MaxInt64-delta {
				return errors.New("aligned end outside timestamp range")
			}
			if r.End+delta != 0 {
				r.End += delta
			}
		}
	}
	return nil
}

func stepArg(v url.Values) (time.Duration, error) {
	d, err := durationParam(v.Get("step"))
	if err != nil || d <= 0 {
		return 0, errors.New("step must be a positive duration")
	}
	return d, nil
}

func validateWindow(stage ql.Stage, labels []string) error {
	for _, key := range stage.WindowKeys {
		if !slices.Contains(labels, key) {
			return fmt.Errorf("%s partition field %q is not a series label", stage.Name, key)
		}
	}
	// Totals can span multiple series. Running calculations must keep
	// them separate, but normally accumulate across time buckets.
	if stage.Name == "running_stats" {
		for _, label := range labels {
			if label != "_time" && !slices.Contains(stage.WindowKeys, label) {
				return fmt.Errorf("running_stats must group by series label %q", label)
			}
		}
	}
	return nil
}

func validateSeries(stages []ql.Stage, ranged bool) error {
	last := -1
	for i, stage := range stages {
		if stage.Name == "stats" {
			last = i
		}
	}
	for i, stage := range stages {
		if i < last {
			if ranged && stage.Name != "stats" && (stage.ChangesOrder || stage.DropsTime || stage.WritesTime ||
				slices.Contains([]string{"time_add", "sample", "limit", "head", "offset", "skip", "join", "union"}, stage.Name)) {
				return fmt.Errorf("range statistics cannot follow %s", stage.Name)
			}
			continue
		}
		switch stage.Name {
		case "stats", "running_stats", "total_stats", "filter", "math", "eval", "format", "sort", "order", "first", "last",
			"fields", "keep", "delete", "del", "rm", "drop", "rename", "mv", "copy", "cp":
		case "limit", "head", "offset", "skip":
			if ranged {
				return fmt.Errorf("range statistics require sort before %s", stage.Name)
			}
		default:
			return fmt.Errorf("unsupported %s after stats for a time series", stage.Name)
		}
	}
	return nil
}

type hitSeries struct {
	Fields     map[string]string `json:"fields"`
	Timestamps []string          `json:"timestamps"`
	Values     []int64           `json:"values"`
	Total      int64             `json:"total"`
	counts     map[int64]int64
	key        string
}

func serveHits(w *reply, p *Plan, v url.Values) error {
	step, err := stepArg(v)
	if err != nil {
		return err
	}
	var offset time.Duration
	if v.Get("offset") != "" {
		offset, err = durationParam(v.Get("offset"))
		if err != nil {
			return err
		}
	}
	limit, err := intParam(v, "fields_limit", 0)
	if err != nil {
		return err
	}
	fields := v["field"]
	if len(fields) > 100 {
		return errors.New("too many grouping fields")
	}
	// A volume chart follows row-local filters and transformations up to
	// the first stage that changes ordering, pagination or event time.
	for i, stage := range p.stages {
		if stage.DropsTime || stage.WritesTime || stage.ChangesOrder || slices.Contains([]string{"time_add", "limit", "offset", "skip", "head", "sample", "running_stats", "total_stats"}, stage.Name) {
			p.stages = p.stages[:i]
			if i == 0 {
				p.Scan.Columns = nil
			}
			break
		}
	}
	if len(p.stages) == 0 && len(p.Request.Hidden)+len(p.Request.Policy)+len(p.filters) == 0 && p.predicate.Fields != nil {
		p.Scan.Columns = append(append([]string{"_time"}, p.predicate.Fields...), fields...)
	}
	series, first, last, err := p.collectHits(fields, step, offset)
	if err != nil {
		return err
	}
	if len(series) == 0 {
		return w.json(map[string]any{"hits": []hitSeries{}})
	}
	if p.Request.Start != 0 {
		first = ql.Bucket(p.Request.Start, step, offset)
	}
	if p.Request.End != 0 {
		last = ql.Bucket(p.Request.End-1, step, offset)
	}
	if last < first {
		return errors.New("invalid hit interval")
	}
	result := slices.SortedFunc(maps.Values(series), func(a, b *hitSeries) int {
		if a.Total != b.Total {
			return cmp.Compare(b.Total, a.Total)
		}
		return cmp.Compare(a.key, b.key)
	})
	if limit > 0 && len(result) > limit {
		rest := &hitSeries{Fields: map[string]string{}, counts: map[int64]int64{}}
		for _, s := range result[limit:] {
			for t, n := range s.counts {
				rest.counts[t] += n
			}
			rest.Total += s.Total
		}
		result = append(result[:limit], rest)
	}
	intervals := (uint64(last) - uint64(first)) / uint64(step)
	if intervals >= 1_000_000 {
		return errors.New("too many hit buckets, increase step or narrow the query")
	}
	var outputBytes int64
	if err := p.reserve(&outputBytes, int64(len(result))*int64(intervals+1)*64); err != nil {
		return err
	}
	timestamps := make([]string, int(intervals)+1)
	for i := range timestamps {
		timestamps[i] = logdata.FormatTime(first + int64(i)*int64(step))
	}
	for _, s := range result {
		s.Timestamps = timestamps
		s.Values = make([]int64, len(timestamps))
		for t, n := range s.counts {
			if t >= first && t <= last {
				s.Values[(uint64(t)-uint64(first))/uint64(step)] = n
			}
		}
	}
	return w.json(map[string]any{"hits": result})
}

type propValue struct {
	Value string `json:"value"`
	Hits  int    `json:"hits"`
}
type facetValue struct {
	Value string `json:"field_value"`
	Hits  int    `json:"hits"`
}
type facetResult struct {
	Name   string       `json:"field_name"`
	Values []facetValue `json:"values"`
}

func serveMetadata(w *reply, p *Plan, v url.Values, api string) error {
	d := defaults(api)
	var err error
	d.limit, err = intParam(v, "limit", d.limit)
	if err != nil {
		return err
	}
	d.filter = v.Get("filter")
	if api == "stream_field_names" || api == "stream_field_values" {
		// The optional total counts all visible matches before limit is
		// applied. Keep the bounded, early-trimming behavior for ordinary calls.
		total, err := boolParam(v, "include_total", false)
		if err != nil {
			return err
		}
		if total {
			d.total = new(int)
		}
		d.foldFilter, err = boolParam(v, "filter_ignore_case", false)
		if err != nil {
			return err
		}
		if d.foldFilter {
			d.filter = strings.ToLower(d.filter)
		}
	}
	d.maxValues, err = intParam(v, "max_values_per_field", d.maxValues)
	if err != nil {
		return err
	}
	d.maxLength, err = intParam(v, "max_value_len", d.maxLength)
	if err != nil {
		return err
	}
	d.keepConst, err = boolParam(v, "keep_const_fields", false)
	if err != nil {
		return err
	}
	key := "name"
	switch api {
	case "field_values", "stream_field_values":
		key = v.Get("field")
		if key == "" {
			return errors.New("field is required")
		}
		d.keys = []string{key}
	case "streams":
		key = "_stream"
	case "stream_ids":
		key = "_stream_id"
	}
	// Use a private hit key so asking for a log field literally named hits also works.
	if key == "hits" {
		d.hits = "__hits"
	}
	p.add(p.distribution(d))
	res, err := p.Collect()
	if err != nil {
		return err
	}
	if api == "facets" {
		facets := []facetResult{}
		for _, r := range res.Rows {
			k := r.Fields["field_name"]
			n, _ := strconv.Atoi(r.Fields["hits"])
			if len(facets) == 0 || facets[len(facets)-1].Name != k {
				facets = append(facets, facetResult{Name: k})
			}
			f := &facets[len(facets)-1]
			f.Values = append(f.Values, facetValue{r.Fields["field_value"], n})
		}
		return w.json(map[string]any{"facets": facets})
	}
	values := make([]propValue, 0, len(res.Rows))
	for _, r := range res.Rows {
		n, _ := strconv.Atoi(r.Fields[d.hits])
		values = append(values, propValue{r.Fields[key], n})
	}
	if d.total != nil {
		return w.json(map[string]any{"values": values, "total": *d.total})
	}
	return w.json(map[string]any{"values": values})
}

type sample [2]any

// Prometheus sample timestamps are decimal Unix seconds. Keep nanoseconds
// as integers through sorting and serialization so nearby buckets stay distinct.
type sampleTime int64

func (t sampleTime) MarshalJSON() ([]byte, error) {
	seconds, fraction := t/1e9, t%1e9
	if fraction == 0 {
		return strconv.AppendInt(nil, int64(seconds), 10), nil
	}
	sign := ""
	if fraction < 0 {
		sign, seconds, fraction = "-", -seconds, -fraction
	}
	return []byte(strings.TrimRight(fmt.Sprintf("%s%d.%09d", sign, seconds, fraction), "0")), nil
}

type seriesResult struct {
	Metric map[string]string `json:"metric"`
	Value  *sample           `json:"value,omitempty"`
	Values []sample          `json:"values,omitempty"`
}

func serveStats(w *reply, p *Plan, ranged bool) error {
	if !p.HasStats || len(p.Metrics) == 0 {
		return errors.New("query needs a stats pipe with at least one measurement")
	}
	if p.seriesErr != nil {
		return p.seriesErr
	}
	if err := validateSeries(p.stages, ranged); err != nil {
		return err
	}
	kind := "vector"
	if ranged {
		kind = "matrix"
	}
	result := []*seriesResult{}
	index := map[string]*seriesResult{}
	var used int64
	add := func(name string, labels map[string]string, ts int64, v string) error {
		// The release writes the generated name before the group labels.
		// Emit the decoded value once, even for an explicitly empty name.
		_, explicit := labels["__name__"]
		if !explicit {
			labels["__name__"] = name
		}
		b, _ := json.Marshal(labels)
		key := string(b)
		if ranged && explicit {
			// Distinct measurements can now have identical visible labels.
			// JSON escapes NUL, so the boundary is unambiguous.
			key += "\x00" + name
		}
		if err := p.reserve(&used, int64(len(key)+len(v)+96)); err != nil {
			return err
		}
		point := sample{sampleTime(ts), v}
		if !ranged {
			result = append(result, &seriesResult{Metric: labels, Value: &point})
		} else {
			s := index[key]
			if s == nil {
				s = &seriesResult{Metric: labels}
				index[key] = s
				result = append(result, s)
			}
			s.Values = append(s.Values, point)
		}
		return nil
	}
	err := p.Run(func(rows []ql.Row) error {
		for _, r := range rows {
			ts := p.Request.Now.UnixNano()
			if ranged {
				if r.Fields["_time"] == "" {
					return errors.New("range stats must retain _time")
				}
				ts = r.Time
			} else if !p.Request.sampleTime.IsZero() {
				ts = p.Request.sampleTime.UnixNano()
			}
			group := map[string]string{}
			for _, k := range p.Groups {
				if ranged && k == "_time" {
					continue
				}
				group[k] = r.Fields[k]
			}
			for _, metric := range p.Metrics {
				value := r.Fields[metric]
				if slices.Contains(p.Histograms, metric) {
					var bins []map[string]any
					if err := json.Unmarshal([]byte(value), &bins); err != nil {
						return fmt.Errorf("invalid histogram %q", metric)
					}
					for _, bin := range bins {
						labels := maps.Clone(group)
						labels["vmrange"] = fmt.Sprint(bin["vmrange"])
						if err := add(metric+"_bucket", labels, ts, fmt.Sprint(bin["hits"])); err != nil {
							return err
						}
					}
				} else {
					if err := add(metric, maps.Clone(group), ts, value); err != nil {
						return err
					}
				}
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if ranged {
		for _, s := range result {
			slices.SortFunc(s.Values, func(x, y sample) int { return cmp.Compare(x[0].(sampleTime), y[0].(sampleTime)) })
		}
	}
	return w.json(map[string]any{"status": "success", "data": map[string]any{"resultType": kind, "result": result}})
}
