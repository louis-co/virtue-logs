// Package search compiles scoped LogsQL queries into streaming batch stages.
package search

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/aggregate"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/predicate"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
	"github.com/louis-co/open-vlogs/internal/transform"
)

type Source interface {
	Scan(context.Context, logdata.Tenant, store.ScanOptions, func([]ql.Row) error) error
	Tenants(context.Context, int64, int64) ([]logdata.Tenant, error)
}

type Request struct {
	DefaultParallelReaders                 int
	Tenant                                 logdata.Tenant
	Query                                  string
	Start, End                             int64
	Now                                    time.Time
	Limit, Offset                          int
	Asc, IgnorePipes                       bool
	Step, BucketOffset, MaxTimeRange       time.Duration
	MaxBytes                               int64
	memory                                 *ql.Reservation
	Hidden, Extra, ExtraStream, Policy     []string
	AllowPartial                           bool
	filterTime, sampleTime                 time.Time
	globalFilter                           string
	inheritedOffset                        time.Duration
	inheritedConcurrency, inheritedReaders int
	liveClock                              func() time.Time
	rangeOnly                              bool
	completeResponse                       bool // Reject any allowance for partial reads, including inside subqueries.
}

type Plan struct {
	selector, countPipe                  string
	implicitPage                         bool
	extraUsesWall                        bool
	leadingOrder                         *orderedScan
	groupOrder                           *orderedScan
	Request                              Request
	Columns, Groups, Metrics, Histograms []string
	pipeColumns                          []string
	HasStats                             bool
	seriesErr                            error
	Scan                                 store.ScanOptions
	Stats                                store.ScanStats
	Found                                int64
	source                               Source
	env                                  ql.Env
	predicate                            ql.Filter
	needsDeliveryClock                   bool
	filters, policies                    []ql.Filter
	offset                               time.Duration
	stages                               []ql.Stage
	ordered, dropsTime                   bool
	started                              time.Time
	stop                                 bool
	depth                                int
	subqueries                           *int
	concurrency, readers                 int
	contextStreams                       []string
	unionColumns                         []string
	sideBytes                            int64
}

var ErrMemory = ql.ErrMemory
var stopReading = errors.New("input limit reached")

func Compile(ctx context.Context, src Source, req Request) (*Plan, error) {
	n := 0
	return compile(ctx, src, req, 0, &n)
}

func compile(ctx context.Context, src Source, req Request, depth int, n *int) (*Plan, error) {
	if depth > 8 || *n > 64 {
		return nil, errors.New("subquery limit exceeded")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(req.Query) > 1<<20 {
		return nil, errors.New("query exceeds 1 MiB")
	}
	if req.MaxBytes <= 0 {
		req.MaxBytes = 256 << 20
	}
	if req.Now.IsZero() {
		req.Now = time.Now()
	}
	if req.Limit < 0 || req.Offset < 0 || req.Limit > 1e8 || req.Offset > 1e8 {
		return nil, errors.New("invalid limit or offset")
	}
	parts, err := ql.Split(ql.Clean(req.Query), '|')
	if err != nil {
		return nil, err
	}
	if len(parts) > 256 {
		return nil, errors.New("too many pipe stages")
	}
	p := &Plan{source: src, Request: req, started: time.Now(), depth: depth, subqueries: n}
	p.offset, p.concurrency, p.readers = req.inheritedOffset, req.inheritedConcurrency, req.inheritedReaders
	filter, err := p.options(parts[0])
	if err != nil {
		return nil, err
	}
	if filter == "" {
		return nil, errors.New("a filter is required, use * for all logs")
	}
	filter, pipes, err := initialSelector(filter, parts[1:])
	if err != nil {
		return nil, err
	}
	p.selector = filter
	r := &p.Request
	if r.completeResponse && r.AllowPartial {
		return nil, errors.New("complete exports require a strict query, remove allow_partial_response=true")
	}
	if r.Start != 0 && r.End != 0 && r.End < r.Start {
		return nil, errors.New("end precedes start")
	}
	p.env = ql.Env{Context: ctx, Now: r.Now, Tenant: r.Tenant, Start: r.Start, End: r.End, Step: r.Step, Offset: r.BucketOffset, MaxBytes: r.MaxBytes, Memory: r.memory, Query: p.subquery}
	if !r.filterTime.IsZero() {
		p.env.Now = r.filterTime
	}
	if r.liveClock != nil {
		p.env.Elapsed = new(time.Duration)
		p.env.NeedsDeliveryClock = &p.needsDeliveryClock
	}
	p.env.Compile = func(s string) (ql.Filter, error) { return predicate.Compile(s, p.env) }
	p.predicate, err = p.env.Compile(filter)
	if err != nil {
		return nil, fmt.Errorf("filter: %w", err)
	}
	if r.globalFilter != "" {
		// The expression defining a global filter may itself contain a
		// membership query. It inherits tenant and access constraints,
		// never another application of its own definition.
		raw := r.globalFilter
		r.globalFilter = ""
		global, err := p.env.Compile(raw)
		r.globalFilter = raw
		if err != nil {
			return nil, fmt.Errorf("global_filter: %w", err)
		}
		p.predicate = intersectFilters(p.predicate, global)
	}
	p.Scan = store.ScanOptions{Start: r.Start, End: r.End, Stats: &p.Stats, AllowPartial: r.AllowPartial}
	restrict := func(f ql.Filter) {
		if f.Start != 0 && (p.Scan.Start == 0 || p.Scan.Start < f.Start) {
			p.Scan.Start = f.Start
		}
		if f.End != 0 && (p.Scan.End == 0 || p.Scan.End > f.End) {
			p.Scan.End = f.End
		}
	}
	restrict(p.predicate)
	// Check the effective interval at every nesting level before executing
	// a subquery. ignore_global_time_filter cannot disable a server budget.
	if maxTime := r.MaxTimeRange; maxTime > 0 {
		a, b := p.Scan.Start, p.Scan.End
		if b == 0 {
			b = r.Now.UnixNano()
		}
		if a == 0 || b < a || uint64(b)-uint64(a) > uint64(maxTime) {
			return nil, fmt.Errorf("query exceeds maximum time range %s", maxTime)
		}
	}
	if p.offset != 0 && !r.rangeOnly {
		// Zero denotes an absent bound in a storage scan. A shifted
		// explicit bound must never wrap or become unbounded.
		for _, bound := range []int64{p.Scan.Start, p.Scan.End} {
			if bound != 0 && (bound == int64(p.offset) || invalidTimeShift(bound, int64(p.offset))) {
				return nil, errors.New("time_offset puts a scan bound outside the supported range")
			}
		}
		if p.Scan.Start != 0 {
			p.Scan.Start -= int64(p.offset)
		}
		if p.Scan.End != 0 {
			p.Scan.End -= int64(p.offset)
		}
	}
	if len(r.Hidden) == 0 {
		p.Scan.Hints = slices.Clone(p.predicate.Hints)
	}
	for i, group := range [][]string{r.Policy, r.Extra, r.ExtraStream} {
		for j, s := range group {
			f, err := p.constraint(s, i == 2, i == 0, j)
			if err != nil {
				return nil, fmt.Errorf("invalid additional filter: %w", err)
			}
			if i == 0 {
				p.policies = append(p.policies, f)
			} else {
				p.filters = append(p.filters, f)
				// Additional filters constrain the source timestamp before
				// time_offset. Rates use the resulting intersection, while
				// an explicit bucket still supplies its own duration.
				restrict(f)
				if r.rangeOnly {
					p.predicate.IntersectTime(f)
				}
			}
		}
	}
	// Rates use the duration of the effective source interval. Shifting
	// both endpoints by time_offset does not change that duration.
	p.env.Start, p.env.End = p.Scan.Start, p.Scan.End
	if !r.IgnorePipes {
		for len(pipes) > 0 {
			s := pipes[0]
			pipes = pipes[1:]
			if s == "" {
				return nil, errors.New("missing expression after |")
			}
			stage, err := p.stage(s, &pipes)
			if err != nil {
				return nil, fmt.Errorf("pipe %d: %w", len(p.stages)+1, err)
			}
			if len(p.stages) == 0 && stage.Counts != nil {
				p.countPipe = s
			}
			if r.Step > 0 && !p.HasStats && stage.Name != "stats" && (stage.DropsTime || stage.WritesTime || stage.Name == "time_add") {
				return nil, errors.New("range stats require an unchanged _time before aggregation")
			}
			if p.HasStats && stage.Name != "stats" && (stage.Project != nil || len(stage.Groups)+len(stage.Metrics) > 0) {
				if err := p.projectStats(stage); err != nil {
					return nil, err
				}
			}
			p.add(stage)
		}
	}
	transform.BindPacking(p.stages, r.Hidden)
	// Project only when every input dependency is known. A wildcard, policy
	// or hidden-field filter deliberately falls back to reading full rows.
	if len(p.stages) > 0 && p.stages[0].Needs != nil && p.predicate.Fields != nil && len(r.Hidden)+len(p.filters)+len(p.policies) == 0 {
		cols := append([]string{"_time"}, p.predicate.Fields...)
		cols = append(cols, p.stages[0].Needs...)
		if !slices.ContainsFunc(cols, func(c string) bool { return strings.Contains(c, "*") }) {
			slices.Sort(cols)
			p.Scan.Columns = slices.Compact(cols)
		}
	}
	if r.Limit > 0 && !p.ordered && !p.dropsTime {
		p.implicitPage = len(p.stages) == 0
		p.Scan.Reverse = !r.Asc
		p.add(p.sortedStage(orderSpec{keys: []orderKey{{name: "_time", desc: !r.Asc}}, offset: r.Offset, limit: r.Limit}))
	} else if r.Limit > 0 || r.Offset > 0 {
		if r.Offset > 0 {
			p.add(p.pageStage("offset", r.Offset))
		}
		if r.Limit > 0 {
			p.add(p.pageStage("limit", r.Limit))
		}
	}
	p.Scan.Parallelism = p.readers
	if p.Scan.Parallelism == 0 {
		p.Scan.Parallelism = min(p.concurrency, 2000)
	}
	if p.Scan.Parallelism == 0 {
		p.Scan.Parallelism = r.DefaultParallelReaders
	}
	return p, nil
}

func (p *Plan) options(s string) (string, error) {
	name, rest := pipeHead(s)
	if name != "options" || !strings.HasPrefix(rest, "(") {
		return s, nil
	}
	words, err := pipeArgs(rest)
	if err != nil {
		return "", err
	}
	if len(words) < 2 || !strings.HasSuffix(words[0], ")") {
		return "", errors.New("expected options(...) followed by a filter")
	}
	args, err := ql.Split(ungroup(words[0]), ',')
	if err != nil {
		return "", err
	}
	if len(args) > 0 && args[len(args)-1] == "" {
		args = args[:len(args)-1]
	}
	var ignoreTime bool
	for _, a := range args {
		name, value, ok := strings.Cut(a, "=")
		if !ok {
			return "", errors.New("expected option=value")
		}
		value = strings.TrimSpace(value)
		name = strings.TrimSpace(name)
		if name != "global_filter" {
			value, err = ql.Unquote(value)
			if err != nil {
				return "", err
			}
		}
		switch name {
		case "allow_partial_response":
			p.Request.AllowPartial, err = strconv.ParseBool(value)
		case "ignore_global_time_filter":
			ignoreTime, err = strconv.ParseBool(value)
		case "global_filter":
			if !strings.HasPrefix(value, "(") || !strings.HasSuffix(value, ")") || ungroup(value) == "" {
				return "", errors.New("expected global_filter=(filter)")
			}
			p.Request.globalFilter = value
		case "time_offset":
			if value == "0" || strings.HasPrefix(value, "+") {
				return "", errors.New("time_offset requires a duration unit")
			}
			p.offset, err = ql.Duration(value)
		case "parallel_readers", "concurrency":
			var count int
			count, err = parseCount(value, decimalCount)
			if name == "concurrency" {
				p.concurrency = count
			} else {
				p.readers = count
			}
		default:
			return "", fmt.Errorf("unknown query option %q", name)
		}
		if err != nil {
			return "", err
		}
	}
	if ignoreTime {
		p.Request.Start, p.Request.End = 0, 0
	}
	return strings.TrimSpace(rest[len(words[0]):]), nil
}

func (p *Plan) constraint(s string, stream, policy bool, index int) (ql.Filter, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return ql.Filter{}, errors.New("empty constraint")
	}
	if strings.HasPrefix(s, "{") && json.Valid([]byte(s)) {
		var input map[string]json.RawMessage
		if err := json.Unmarshal([]byte(s), &input); err != nil {
			return ql.Filter{}, err
		}
		checks := map[string][]string{}
		for k, v := range input {
			var values []string
			if len(v) > 0 && v[0] == '"' {
				var str string
				if err := json.Unmarshal(v, &str); err != nil {
					return ql.Filter{}, err
				}
				values = []string{str}
			} else {
				// Decoding straight into []string silently turns null into
				// an empty value and can admit rows missing the field.
				var list []*string
				if err := json.Unmarshal(v, &list); err != nil || len(list) == 0 {
					return ql.Filter{}, fmt.Errorf("expected string or nonempty string list for %q", k)
				}
				values = make([]string, len(list))
				for i, value := range list {
					if value == nil {
						return ql.Filter{}, fmt.Errorf("expected string at %q[%d]", k, i)
					}
					values[i] = *value
				}
			}
			checks[k] = values
		}
		return ql.Filter{Match: func(r ql.Row) bool {
			f := r.Fields
			if stream {
				labels, err := logdata.ParseStream(f["_stream"])
				if err != nil {
					return false
				}
				f = labels
			}
			for k, vs := range checks {
				if !slices.Contains(vs, f[k]) {
					return false
				}
			}
			return true
		}}, nil
	}
	// JSON stream constraints match stored labels. Plain LogsQL remains
	// a filter expression and can include ordinary field predicates.
	env := p.env
	// HTTP extra filters, like trusted policy filters, use the request
	// clock. Only the main expression follows the user's time or end.
	env.Now = p.Request.Now
	if policy {
		// A policy must be checked before a caller can query a row.
		// Never execute a lookup outside the policy to define it.
		env.Query = nil
	} else {
		var err error
		s, err = additionalSelector(s)
		if err != nil {
			return ql.Filter{}, err
		}
		if env.NeedsDeliveryClock == nil && !env.Now.Equal(p.env.Now) {
			env.NeedsDeliveryClock = &p.extraUsesWall
		}
		env.Query = func(q string) (ql.Result, error) {
			// A membership lookup inherits every other constraint. Keep
			// the lookup restricted without recursively defining itself.
			req := p.Request
			req.filterTime = time.Time{}
			target := &req.Extra
			if stream {
				target = &req.ExtraStream
			}
			*target = slices.Clone(*target)
			(*target)[index] = "*"
			return p.subqueryIn(q, req)
		}
	}
	return predicate.Compile(s, env)
}

// Joins, unions and membership filters can coexist in a plan. Charge
// their retained inputs together instead of giving each a full budget.
func (p *Plan) reserveSide(n int64) error {
	return p.reserve(&p.sideBytes, n)
}

func (p *Plan) subquery(q string) (ql.Result, error) {
	return p.subqueryIn(q, p.Request)
}

func (p *Plan) subqueryIn(q string, req Request) (ql.Result, error) {
	(*p.subqueries)++
	if req.liveClock != nil {
		// A live plan describes what may be needed in future batches.
		// Validate the nested query now, without pinning its initial rows.
		p.needsDeliveryClock = true
		req.liveClock = nil
		req.rangeOnly = true
	}
	req.MaxBytes -= p.sideBytes
	if req.MaxBytes <= 0 {
		return ql.Result{}, ErrMemory
	}
	req.inheritedOffset, req.inheritedConcurrency, req.inheritedReaders = p.offset, p.concurrency, p.readers
	req.Query = q
	req.IgnorePipes = false
	req.Limit, req.Offset = 0, 0
	req.Step, req.BucketOffset = 0, 0
	req.memory = p.env.Memory.Child()
	defer req.memory.Release()
	child, err := compile(p.env.Context, p.source, req, p.depth+1, p.subqueries)
	if err != nil {
		return ql.Result{}, err
	}
	if req.rangeOnly {
		return ql.Result{Columns: child.Columns}, nil
	}
	// Charge the result directly to its owner as it arrives. Child stage
	// state remains live until the child finishes, then can be released.
	res := ql.Result{Columns: child.Columns}
	err = child.Run(func(rows []ql.Row) error {
		for _, r := range rows {
			if err := p.reserveSide(estimate(r)); err != nil {
				return err
			}
			detachValues(r)
		}
		res.Rows = append(res.Rows, rows...)
		return nil
	})
	child.Stats.Columns = nil
	p.Stats.Add(child.Stats)
	p.Found += child.Found
	return res, err
}

func (p *Plan) add(s ql.Stage) {
	// Filtering and paging preserve columns. Materializing stages (including
	// sort and stats) return strings unless they declare new float outputs.
	switch s.Name {
	case "filter", "limit", "head", "offset", "skip":
	default:
		p.env.FloatColumns = s.FloatColumns
	}
	if len(p.stages) == 1 && p.stages[0].TimeValue != nil {
		aggregate.BindTimeColumns(&p.stages[0], s)
	}
	if s.Columns != nil {
		p.Columns = s.Columns
		p.pipeColumns = s.Columns
	}
	if s.FieldOrder != nil {
		p.pipeColumns = s.FieldOrder
	}
	p.ordered = p.ordered || s.ChangesOrder
	p.dropsTime = p.dropsTime || s.DropsTime
	switch s.Name {
	case "stats":
		p.HasStats = true
		p.seriesErr = nil
		p.Groups, p.Metrics, p.Histograms = s.Groups, s.Metrics, s.Histograms
	}
	p.stages = append(p.stages, s)
}

// aggregateColumns preserves the order of computed values even if the
// source schema is dynamic. Knowing two math outputs does not mean we know
// every input field, so keep these hints out of the output projection.
func (p *Plan) aggregateColumns() []string {
	if len(p.env.FloatColumns) == 0 {
		return nil
	}
	cols := slices.Clone(p.pipeColumns)
	seen := make(map[string]bool, len(p.env.FloatColumns))
	for _, s := range p.stages {
		if s.Name != "math" && s.Name != "eval" {
			continue
		}
		for _, name := range s.Metrics {
			if p.env.FloatColumns[name] && !seen[name] {
				cols = append(cols, name)
				seen[name] = true
			}
		}
	}
	return cols
}

func (p *Plan) stage(s string, following *[]string) (ql.Stage, error) {
	name, args := pipeHead(s)
	switch name {
	case "where", "filter":
		return p.filterStage(args)
	case "limit", "head", "offset", "skip", "sample":
		n, err := pageSize(name, args)
		if err != nil || n < 0 || name == "sample" && n == 0 {
			return ql.Stage{}, fmt.Errorf("invalid %s value", name)
		}
		return p.pageStage(name, n), nil
	case "sort", "order", "first", "last":
		words, err := pipeArgs(args)
		if err != nil {
			return ql.Stage{}, err
		}
		return p.orderStage(name, words, following)
	case "top", "uniq", "field_names", "field_values", "facets":
		words, err := pipeArgs(args)
		if err != nil {
			return ql.Stage{}, err
		}
		return p.distributionStage(name, words)
	case "join", "union", "generate_sequence", "stream_context":
		return p.combineStage(name, args)
	case "query_stats", "block_stats", "blocks_count":
		return p.diagnosticStage(name, args)
	}
	if aggregate.Recognizes(s) {
		env := p.env
		env.Columns = p.aggregateColumns()
		return aggregate.Compile(s, env)
	}
	if transform.Recognizes(s) {
		env := p.env
		if name == "math" || name == "eval" {
			// now() measures wall time, even for a historical evaluation.
			// Relative predicates still use the query's evaluation clock.
			env.Now = p.Request.Now
		}
		env.Columns = slices.Clone(p.pipeColumns)
		env.PreserveBucket = p.HasStats && p.Request.Step > 0
		return transform.Compile(s, env)
	}
	if _, ok := leadingFilter(s); ok {
		return p.filterStage(s)
	}
	return ql.Stage{}, fmt.Errorf("unknown pipe %q", name)
}

func (p *Plan) filterStage(s string) (ql.Stage, error) {
	f, err := p.env.Compile(s)
	if err != nil {
		return ql.Stage{}, err
	}
	if p.Request.rangeOnly && !slices.ContainsFunc(p.stages, func(stage ql.Stage) bool { return stage.Name != "filter" }) {
		p.predicate.IntersectTime(f)
	}
	return ql.Stage{Name: "filter", Apply: func(rows []ql.Row) ([]ql.Row, error) {
		kept := rows[:0]
		for _, r := range rows {
			if f.Match(r) {
				kept = append(kept, r)
			}
		}
		return kept, nil
	}}, nil
}
func (p *Plan) pageStage(name string, n int) ql.Stage {
	remaining := n
	return ql.Stage{Name: name, Apply: func(rows []ql.Row) ([]ql.Row, error) {
		switch name {
		case "offset", "skip":
			skip := min(remaining, len(rows))
			remaining -= skip
			return rows[skip:], nil
		case "sample":
			result := rows[:0]
			for _, r := range rows {
				if rand.IntN(n) == 0 {
					result = append(result, r)
				}
			}
			return result, nil
		default:
			take := min(remaining, len(rows))
			remaining -= take
			if remaining == 0 {
				p.stop = true
			}
			return rows[:take], nil
		}
	}}
}

func allMatch(filters []ql.Filter, r ql.Row) bool {
	for _, f := range filters {
		if !f.Match(r) {
			return false
		}
	}
	return true
}
func (p *Plan) prepare(r *ql.Row) bool {
	if !allMatch(p.policies, *r) {
		return false
	}
	_, matched := p.selectVisible(r)
	return matched
}

// selectVisible runs only after access policy. Rows outside the representable
// time domain cannot supply evidence, even when an extra filter rejects them.
func (p *Plan) selectVisible(r *ql.Row) (eligible, matched bool) {
	p.redact(r.Fields)
	extra := allMatch(p.filters, *r)
	if !p.shift(r) {
		return false, false
	}
	return true, extra && p.predicate.Match(*r)
}

// An open scan may include events outside the range representable after
// shifting. Such events have no representable result timestamp.
func (p *Plan) shiftedTime(timestamp int64) (int64, bool) {
	t := timestamp + int64(p.offset)
	return t, !(p.offset > 0 && t < timestamp || p.offset < 0 && t > timestamp)
}

func (p *Plan) shift(r *ql.Row) bool {
	if p.offset == 0 {
		return true
	}
	t, ok := p.shiftedTime(r.Time)
	if !ok {
		return false
	}
	r.Time = t
	if len(p.Request.Hidden) == 0 || !logdata.Matches(p.Request.Hidden, "_time") {
		r.Fields["_time"] = logdata.FormatTime(t)
	}
	return true
}

// Run streams all nonblocking stages. Each stage can also emit a final batch
// after its input ends. Only stages requested by the caller can retain rows.
func (p *Plan) Run(emit func([]ql.Row) error) error {
	if len(p.stages) > 0 && p.stages[0].Name == "generate_sequence" {
		return p.finish(emit)
	}
	if len(p.stages) > 0 && p.stages[0].Name == "block_stats" {
		p.enableBlockDetails()
	}
	if ok, err := p.runDistributed(emit); ok {
		return err
	}
	if ok, err := p.runColumns(emit); ok {
		return err
	}
	numeric := p.numericInput()
	scan := p.Scan
	if len(numeric.before) > 0 && scan.Columns != nil && !slices.Contains(scan.Columns, "_stream_id") {
		// Request only the existing opaque identifier for a narrow scan.
		// The public projection and the storage protocol remain unchanged.
		scan.Columns = slices.Concat(scan.Columns, []string{"_stream_id"})
	}
	err := p.source.Scan(p.env.Context, p.Request.Tenant, scan, func(rows []ql.Row) error {
		if p.Scan.Details {
			if err := p.Stats.CheckDetails(); err != nil {
				return err
			}
		}
		if numeric.reducer != nil {
			return p.acceptNumeric(numeric, rows)
		}
		if err := p.accept(rows, emit); err != nil {
			return err
		}
		if p.stop {
			return stopReading
		}
		return nil
	})
	// A scan can return details without visiting any rows, or merge final
	// shard statistics after its last visit.
	if p.Scan.Details {
		if err := p.Stats.CheckDetails(); err != nil {
			return fmt.Errorf("block_stats: %w", err)
		}
	}
	if err != nil && !errors.Is(err, stopReading) {
		return err
	}
	return p.finish(emit)
}
func (p *Plan) accept(rows []ql.Row, emit func([]ql.Row) error) error {
	out := rows[:0]
	// Redaction can merge visible label sets. Preserve original stream
	// membership for context selection without exposing it in output.
	trackStreams := len(p.Request.Hidden) > 0 && len(p.stages) > 0 && p.stages[0].Name == "stream_context"
	p.contextStreams = p.contextStreams[:0]
	for i, r := range rows {
		if i%512 == 0 {
			if err := p.env.Context.Err(); err != nil {
				return err
			}
		}
		var id string
		if trackStreams {
			id = r.Fields["_stream_id"]
		}
		if p.prepare(&r) {
			if trackStreams {
				p.contextStreams = append(p.contextStreams, id)
			}
			out = append(out, r)
		}
	}
	p.Found += int64(len(out))
	return p.push(0, out, emit)
}
func (p *Plan) push(start int, rows []ql.Row, emit func([]ql.Row) error) error {
	for _, stage := range p.stages[start:] {
		if len(rows) == 0 {
			return nil
		}
		if err := p.env.Context.Err(); err != nil {
			return err
		}
		next, err := stage.Apply(rows)
		if err != nil {
			return fmt.Errorf("%s: %w", stage.Name, err)
		}
		rows = next
	}
	if len(rows) > 0 {
		return emit(rows)
	}
	return nil
}
func (p *Plan) finish(emit func([]ql.Row) error) error {
	return p.finishFrom(0, emit)
}
func (p *Plan) finishFrom(start int, emit func([]ql.Row) error) error {
	for index, s := range p.stages[start:] {
		i := index + start
		if err := p.env.Context.Err(); err != nil {
			return err
		}
		if s.Drain != nil {
			if err := s.Drain(func(rows []ql.Row) error { return p.push(i+1, rows, emit) }); err != nil {
				return fmt.Errorf("%s: %w", s.Name, err)
			}
		}
		if s.Finish == nil {
			continue
		}
		rows, err := s.Finish()
		if err != nil {
			return fmt.Errorf("%s: %w", s.Name, err)
		}
		if err = p.push(i+1, rows, emit); err != nil {
			return err
		}
	}
	return nil
}

const fieldOverhead = 48

func rowOverhead(r ql.Row) int64 { return int64(96 + len(r.Fields)*fieldOverhead) }
func estimate(r ql.Row) int64    { return rowOverhead(r) + int64(r.Size()) }

// Both names (e.g. unpack_logfmt) and values can be slices of a large
// input. Reinsert the owned pairs into the same map so callers holding
// a copy of the row see the change, independent of how maps handle an
// assignment with an equal key.
func detachValues(r ql.Row) {
	detachFields(r, 0)
}

func detachFields(r ql.Row, packBytes int) {
	type field struct{ key, value string }
	var small [8]field
	fields := small[:0]
	var text strings.Builder
	text.Grow(packBytes)
	for k, v := range r.Fields {
		if packBytes == 0 {
			fields = append(fields, field{strings.Clone(k), strings.Clone(v)})
			continue
		}
		start := text.Len()
		text.WriteString(k)
		mid := text.Len()
		text.WriteString(v)
		fields = append(fields, field{text.String()[start:mid], text.String()[mid:]})
	}
	clear(r.Fields)
	for _, f := range fields {
		r.Fields[f.key] = f.value
	}
}
func (p *Plan) Collect() (ql.Result, error) {
	result := ql.Result{Columns: p.Columns}
	var used int64
	err := p.Run(func(rows []ql.Row) error {
		for _, r := range rows {
			if err := p.reserve(&used, estimate(r)); err != nil {
				return err
			}
			detachValues(r)
		}
		result.Rows = append(result.Rows, rows...)
		return nil
	})
	return result, err
}

func (p *Plan) Match(r ql.Row) bool {
	r.Fields = maps.Clone(r.Fields)
	if p.Scan.Start != 0 && r.Time < p.Scan.Start || p.Scan.End != 0 && r.Time >= p.Scan.End {
		return false
	}
	return p.prepare(&r)
}

// A stream label is a second copy of the value stored in its column. Hide
// both copies before user-controlled predicates, metadata lookups, joins,
// pipeline stages and tail subscribers can observe the row. A derived ID
// must not reveal that two otherwise indistinguishable labels differed.
func (p *Plan) redact(fields map[string]string) {
	hidden := p.Request.Hidden
	if len(hidden) == 0 {
		return
	}
	if stream := fields["_stream"]; stream != "" && stream != "{}" {
		labels, err := logdata.ParseStream(stream)
		if err != nil {
			delete(fields, "_stream")
			delete(fields, "_stream_id")
		} else {
			changed := false
			for k := range labels {
				if logdata.Matches(hidden, k) {
					delete(labels, k)
					changed = true
				}
			}
			if changed {
				redacted := logdata.Stream(labels, slices.Collect(maps.Keys(labels)))
				fields["_stream"] = redacted
				fields["_stream_id"] = logdata.StreamID(p.Request.Tenant, redacted)
			}
		}
	}
	for k := range fields {
		if logdata.Matches(hidden, k) {
			delete(fields, k)
		}
	}
}

// Stats APIs need the *output* series after pipes such as
// stats ... | math failed / total as ratio | fields service, ratio.
// Reuse the compiled column mappings, including ordered wildcard renames.
func (p *Plan) projectStats(stage ql.Stage) error {
	// Inspect the labels at this point in the pipeline, before the
	// window writes its results. Raw queries allow other partitions.
	if p.seriesErr == nil && (stage.Name == "running_stats" || stage.Name == "total_stats") {
		p.seriesErr = validateWindow(stage, p.Groups)
	}
	roles := map[string]string{}
	for _, k := range p.Groups {
		roles[k] = "label"
	}
	for _, k := range p.Metrics {
		roles[k] = "sample"
	}
	for _, k := range p.Histograms {
		roles[k] = "histogram"
	}
	if stage.Project != nil {
		if err := stage.Project(roles); err != nil {
			return err
		}
	}
	for _, k := range stage.Groups {
		roles[k] = "label"
	}
	for _, k := range stage.Metrics {
		roles[k] = "sample"
	}
	// Explicit field order wins. New names follow existing columns.
	order := slices.Concat(stage.Columns, p.Columns, p.Metrics, p.Groups, stage.Groups, stage.Metrics, slices.Sorted(maps.Keys(roles)))
	p.Groups, p.Metrics, p.Histograms = nil, nil, nil
	for _, k := range order {
		switch roles[k] {
		case "label":
			p.Groups = append(p.Groups, k)
		case "histogram":
			p.Histograms = append(p.Histograms, k)
			fallthrough
		case "sample":
			p.Metrics = append(p.Metrics, k)
		}
		delete(roles, k)
	}
	return nil
}
