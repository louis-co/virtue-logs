package search

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/louis-co/open-vlogs/internal/admission"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
)

type Server struct {
	Source                                      Source
	MaxTimeRange, MaxDuration, MaxQueueDuration time.Duration
	MaxConcurrent                               int
	MaxMemory                                   int64
	SharedMemory                                *ql.MemoryPool
	memoryOnce                                  sync.Once
	AllowPartial                                bool
	Now                                         func() time.Time
	gate                                        admission.Gate
	DefaultParallelReaders                      int
	MaxQueryLen                                 int64
	LogSlowDuration                             time.Duration
	Totals                                      Totals
	Requests, Failed, Active                    atomic.Int64
}

// WithPolicy carries trusted read constraints independently from user-provided
// query parameters. Policy filters run on the source row before any redaction.
type Policy struct{ Filters, Hidden []string }
type policyKey struct{}

func WithPolicy(ctx context.Context, policy Policy) context.Context {
	return context.WithValue(ctx, policyKey{}, policy)
}

func (s *Server) Register(mux *http.ServeMux) {
	for _, api := range []string{"query", "query_time_range", "tail", "hits", "facets", "stats_query", "stats_query_range", "stream_ids", "streams", "stream_field_names", "stream_field_values", "field_names", "field_values", "tenant_ids"} {
		path := "/select/logsql/" + api
		if api == "tenant_ids" {
			path = "/select/tenant_ids"
		}
		mux.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) { s.serve(w, r, api) })
	}
}

func (s *Server) clock() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

type reply struct {
	http.ResponseWriter
	started time.Time
	wrote   bool
	plan    *Plan
	memory  *ql.Reservation
}

func (w *reply) WriteHeader(status int) {
	if w.wrote {
		return
	}
	w.wrote = true
	w.Header().Set("VL-Request-Duration-Seconds", strconv.FormatFloat(time.Since(w.started).Seconds(), 'f', 6, 64))
	if w.plan != nil {
		partial := "false"
		if w.plan.Stats.Partial {
			partial = "true"
		} else if w.plan.Request.AllowPartial && w.Header().Get("Content-Type") == "application/stream+json" {
			partial = "unknown"
		}
		w.Header().Set("VL-Partial-Response", partial)
	}
	w.ResponseWriter.WriteHeader(status)
}
func (w *reply) Write(b []byte) (int, error) {
	w.WriteHeader(http.StatusOK)
	return w.ResponseWriter.Write(b)
}
func (w *reply) Flush() {
	w.WriteHeader(200)
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}
func (w *reply) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *reply) json(v any) error {
	w.Header().Set("Content-Type", "application/json")
	return json.NewEncoder(w).Encode(v)
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request, api string) {
	s.Requests.Add(1)
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if r.Method == "OPTIONS" {
		w.WriteHeader(204)
		return
	}
	if r.Method != "GET" && r.Method != "POST" {
		s.Failed.Add(1)
		w.Header().Set("Allow", "GET, POST")
		http.Error(w, "use GET or POST", 405)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 2<<20)
	if err := r.ParseForm(); err != nil {
		s.Failed.Add(1)
		http.Error(w, "invalid form parameters", 400)
		return
	}
	if _, err := url.ParseQuery(r.URL.RawQuery); err != nil {
		s.Failed.Add(1)
		http.Error(w, "invalid query parameters", 400)
		return
	}
	if s.queryTooLong(r.Form) {
		s.Failed.Add(1)
		http.Error(w, "query or extra filters exceed -search.maxQueryLen", http.StatusBadRequest)
		return
	}
	if err := s.enter(r.Context()); err != nil {
		s.Failed.Add(1)
		if r.Context().Err() == nil {
			w.Header().Set("Retry-After", "1")
			http.Error(w, "too many concurrent queries", http.StatusTooManyRequests)
		}
		return
	}
	s.Active.Add(1)
	defer func() { s.gate.Leave(); s.Active.Add(-1) }()
	timeout := s.MaxDuration
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	if api == "tail" {
		s.Totals.Tails.Add(1)
		defer s.Totals.Tails.Add(-1)
		timeout = 0
	}
	if v := r.Form.Get("timeout"); v != "" {
		d, err := durationParam(v)
		if err != nil || d <= 0 {
			s.Failed.Add(1)
			http.Error(w, "invalid timeout", 400)
			return
		}
		if timeout == 0 || d < timeout {
			timeout = d
		}
	}
	ctx := r.Context()
	if api == "query" {
		var ok bool
		if ctx, ok = BeginDurableRead(ctx, s.Source, w, r); !ok {
			s.Failed.Add(1)
			return
		}
	}
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	// Compilation can execute subqueries. Keep the reservation through
	// the last response write, including errors and canceled downloads.
	out := &reply{ResponseWriter: w, started: time.Now(), memory: s.MemoryPool().Begin()}
	defer out.memory.Release()
	defer s.finish(out, api)
	err := s.execute(ctx, out, r, api)
	if err == nil {
		out.WriteHeader(200)
		return
	}
	s.Failed.Add(1)
	if errors.Is(err, ErrMemory) {
		s.Totals.MemoryRejected.Add(1)
	}
	if out.wrote {
		// Signal any interruption, including cancellation, without
		// appending an error-shaped row to the stream.
		out.Header().Set("X-Open-VLogs-Error", "incomplete response")
		return
	}
	if errors.Is(err, context.Canceled) {
		return
	}
	status := 400
	if errors.Is(err, context.DeadlineExceeded) {
		s.Totals.TimedOut.Add(1)
		status = 504
	}
	if errors.Is(err, ErrMemory) {
		status = 422
	}
	var upstream interface{ HTTPStatus() int }
	if errors.As(err, &upstream) {
		status = upstream.HTTPStatus()
	}
	if strings.HasPrefix(api, "stats_query") {
		if status == 400 {
			status = 422
		}
		out.Header().Set("Content-Type", "application/json")
		out.WriteHeader(status)
		_ = json.NewEncoder(out).Encode(map[string]string{"status": "error", "errorType": strconv.Itoa(status), "error": err.Error()})
		return
	}
	out.Header().Del("Content-Type")
	out.Header().Del("Content-Disposition")
	out.Header().Del("X-Open-VLogs-Framing")
	http.Error(out, err.Error(), status)
}

func durationParam(v string) (time.Duration, error) {
	if n, err := strconv.ParseFloat(v, 64); err == nil && n > -9e9 && n < 9e9 {
		return time.Duration(n * 1e9), nil
	}
	return ql.Duration(v)
}

// A shortened ISO timestamp denotes the start of the specified period.
// Expand only calendar forms, keeping any supplied timezone and leaving
// Unix timestamps, relative durations and full RFC3339 fractions intact.
func expandCalendar(v string) string {
	if len(v) < 4 || strings.Trim(v[:4], "0123456789") != "" {
		return v
	}
	n := len(v)
	if v[n-1] == 'Z' {
		n--
	} else if n >= 10 && (v[n-6] == '+' || v[n-6] == '-') && v[n-3] == ':' {
		n -= 6
	}
	switch n {
	case 4:
	case 7, 10, 13, 16:
		if v[4] != '-' {
			return v
		}
	default:
		return v
	}
	return v[:n] + "0000-01-01T00:00:00"[n:] + v[n:]
}

func timestamp(v string, now time.Time) (int64, error) {
	if v == "" {
		return 0, nil
	}
	if v == "now" {
		return now.UnixNano(), nil
	}
	v = expandCalendar(v)
	// An ISO date cannot be a numeric offset or duration. Avoid the
	// speculative number and duration errors on both ends of a range.
	if len(v) >= 10 && v[4] == '-' && v[7] == '-' && v[0] >= '0' && v[0] <= '9' {
		return logdata.ParseTime(v, now)
	}
	relative := func(d time.Duration) (int64, error) {
		t := now.Add(d)
		ns := t.UnixNano()
		if !time.Unix(0, ns).Equal(t) {
			return 0, errors.New("relative timestamp outside nanosecond range")
		}
		return ns, nil
	}
	if strings.HasPrefix(v, "now-") || strings.HasPrefix(v, "now+") {
		d, err := ql.Duration(v[3:])
		if err != nil {
			return 0, err
		}
		return relative(d)
	}
	// Bare negative numbers in HTTP time parameters denote seconds ago.
	// Use RFC3339 for absolute instants preceding the epoch.
	if n, err := strconv.ParseFloat(v, 64); err == nil {
		if strings.HasPrefix(v, "-") {
			d, err := time.ParseDuration(v + "s")
			if err != nil {
				d, err = durationParam(v)
				if err != nil {
					return 0, err
				}
			}
			return relative(d)
		}
		if n == 0 {
			return 0, nil
		}
	}
	if d, err := ql.Duration(v); err == nil {
		if d > 0 {
			d = -d
		}
		return relative(d)
	}
	return logdata.ParseTime(v, now)
}
func intParam(v url.Values, key string, def int) (int, error) {
	if v.Get(key) == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v.Get(key))
	if err != nil || n < 0 || n > 100000000 {
		return 0, fmt.Errorf("invalid %s", key)
	}
	return n, nil
}
func boolParam(v url.Values, key string, def bool) (bool, error) {
	s := v.Get(key)
	if s == "" {
		return def, nil
	}
	b, err := strconv.ParseBool(s)
	if err != nil {
		return false, fmt.Errorf("invalid %s", key)
	}
	return b, nil
}
func hiddenValues(values []string) ([]string, error) {
	var out []string
	for _, item := range values {
		if strings.HasPrefix(strings.TrimSpace(item), "[") {
			var list []string
			if err := json.Unmarshal([]byte(item), &list); err != nil {
				return nil, errors.New("invalid hidden_fields_filters")
			}
			out = append(out, list...)
		} else {
			for name := range strings.SplitSeq(item, ",") {
				if name = strings.TrimSpace(name); name != "" {
					out = append(out, name)
				}
			}
		}
	}
	return out, nil
}

func (s *Server) execute(ctx context.Context, w *reply, r *http.Request, api string) error {
	v := r.Form
	now := s.clock()
	start, err := timestamp(v.Get("start"), now)
	if err != nil {
		return fmt.Errorf("start: %w", err)
	}
	end, err := timestamp(v.Get("end"), now)
	if err != nil {
		return fmt.Errorf("end: %w", err)
	}
	if api == "query_time_range" {
		return s.queryTimeRange(ctx, w, v, now, start, end)
	}
	evaluationEnd := end
	// Storage uses zero as the open-bound sentinel and has no epoch-zero
	// records. Keep an explicitly requested zero distinct from omission.
	if start == 0 && v.Get("start") != "" {
		start = 1
	}
	if end == 0 && v.Get("end") != "" {
		end = 1
	}
	if api == "tenant_ids" {
		if r.Header.Get("AccountID") != "" || r.Header.Get("ProjectID") != "" {
			return errors.New("tenant listing cannot use tenant headers")
		}
		ids, err := s.Source.Tenants(ctx, start, end)
		if err != nil {
			return err
		}
		return w.json(ids)
	}
	tenant, err := logdata.TenantFromHeader(r.Header)
	if err != nil {
		return err
	}
	tenant.SetHeaders(w.Header())
	policy, _ := ctx.Value(policyKey{}).(Policy)
	hide, err := hiddenValues(v["hidden_fields_filters"])
	if err != nil {
		return err
	}
	req := Request{Tenant: tenant, Query: v.Get("query"), Now: now, Start: start, End: end, MaxBytes: s.MaxMemory, MaxTimeRange: s.MaxTimeRange, DefaultParallelReaders: s.DefaultParallelReaders,
		Extra: v["extra_filters"], ExtraStream: v["extra_stream_filters"], Policy: policy.Filters, Hidden: append(hide, policy.Hidden...)}
	// A reconciler must distinguish a truly missing row from one hidden
	// by policy. Scope is relative to the effective tenant and user query.
	if api == "query" {
		scope := "full"
		if len(req.Policy)+len(req.Hidden)+len(req.Extra)+len(req.ExtraStream) > 0 {
			scope = "restricted"
		}
		w.Header().Set("X-Open-VLogs-Query-Scope", scope)
		w.Header().Set("X-Open-VLogs-Tenant", tenant.String())
	}
	// Relative LogsQL times use the last included instant, before step
	// alignment. A supplied evaluation time is independent of the scan
	// window and never changes the wall clock used by access policies.
	if raw := v.Get("time"); raw != "" {
		ts, err := timestamp(raw, now)
		if err != nil {
			return fmt.Errorf("time: %w", err)
		}
		req.filterTime = time.Unix(0, ts)
		req.sampleTime = req.filterTime
	} else if v.Get("end") != "" && api != "tail" {
		req.sampleTime = time.Unix(0, evaluationEnd)
		req.filterTime = req.sampleTime.Add(-time.Nanosecond)
		if req.filterTime.UnixNano() > evaluationEnd {
			return errors.New("end precedes the earliest representable timestamp")
		}
	}
	var tailOpts tailOptions
	req.AllowPartial, err = boolParam(v, "allow_partial_response", s.AllowPartial)
	if err != nil {
		return err
	}
	switch api {
	case "query":
		req.completeResponse, err = boolParam(v, "stream_framing", false)
		if err != nil {
			return err
		}
		if req.completeResponse || DurableRead(ctx) {
			// A browser cannot read a late error via HTTP trailers. For
			// framed exports and migration reads require every shard.
			req.AllowPartial = false
		}
		req.Limit, err = intParam(v, "limit", 0)
		if err != nil {
			return err
		}
		req.Offset, err = intParam(v, "offset", 0)
		if err != nil {
			return err
		}
		if req.Limit == 0 {
			if v.Get("sort_direction") != "" {
				return errors.New("sort_direction requires a positive limit")
			}
			req.Offset = 0
		}
		switch v.Get("sort_direction") {
		case "", "desc":
		case "asc":
			req.Asc = true
		default:
			return errors.New("invalid sort_direction")
		}
	case "stats_query_range":
		req.Step, err = stepArg(v)
		if err != nil {
			return err
		}
		if v.Get("offset") != "" {
			req.BucketOffset, err = durationParam(v.Get("offset"))
			if err != nil {
				return err
			}
		}
	case "tail":
		tailOpts, err = parseTailOptions(v, now)
		if err != nil {
			return err
		}
		req.liveClock = s.clock
		// time is validated like any other query parameter, but a live
		// query follows its rolling delivery boundary on every tick.
		req.filterTime = now.Add(-tailOpts.delay)
	case "stats_query":
	default:
		req.IgnorePipes, err = boolParam(v, "ignore_pipes", false)
		if err != nil {
			return err
		}
	}
	if err := alignTimeBounds(&req, api, v); err != nil {
		return err
	}
	req.memory = w.memory
	plan, err := Compile(ctx, s.Source, req)
	if err != nil {
		return err
	}
	w.plan = plan
	switch api {
	case "query":
		return serveRows(w, plan, v.Get("format"))
	case "tail":
		return serveTail(ctx, w, plan, tailOpts)
	case "hits":
		return serveHits(w, plan, v)
	case "stats_query", "stats_query_range":
		return serveStats(w, plan, api == "stats_query_range")
	default:
		return serveMetadata(w, plan, v, api)
	}
}

func columnOrder(columns []string, row map[string]string) []string {
	if len(columns) == 0 {
		return slices.Sorted(maps.Keys(row))
	}
	out := make([]string, 0, len(row))
	for _, key := range columns {
		if row[key] != "" && !slices.Contains(out, key) {
			out = append(out, key)
		}
	}
	if len(out) == len(row) {
		return out
	}
	var more []string
	for key, value := range row {
		if value != "" && !slices.Contains(out, key) {
			more = append(more, key)
		}
	}
	slices.Sort(more)
	return append(out, more...)
}

func serveRows(w *reply, p *Plan, format string) error {
	csvFormat := format == "csv"
	if !csvFormat && format != "" && format != "json" && format != "ndjson" {
		return errors.New("expected format=csv or ndjson")
	}
	var out io.Writer = w
	if p.Request.completeResponse {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("X-Open-VLogs-Framing", "chunks-v1")
		out = chunkWriter{w}
	} else if csvFormat {
		w.Header().Set("Content-Type", "text/csv; charset=utf-8")
		w.Header().Set("Content-Disposition", "attachment; filename=logs.csv")
	} else {
		w.Header().Set("Content-Type", "application/stream+json")
	}
	streamCSV := csvFormat && p.streamCSV()
	if p.Request.completeResponse || !csvFormat || streamCSV {
		w.Header().Add("Trailer", "X-Open-VLogs-Error")
	}
	var err error
	if csvFormat {
		err = serveCSV(out, p)
	} else {
		buf := ndjsonWriter{out: out}
		err = p.Run(func(rows []ql.Row) error { return buf.writeRows(p.env.Context, rows, p.Columns) })
	}
	if err != nil {
		return err
	}
	if (p.Request.completeResponse || streamCSV) && p.Stats.Partial {
		return errors.New("incomplete export: a storage node was unavailable")
	}
	if !p.Request.completeResponse {
		return nil
	}
	if err := p.env.Context.Err(); err != nil {
		return err
	}
	return writeLength(w, 0)
}

// An exact projection or stats pipe determines a fixed CSV header, even
// for an empty result. A later transformation makes the header depend on
// the complete set of observed and projected columns. Paging, filtering
// and sorting do not discard that distinction.
func fixedCSVHeader(stages []ql.Stage) bool {
	for i := len(stages) - 1; i >= 0; i-- {
		s := stages[i]
		switch s.Name {
		case "sort", "order", "limit", "offset", "filter", "skip", "head", "sample":
			continue
		case "stats":
			return true
		case "fields", "keep":
			return s.Needs != nil
		default:
			return false
		}
	}
	return false
}

// A lenient read may discover a missing shard at EOF. Keep its definitive
// VL-Partial-Response header by waiting for the complete result as before.
func (p *Plan) streamCSV() bool {
	return !p.Request.AllowPartial && len(p.pipeColumns) > 0 && fixedCSVHeader(p.stages)
}

func serveCSV(w io.Writer, p *Plan) error {
	if p.streamCSV() {
		return writeCSV(p.env.Context, w, p.pipeColumns, p.Run)
	}

	// Discover dynamic names and write their values from the same scan.
	// A second pass could see different rows, retention or sampled data.
	res, err := p.Collect()
	if err != nil {
		return err
	}
	fields := map[string]bool{}
	for _, row := range res.Rows {
		if err := p.env.Context.Err(); err != nil {
			return err
		}
		for k := range row.Fields {
			fields[k] = true
		}
	}
	var keys []string
	if fixedCSVHeader(p.stages) {
		keys = slices.Clone(p.pipeColumns)
		for _, k := range keys {
			delete(fields, k)
		}
	} else if len(res.Rows) > 0 {
		for _, k := range p.pipeColumns {
			fields[k] = true
		}
	}
	keys = append(keys, slices.Sorted(maps.Keys(fields))...)
	return writeCSV(p.env.Context, w, keys, func(emit func([]ql.Row) error) error {
		return emit(res.Rows)
	})
}

// A single quoted field can span many encoder flushes. Stop between
// writes as well as between rows if the request is canceled.
type csvOutput struct {
	ctx context.Context
	out io.Writer
}

func (w csvOutput) Write(b []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	return w.out.Write(b)
}

func writeCSV(ctx context.Context, w io.Writer, keys []string, run func(func([]ql.Row) error) error) error {
	cw := csv.NewWriter(csvOutput{ctx, w})
	cells := make([]string, len(keys))
	headerPending := true
	write := func(rows []ql.Row) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		// Even a wide header must not commit HTTP 200 before the scan
		// starts successfully. An empty result still gets its header.
		if headerPending && len(keys) > 0 {
			if err := cw.Write(keys); err != nil {
				return err
			}
		}
		headerPending = false
		for _, row := range rows {
			if err := ctx.Err(); err != nil {
				return err
			}
			for i, k := range keys {
				cells[i] = row.Fields[k]
			}
			if err := cw.Write(cells); err != nil {
				return err
			}
		}
		clear(cells) // Values can reference a whole decoded block.
		cw.Flush()
		if err := cw.Error(); err != nil {
			return err
		}
		return ctx.Err()
	}
	if err := run(write); err != nil {
		return err
	}
	if headerPending {
		return write(nil)
	}
	return ctx.Err()
}
