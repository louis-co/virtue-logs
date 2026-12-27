package logmcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
)

type selection struct {
	tenant     logdata.Tenant
	start, end time.Time
	values     url.Values
	timeout    time.Duration
}

func instant(v string, anchor time.Time) (time.Time, error) {
	if v == "" || v == "now" {
		return anchor, nil
	}
	if t, err := time.Parse(time.RFC3339Nano, v); err == nil && time.Unix(0, t.UnixNano()).Equal(t) {
		return t.UTC(), nil
	}
	age := strings.TrimPrefix(v, "now-")
	if d, err := ql.Duration(age); err == nil && d > 0 {
		return anchor.Add(-d).UTC(), nil
	}
	return time.Time{}, errors.New("expected RFC3339 timestamp or lookback duration such as 15m")
}

func (s *Server) selectArgs(name string, args object) (selection, error) {
	tenant, err := tenantID(args["tenant"].(string))
	if err != nil || !s.cfg.allowed[tenant] {
		return selection{}, errors.New("tenant outside configured scope")
	}
	now := s.now().UTC()
	endRaw, _ := args["end"].(string)
	if name == "stats_query" {
		endRaw, _ = args["time"].(string)
	}
	end, err := instant(endRaw, now)
	if err != nil {
		return selection{}, err
	}
	start := end.Add(-s.cfg.maxRange)
	if startRaw, ok := args["start"].(string); ok {
		start, err = instant(startRaw, now)
		if err != nil {
			return selection{}, err
		}
	}
	// An exact zero timestamp can denote an open bound in a logs backend.
	if start.UnixNano() == 0 || end.UnixNano() == 0 {
		return selection{}, errors.New("Unix epoch zero cannot be used as a selection boundary")
	}
	if !start.Before(end) || end.Sub(start) > s.cfg.maxRange || !time.Unix(0, start.UnixNano()).Equal(start) || !time.Unix(0, end.UnixNano()).Equal(end) {
		return selection{}, fmt.Errorf("choose a nonempty interval no longer than %s", s.cfg.maxRange)
	}
	form := url.Values{"start": {start.Format(time.RFC3339Nano)}, "end": {end.Format(time.RFC3339Nano)}, "allow_partial_response": {"0"}}
	if name == "stats_query" {
		form.Set("time", form.Get("end"))
	}
	if query, ok := args["query"].(string); ok {
		if unsafeSelection(query) {
			return selection{}, errors.New("LogsQL options and stream_context are disabled to protect request bounds")
		}
		form.Set("query", query)
	}
	if raw, ok := args["step"].(string); ok {
		d, err := ql.Duration(raw)
		if err != nil || d < time.Millisecond {
			return selection{}, errors.New("use a positive step of at least 1ms with up to 1000 buckets")
		}
		// Count actual UTC-aligned buckets, including a partial first one.
		bucket := func(ns int64) int64 {
			n := ns / int64(d)
			if ns%int64(d) < 0 {
				n--
			}
			return n
		}
		if bucket(end.UnixNano()-1)-bucket(start.UnixNano()) >= 1000 {
			return selection{}, errors.New("increase step or reduce range to at most 1000 buckets")
		}
		form.Set("step", d.String())
	}
	var timeout time.Duration
	if raw, ok := args["timeout"].(string); ok {
		d, err := ql.Duration(raw)
		if err != nil || d <= 0 || d > s.cfg.timeout {
			return selection{}, fmt.Errorf("timeout must be positive and no larger than %s", s.cfg.timeout)
		}
		timeout = d
	}
	for _, k := range []string{"limit", "max_value_len", "max_values_per_field", "keep_const_fields", "fields_limit"} {
		if v, ok := args[k]; ok {
			form.Set(k, fmt.Sprint(v))
		}
	}
	switch v := args["field"].(type) {
	case string:
		form.Set("field", v)
	case []string:
		form["field"] = v
	}
	return selection{tenant, start, end, form, timeout}, nil
}

// Disallow query options and neighbor lookups in subqueries too. A remote
// server can fetch context outside both the HTTP bounds and extra_filters.
// Quoted text can still be searched as log data.
func unsafeSelection(query string) bool {
	q := ql.Clean(query)
	var quote byte
	for i := 0; i < len(q); i++ {
		c := q[i]
		if quote != 0 {
			if c == '\\' && quote != 96 {
				i++
				continue
			}
			if c == quote {
				quote = 0
			}
			continue
		}
		if c == '"' || c == '\'' || c == 96 {
			quote = c
			continue
		}
		if len(q)-i >= 7 && strings.EqualFold(q[i:i+7], "options") && strings.HasPrefix(strings.TrimSpace(q[i+7:]), "(") {
			return true
		}
		if c == '|' {
			const contextPipe = "stream_context"
			stage := strings.TrimSpace(q[i+1:])
			if len(stage) >= len(contextPipe) && strings.EqualFold(stage[:len(contextPipe)], contextPipe) {
				return true
			}
		}
	}
	return false
}

var errTooLarge = errors.New("response exceeded the configured size bound, narrow the interval, reduce the limit or project fewer fields")

func (s *Server) request(ctx context.Context, name string, sel selection) ([]byte, error) {
	path, method := "/select/logsql/"+name, http.MethodPost
	var body io.Reader
	if name == "flags" {
		path, method = "/flags", http.MethodGet
	} else {
		deadline, _ := ctx.Deadline()
		d := time.Until(deadline)
		if d <= 0 {
			return nil, context.DeadlineExceeded
		}
		sel.values.Set("timeout", d.String())
		// HTTP step alignment expands the first/last scan buckets. Constrain
		// events within them to the precise authorized time interval.
		if sel.values.Get("step") != "" {
			sel.values.Set("extra_filters", "_time:["+sel.values.Get("start")+","+sel.values.Get("end")+")")
		}
		body = strings.NewReader(sel.values.Encode())
	}
	r, err := http.NewRequestWithContext(ctx, method, s.cfg.url+path, body)
	if err != nil {
		return nil, errors.New("invalid configured upstream")
	}
	r.Header = s.cfg.headers.Clone()
	r.Header.Set("User-Agent", "open-vlogs/ovmcp")
	if name != "flags" {
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		sel.tenant.SetHeaders(r.Header)
	}
	resp, err := s.client.Do(r)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("cannot reach configured logs server")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		// Never forward error bodies, redirect locations, hostnames,
		// transport errors or arbitrary server diagnostics to a model.
		switch resp.StatusCode {
		case 401, 403:
			return nil, fmt.Errorf("upstream denied this operation (HTTP %d)", resp.StatusCode)
		case 400, 422:
			return nil, fmt.Errorf("upstream rejected the query or resource limits (HTTP %d), check LogsQL and narrow the selection", resp.StatusCode)
		default:
			return nil, fmt.Errorf("logs server returned HTTP %d", resp.StatusCode)
		}
	}
	if name != "flags" {
		for key, want := range map[string]uint32{"AccountID": sel.tenant.Account, "ProjectID": sel.tenant.Project} {
			if v := resp.Header.Values(key); len(v) > 1 || len(v) == 1 && v[0] != strconv.FormatUint(uint64(want), 10) {
				return nil, errors.New("upstream tenant differs from configured scope")
			}
		}
	}
	if resp.ContentLength > int64(s.cfg.maxBytes) {
		return nil, errTooLarge
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, int64(s.cfg.maxBytes)+1))
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("incomplete logs response")
	}
	if len(data) > s.cfg.maxBytes {
		return nil, errTooLarge
	}
	// A 200 response can still carry an incomplete result. Check headers
	// and trailers after EOF, including repeated or conflicting indicators.
	for _, h := range []http.Header{resp.Header, resp.Trailer} {
		partial := h.Values("VL-Partial-Response")
		if len(partial) > 0 && !slices.Equal(partial, []string{"false"}) ||
			len(h.Values("X-Open-VLogs-Error")) > 0 || len(h.Values("Content-Range")) > 0 {
			return nil, errors.New("server returned incomplete results")
		}
	}
	if len(resp.Trailer.Values("AccountID")) > 0 || len(resp.Trailer.Values("ProjectID")) > 0 {
		return nil, errors.New("unexpected upstream tenant trailer")
	}
	return data, nil
}

func decodeObject(data []byte) (map[string]json.RawMessage, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(data, &obj); err != nil || obj == nil {
		return nil, errors.New("expected JSON object from logs server")
	}
	return obj, nil
}

func (s *Server) fetch(ctx context.Context, name string, sel selection) (any, error) {
	data, err := s.request(ctx, name, sel)
	if err != nil {
		return nil, err
	}
	switch name {
	case "flags":
		return safeFlags(data), nil
	case "query":
		limit, err := strconv.Atoi(sel.values.Get("limit"))
		if err != nil || limit < 1 || limit > s.cfg.maxRows {
			return nil, errors.New("invalid query limit")
		}
		out := make([]json.RawMessage, 0)
		for line := range bytes.SplitSeq(data, []byte{'\n'}) {
			line = bytes.TrimSpace(line)
			if len(line) == 0 {
				continue
			}
			if len(out) >= limit {
				return nil, errors.New("upstream returned more rows than requested")
			}
			if line[0] != '{' || !json.Valid(line) {
				return nil, errors.New("expected newline-delimited JSON records")
			}
			out = append(out, json.RawMessage(line))
		}
		return out, nil
	}
	obj, err := decodeObject(data)
	if err != nil {
		return nil, err
	}
	field := "values"
	switch name {
	case "hits":
		field = "hits"
	case "facets":
		field = "facets"
	case "stats_query", "stats_query_range":
		if string(obj["status"]) != `"success"` {
			return nil, errors.New("statistics request was unsuccessful")
		}
		nested, err := decodeObject(obj["data"])
		if err != nil {
			return nil, err
		}
		obj = nested
		field = "result"
	}
	var items []json.RawMessage
	if err := json.Unmarshal(obj[field], &items); err != nil || items == nil {
		return nil, errors.New("unexpected result shape from logs server")
	}
	if len(items) > s.cfg.maxRows {
		return nil, errors.New("too many result series or fields, narrow the query")
	}
	return json.RawMessage(data), nil
}

// A positive allowlist keeps future flags, arbitrary string values, paths
// and listening addresses out of tool results, even on an older backend.
var visibleFlags = []string{
	"retentionPeriod", "futureRetention", "insert.maxLineSizeBytes", "insert.maxFieldsPerLine", "insert.maxRequestSize",
	"search.maxQueryDuration", "search.maxQueueDuration", "search.maxConcurrentRequests", "search.maxTimeRange", "search.maxQueryTimeRange",
	"search.maxMemoryPerQuery", "search.maxQueryLen", "search.allowPartialResponse", "storage.minFreeDiskSpaceBytes", "retention.maxDiskSpaceUsageBytes", "retention.maxDiskUsagePercent",
}
var scalarFlag = regexp.MustCompile(`^(?:true|false|(?:[0-9]+(?:\.[0-9]+)?(?:ns|us|µs|ms|s|m|h|d|w|y|M|KiB|MiB|GiB|TiB|KB|MB|GB|TB|B)?)+)$`)

func safeFlags(raw []byte) map[string]string {
	out := map[string]string{}
	sc := bufio.NewScanner(bytes.NewReader(raw))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		name, v, ok := strings.Cut(strings.TrimPrefix(line, "-"), "=")
		if !ok || !slices.Contains(visibleFlags, name) {
			continue
		}
		if parsed, err := strconv.Unquote(v); err == nil {
			v = parsed
		}
		if len(v) <= 64 && scalarFlag.MatchString(v) {
			out[name] = v
		}
	}
	return out
}
