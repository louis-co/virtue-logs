package migrate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
)

const (
	replayManifestLimit = 1 << 20
	replayRequestLimit  = 100
	replayResultLimit   = 10000
)

type replayRequest struct {
	api     string
	ordered bool
	form    url.Values
}

var (
	replayInstant  = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?Z$`)
	replayDuration = regexp.MustCompile(`^[1-9][0-9]{0,7}(ms|s|m|h)$`)
	replayField    = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_.-]{0,127}$`)
	// Conservative even in quoted strings and subqueries. Options can lift
	// global bounds or allow partial reads. Neighbors can escape the window.
	unsafeReplay = regexp.MustCompile(`(?i)\b(options|stream_context|ignore_global_time_filter|allow_partial_response|time_offset)\b|\$[a-z_{]|[\x00#;]`)
)

func replayTime(s string) (time.Time, bool) {
	t, err := time.Parse(time.RFC3339Nano, s)
	return t, err == nil && replayInstant.MatchString(s) && validInstant(t) && t.UnixNano() > 0
}

type replayTenants struct {
	source, destination logdata.Tenant
}

func parseReplayTenant(value any) (logdata.Tenant, bool) {
	raw, _ := value.(string)
	a, b, _ := strings.Cut(raw, ":")
	tenant, err := logdata.ParseTenant(a, b)
	return tenant, err == nil && tenant.String() == raw
}

func loadReplay(ctx context.Context, path string) (replayTenants, []replayRequest, error) {
	var zero replayTenants
	bad := errors.New("expected a local regular manifest file of at most 1 MiB")
	if err := ctx.Err(); err != nil {
		return zero, nil, err
	}
	if info, err := os.Stat(path); err != nil || !info.Mode().IsRegular() || info.Size() > replayManifestLimit {
		return zero, nil, bad
	}
	f, err := os.Open(path)
	if err != nil {
		return zero, nil, bad
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, replayManifestLimit+1))
	if err != nil || len(data) > replayManifestLimit {
		return zero, nil, bad
	}
	root, err := replayObject(ctx, data)
	if ctx.Err() != nil {
		return zero, nil, ctx.Err()
	}
	items, _ := root["requests"].([]any)
	if err != nil || len(items) < 1 || len(items) > replayRequestLimit {
		return zero, nil, errors.New("expected strict JSON with tenant, optional destination_tenant and 1..100 requests")
	}
	for key := range root {
		if key != "tenant" && key != "destination_tenant" && key != "requests" {
			return zero, nil, errors.New("unknown replay manifest field")
		}
	}
	source, ok := parseReplayTenant(root["tenant"])
	if !ok {
		return zero, nil, errors.New("expected canonical numeric tenant account:project")
	}
	destination := source
	if value, present := root["destination_tenant"]; present {
		destination, ok = parseReplayTenant(value)
		if !ok {
			return zero, nil, errors.New("expected canonical numeric destination_tenant account:project")
		}
	}
	seen := map[string]bool{}
	var requests []replayRequest
	for i, item := range items {
		if err := ctx.Err(); err != nil {
			return zero, nil, err
		}
		obj, _ := item.(map[string]any)
		name, _ := obj["name"].(string)
		if strings.TrimSpace(name) == "" || len(name) > 128 || seen[name] {
			return zero, nil, fmt.Errorf("request %d: expected a unique nonempty name up to 128 bytes", i+1)
		}
		seen[name] = true
		r, err := parseReplayRequest(obj)
		if err != nil {
			return zero, nil, fmt.Errorf("request %d: %w", i+1, err)
		}
		requests = append(requests, r)
	}
	return replayTenants{source, destination}, requests, nil
}

func parseReplayRequest(obj map[string]any) (replayRequest, error) {
	var r replayRequest
	api, _ := obj["api"].(string)
	order, _ := obj["order"].(string)
	query, _ := obj["query"].(string)
	start, _ := obj["start"].(string)
	end, _ := obj["end"].(string)
	from, okStart := replayTime(start)
	to, okEnd := replayTime(end)
	if !okStart || !okEnd || !from.Before(to) || to.Sub(from) > 31*24*time.Hour {
		return r, errors.New("expected fixed UTC start and end spanning at most 31 days")
	}
	if order != "ordered" && order != "unordered" {
		return r, errors.New("set order to ordered or unordered")
	}
	if strings.TrimSpace(query) == "" || len(query) > 16<<10 || unsafeReplay.MatchString(query) {
		return r, errors.New("empty, oversized or unsafe query, see docs/query-replay.md")
	}
	form := url.Values{"start": {start}, "end": {end}, "query": {query}, "allow_partial_response": {"0"}}
	var stepSize, offset time.Duration
	switch api {
	case "query":
	case "stats_query":
		form.Set("time", end)
	case "hits", "stats_query_range":
		step, _ := obj["step"].(string)
		d, err := time.ParseDuration(step)
		if err != nil || !replayDuration.MatchString(step) || d > 24*time.Hour {
			return r, errors.New("expected a positive step up to 24h")
		}
		stepSize = d
		form.Set("step", step)
	default:
		return r, errors.New("unsupported query API")
	}
	// Never forward an arbitrary parameter, path, tenant or HTTP header.
	for k, v := range obj {
		switch {
		case k == "name" || k == "api" || k == "query" || k == "order" || k == "start" || k == "end":
		case k == "step" && form.Has("step"):
		case k == "offset" && form.Has("step"):
			s, _ := v.(string)
			d, err := time.ParseDuration(s)
			if err != nil || !replayDuration.MatchString(s) || d > 24*time.Hour {
				return r, errors.New("invalid bucket offset")
			}
			offset = d
			form.Set(k, s)
		case k == "limit" && api == "query", k == "fields_limit" && api == "hits":
			number, _ := v.(json.Number)
			n, err := number.Int64()
			if err != nil || n < 1 || n > replayResultLimit {
				return r, errors.New("expected integer limit in 1..10000")
			}
			form.Set(k, number.String())
		case k == "fields" && api == "hits":
			list, _ := v.([]any)
			if len(list) < 1 || len(list) > 16 {
				return r, errors.New("expected 1..16 grouping fields")
			}
			seen := map[string]bool{}
			for _, value := range list {
				s, _ := value.(string)
				if !replayField.MatchString(s) || seen[s] {
					return r, errors.New("invalid or repeated grouping field")
				}
				seen[s] = true
				form.Add("field", s)
			}
		default:
			return r, errors.New("unknown or inapplicable request field")
		}
	}
	if stepSize > 0 {
		// Both servers align the scan outwards to bucket edges.
		first := ql.Bucket(from.UnixNano(), stepSize, offset)
		last := ql.Bucket(to.UnixNano()-1, stepSize, offset)
		if first <= 0 || (last-first)/int64(stepSize) >= replayResultLimit || last+int64(stepSize) <= 0 {
			return r, errors.New("expected at most 10000 aligned buckets within timestamp range")
		}
	}
	return replayRequest{api, order == "ordered", form}, nil
}
