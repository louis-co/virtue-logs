package alertrules

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// A rule must never treat a truncated vector, partial response or a permission
// failure as an empty set of alerts.
type vectorResponse struct {
	header   http.Header
	code     int
	body     bytes.Buffer
	overflow bool
}

func (v *vectorResponse) Header() http.Header { return v.header }
func (v *vectorResponse) WriteHeader(code int) {
	if v.code == 0 {
		v.code = code
	}
}
func (v *vectorResponse) Write(p []byte) (int, error) {
	v.WriteHeader(200)
	if v.body.Len()+len(p) > 16<<20 {
		v.overflow = true
		return 0, errors.New("rule result exceeds 16 MiB")
	}
	return v.body.Write(p)
}

type vectorItem struct {
	Metric map[string]string `json:"metric"`
	Value  []json.RawMessage `json:"value"`
}

func (cfg Config) query(ctx context.Context, g *group, r *rule, at time.Time) ([]Sample, error) {
	ctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	params := url.Values{}
	maps.Copy(params, g.params)
	params.Set("query", r.status.Query)
	params.Set("time", at.UTC().Format(time.RFC3339Nano))
	params.Set("allow_partial_response", "false")
	if !r.explicitTime {
		params.Set("start", at.Add(-g.lookback).UTC().Format(time.RFC3339Nano))
		params.Set("end", params.Get("time"))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "/select/logsql/stats_query", strings.NewReader(params.Encode()))
	if err != nil {
		return nil, err
	}
	req.RequestURI = req.URL.RequestURI()
	maps.Copy(req.Header, cfg.Headers.Clone())
	g.tenant.SetHeaders(req.Header)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Accept-Encoding", "identity")
	out := &vectorResponse{header: http.Header{}}
	cfg.Handler.ServeHTTP(out, req)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if out.code != http.StatusOK {
		return nil, fmt.Errorf("stats_query returned HTTP %d", out.code)
	}
	if out.overflow || out.header.Get("X-Open-VLogs-Error") != "" || (out.header.Get("VL-Partial-Response") != "" && out.header.Get("VL-Partial-Response") != "false") {
		return nil, errors.New("incomplete or oversized stats_query response")
	}
	if out.header.Get("AccountID") != "" || out.header.Get("ProjectID") != "" {
		tenant, err := logdata.TenantFromHeader(out.header)
		if err != nil || tenant != g.tenant {
			return nil, errors.New("stats_query tenant differs from the rule group")
		}
	}
	return decodeVector(out.body.Bytes(), g.limit)
}

func decodeVector(body []byte, limit int) ([]Sample, error) {
	var reply struct {
		Status    string
		IsPartial bool
		Data      struct {
			ResultType string
			Result     []vectorItem
		}
	}
	if err := json.Unmarshal(body, &reply); err != nil || reply.Status != "success" || reply.IsPartial || reply.Data.ResultType != "vector" || reply.Data.Result == nil {
		return nil, errors.New("expected a complete stats_query vector")
	}
	n := len(reply.Data.Result)
	if limit > 0 && n > limit {
		return nil, fmt.Errorf("rule returned %d results, exceeding limit %d", n, limit)
	}
	samples := make([]Sample, 0, n)
	for _, item := range reply.Data.Result {
		var timestamp json.Number
		var value string
		if item.Metric == nil || len(item.Value) != 2 || json.Unmarshal(item.Value[0], &timestamp) != nil || json.Unmarshal(item.Value[1], &value) != nil {
			return nil, errors.New("invalid stats_query sample")
		}
		if _, err := strconv.ParseFloat(value, 64); err != nil {
			return nil, errors.New("expected a numeric stats_query value")
		}
		if _, err := timestamp.Float64(); err != nil {
			return nil, errors.New("expected a numeric stats_query timestamp")
		}
		name := item.Metric["__name__"]
		delete(item.Metric, "__name__")
		if name != "" {
			setLabel(item.Metric, "stats_result", name)
		}
		samples = append(samples, Sample{Labels: item.Metric, Value: value, Timestamp: timestamp})
	}
	return samples, nil
}

func setLabel(labels map[string]string, key, value string) {
	if prev, ok := labels[key]; ok && prev != value {
		name := "exported_" + key
		for {
			if _, exists := labels[name]; !exists {
				break
			}
			name = "exported_" + name
		}
		labels[name] = prev
	}
	labels[key] = value
}
