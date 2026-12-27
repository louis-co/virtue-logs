package migrate

import (
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

const replayBodyLimit = 4 << 20

type ReplayConfig struct {
	SourceURL, DestinationURL string
	Manifest                  string
	Timeout                   time.Duration
}

// ReplayReport identifies a request by its one-based position. Manifest
// names, like queries, may contain private data.
type ReplayReport struct {
	Request     int    `json:"request"`
	API         string `json:"api"`
	Source      int    `json:"source_items"`
	Destination int    `json:"destination_items"`
	Equal       bool   `json:"equal"`
}

type ReplaySummary struct {
	Compared  int `json:"compared"`
	Different int `json:"different"`
}

// Replay validates the entire manifest and both endpoint configurations before sending
// the first form. A failed read is never treated as a comparable result.
func Replay(ctx context.Context, c ReplayConfig, get func(string) string, report func(ReplayReport) error) (ReplaySummary, error) {
	var summary ReplaySummary
	if c.Timeout < time.Millisecond || c.Timeout > 5*time.Minute {
		return summary, errors.New("replay timeout must be 1ms to 5m")
	}
	tenants, requests, err := loadReplay(ctx, c.Manifest)
	if err != nil {
		return summary, err
	}
	reader := func(key string) string {
		if get == nil || strings.HasPrefix(key, destinationEnv+"WRITE_") {
			return ""
		}
		return get(key)
	}
	src, err := replayEndpoint(c.SourceURL, tenants.source, c.Timeout, sourceEnv, reader)
	if err != nil {
		return summary, fmt.Errorf("source: %w", err)
	}
	defer src.http.CloseIdleConnections()
	dst, err := replayEndpoint(c.DestinationURL, tenants.destination, c.Timeout, destinationEnv, reader)
	if err != nil {
		return summary, fmt.Errorf("destination: %w", err)
	}
	defer dst.http.CloseIdleConnections()
	if strings.EqualFold(src.url, dst.url) {
		return summary, errors.New("choose distinct replay servers")
	}
	for i, r := range requests {
		r.form.Set("timeout", c.Timeout.String())
		a, err := r.fetch(ctx, src, false)
		if err != nil {
			return summary, fmt.Errorf("request %d source: %w", i+1, err)
		}
		b, err := r.fetch(ctx, dst, true)
		if err != nil {
			return summary, fmt.Errorf("request %d destination: %w", i+1, err)
		}
		result := ReplayReport{i + 1, r.api, len(a), len(b), slices.Equal(a, b)}
		if err := ctx.Err(); err != nil {
			return summary, err
		}
		summary.Compared++
		if !result.Equal {
			summary.Different++
		}
		if report != nil && report(result) != nil {
			return summary, errors.New("cannot write replay report")
		}
	}
	return summary, ctx.Err()
}

func replayEndpoint(base string, tenant logdata.Tenant, timeout time.Duration, prefix string, get func(string) string) (*endpoint, error) {
	u, err := url.Parse(base)
	if err != nil || len(base) > 4096 || (u.Path != "" && u.Path != "/") || u.RawPath != "" || strings.ContainsAny(base, "#%") {
		return nil, errors.New("expected an HTTP(S) origin without a path or parameters")
	}
	e, err := connect(base, tenant, timeout, prefix, get)
	if err != nil {
		return nil, err
	}
	// Keep credentials and query bodies on direct connections to the two
	// explicitly configured origins, independently of proxy environment.
	tr := e.http.Transport.(*http.Transport)
	tr.Proxy = nil
	tr.DisableKeepAlives = true
	return e, nil
}

func (r replayRequest) fetch(ctx context.Context, e *endpoint, destination bool) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	res, err := e.request(ctx, "/select/logsql/"+r.api, "application/x-www-form-urlencoded", e.auth, strings.NewReader(r.form.Encode()))
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	h := res.Header
	if res.StatusCode != http.StatusOK || !slices.Equal(h.Values("VL-Partial-Response"), []string{"false"}) || incomplete(h) {
		return nil, errors.New("expected HTTP 200 and a complete response")
	}
	// Only Open VLogs /query always declares its effective scope. Check
	// any such declaration on the other endpoints as well.
	declaresScope := len(h.Values("X-Open-VLogs-Tenant")) > 0 || len(h.Values("X-Open-VLogs-Query-Scope")) > 0
	if declaresScope || destination && r.api == "query" {
		e.requireScope = true
		if err := e.checkScope(h); err != nil {
			return nil, err
		}
	}
	want := "application/json"
	if r.api == "query" {
		want = "application/stream+json"
	}
	ct, params, err := mime.ParseMediaType(h.Get("Content-Type"))
	badCharset := params["charset"] != "" && !strings.EqualFold(params["charset"], "utf-8")
	if err != nil || len(h.Values("Content-Type")) != 1 || ct != want || badCharset || len(h.Values("Content-Encoding")) != 0 {
		return nil, errors.New("unexpected response encoding or media type")
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, replayBodyLimit+1))
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil || len(body) > replayBodyLimit || !queryFinished(res) || len(res.Trailer.Values("VL-Partial-Response")) != 0 {
		return nil, errors.New("incomplete response or exceeds 4 MiB")
	}
	return r.results(ctx, body)
}
