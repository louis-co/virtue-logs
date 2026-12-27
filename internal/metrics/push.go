package metrics

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"golang.org/x/net/http/httpguts"
)

const ContentType = "text/plain; version=0.0.4; charset=utf-8"

type Options struct {
	ExposeMetadata, DisableCompression bool
	URLs, ExtraLabels, Headers         []string
	Interval                           time.Duration
}

type endpoint struct {
	url           string
	total, failed atomic.Uint64
	lastSuccess   atomic.Int64
}

type Pusher struct {
	endpoints []*endpoint
	labels    []string
	headers   http.Header
	interval  time.Duration
	compress  bool
	client    *http.Client
}

var labelName = regexp.MustCompile("^[a-zA-Z_][a-zA-Z0-9_]*$")

func pushLabels(items []string) ([]string, error) {
	used := map[string]bool{"type": true, "reason": true, "node": true, "path": true, "version": true, "state": true, "le": true, "quantile": true, "operation": true, "protocol": true, "code": true, "outcome": true}
	var labels []string
	for _, s := range items {
		key, raw, ok := strings.Cut(s, "=")
		if !ok || !labelName.MatchString(key) || used[key] || strings.HasPrefix(key, "__") {
			return nil, errors.New("invalid, reserved or duplicate pushmetrics.extraLabel name")
		}
		value, err := strconv.Unquote(raw)
		if err != nil || !strings.HasPrefix(raw, "\"") || !utf8.ValidString(value) || strings.ContainsRune(value, '\r') {
			return nil, errors.New("pushmetrics.extraLabel needs a double quoted UTF-8 value")
		}
		labels = append(labels, key, value)
		used[key] = true
	}
	return labels, nil
}
func pushHeaders(items []string) (http.Header, error) {
	h := make(http.Header)
	for _, s := range items {
		k, v, found := strings.Cut(s, ":")
		if !found || !httpguts.ValidHeaderFieldName(k) {
			return nil, errors.New("invalid pushmetrics.header name")
		}
		k = http.CanonicalHeaderKey(k)
		switch k {
		case "Host", "Proxy-Authorization", "Content-Encoding", "Content-Type", "Content-Length", "Transfer-Encoding", "Trailer", "Connection", "Upgrade", "Te", "Proxy-Connection":
			return nil, errors.New("reserved pushmetrics.header name")
		}
		v = strings.TrimSpace(v)
		if strings.HasPrefix(v, "env:") {
			v = os.Getenv(strings.TrimPrefix(v, "env:"))
		} else {
			l := strings.ToLower(k)
			for _, part := range []string{"auth", "key", "cookie", "token", "secret", "credential", "password"} {
				if strings.Contains(l, part) {
					return nil, errors.New("use env:NAME for sensitive pushmetrics.header values")
				}
			}
		}
		if v == "" || !httpguts.ValidHeaderFieldValue(v) {
			return nil, errors.New("missing or invalid pushmetrics.header value")
		}
		h.Add(k, v)
	}
	return h, nil
}

// NewPusher validates every option before any goroutine or network request
// starts. Errors omit URLs, request headers, credentials and response bodies.
func NewPusher(o Options) (*Pusher, error) {
	if len(o.URLs) == 0 {
		if len(o.ExtraLabels) > 0 || len(o.Headers) > 0 {
			return nil, errors.New("pushmetrics.url is required with labels or headers")
		}
		return nil, nil
	}
	if o.Interval == 0 {
		o.Interval = 10 * time.Second
	}
	if o.Interval < time.Millisecond || len(o.URLs) > 128 {
		return nil, errors.New("invalid metrics push interval or too many destinations")
	}
	labels, err := pushLabels(o.ExtraLabels)
	if err != nil {
		return nil, err
	}
	headers, err := pushHeaders(o.Headers)
	if err != nil {
		return nil, err
	}
	p := &Pusher{labels: labels, headers: headers, interval: o.Interval, compress: !o.DisableCompression}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = nil
	p.client = &http.Client{Transport: tr, Timeout: min(30*time.Second, o.Interval), CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	for i, raw := range o.URLs {
		if strings.HasPrefix(raw, "env:") {
			raw = os.Getenv(strings.TrimPrefix(raw, "env:"))
		}
		u, err := url.Parse(raw)
		if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" || u.Scheme != "http" && u.Scheme != "https" {
			return nil, fmt.Errorf("invalid pushmetrics.url at position %d", i+1)
		}
		if len(headers) > 0 && u.Scheme == "http" && u.Hostname() != "localhost" && !net.ParseIP(u.Hostname()).IsLoopback() {
			return nil, errors.New("push metrics headers require HTTPS or loopback")
		}
		p.endpoints = append(p.endpoints, &endpoint{url: raw})
	}
	return p, nil
}

func (p *Pusher) Run(ctx context.Context, collect func(extra []string) []byte) {
	defer p.client.CloseIdleConnections()
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.send(ctx, collect(p.labels))
		}
	}
}

func (p *Pusher) send(ctx context.Context, data []byte) {
	if p.compress {
		var b bytes.Buffer
		gz, _ := gzip.NewWriterLevel(&b, gzip.BestSpeed)
		_, _ = gz.Write(data)
		_ = gz.Close()
		data = b.Bytes()
	}
	var wg sync.WaitGroup
	for _, ep := range p.endpoints {
		wg.Go(func() {
			ep.total.Add(1)
			req, err := http.NewRequestWithContext(ctx, "POST", ep.url, bytes.NewReader(data))
			if err != nil {
				ep.failed.Add(1)
				return
			}
			req.Header = p.headers.Clone()
			req.Header.Set("Content-Type", ContentType)
			if p.compress {
				req.Header.Set("Content-Encoding", "gzip")
			}
			resp, err := p.client.Do(req)
			if err != nil {
				ep.failed.Add(1)
				return
			}
			defer resp.Body.Close()
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 65536))
			if resp.StatusCode/100 != 2 {
				ep.failed.Add(1)
				return
			}
			ep.lastSuccess.Store(time.Now().Unix())
		})
	}
	wg.Wait()
}

func (p *Pusher) Append(r *Report) {
	if p == nil {
		return
	}
	for i, ep := range p.endpoints {
		id := strconv.Itoa(i)
		r.Counter("open_vlogs_push_requests_total", "Push attempts by destination index.", ep.total.Load(), "node", id)
		r.Counter("open_vlogs_push_errors_total", "Failed attempts by destination index.", ep.failed.Load(), "node", id)
		r.Gauge("open_vlogs_push_last_success_seconds", "Unix timestamp of the last accepted push, zero until first success.", ep.lastSuccess.Load(), "node", id)
	}
}
