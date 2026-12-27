// Package collector implements the log-only Open VLogs agent. Its HTTP sink
// acknowledges writes after a local durable commit. Required queues retry unacknowledged writes.
package collector

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/credential"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"golang.org/x/net/http/httpguts"
	"golang.org/x/oauth2"
)

// Secret is a reference, never the secret itself. Files are reopened on each
// attempt to accommodate projected service account and rotated credentials.
type Secret struct{ Env, File string }

func (s Secret) configured() bool { return s.Env != "" || s.File != "" }
func (s Secret) read() (string, error) {
	return (credential.Source{Env: s.Env, File: s.File}).Read()
}

type Destination struct {
	URL, Format                                      string
	Headers                                          http.Header
	Bearer, Username, Password                       Secret
	OAuth2                                           OAuth2Config
	ProxyURL, ProxyCAFile                            string
	ProxyUsername, ProxyPassword                     Secret
	CAFile, CertFile, KeyFile, ServerName            string
	MaxDiskBytes, RateLimit                          int64
	Timeout, RetryMin, RetryMax, TLSHandshakeTimeout time.Duration
	// A custom resolver is useful for isolated service discovery domains.
	Resolver *net.Resolver
	// OverflowPolicy defaults to reject. Only a drop-oldest replica
	// explicitly accepts discarding unacknowledged packets under pressure.
	OverflowPolicy     string
	UnlimitedDiskBytes bool
	// By default even 400 and 404 are retained so an incorrect remote
	// configuration is recoverable.
	DropInvalid bool
	KeepPath    bool
}

type remote struct {
	cfg             Destination
	key, requestURL string
	client          *http.Client
	oauth           *oauthClient
	service         *srvRoute
}

func endpoint(raw string, withAuth bool) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" || (u.Scheme != "https" && u.Scheme != "http") {
		return nil, errors.New("expected an HTTP(S) URL without credentials or fragments")
	}
	if withAuth && u.Scheme != "https" && u.Hostname() != "localhost" && !net.ParseIP(u.Hostname()).IsLoopback() {
		return nil, errors.New("credentials require HTTPS outside loopback")
	}
	return u, nil
}

func tlsClientConfig(ca, cert, key, serverName string) (*tls.Config, error) {
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: serverName}
	if ca != "" {
		pem, err := os.ReadFile(ca)
		if err != nil {
			return nil, errors.New("cannot open trusted CA bundle")
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("invalid trusted CA bundle")
		}
		cfg.RootCAs = pool
	}
	if cert != "" || key != "" {
		pair, err := tls.LoadX509KeyPair(cert, key)
		if err != nil {
			return nil, errors.New("cannot load client certificate and key")
		}
		cfg.Certificates = []tls.Certificate{pair}
	}
	return cfg, nil
}

func httpClient(ca, cert, key, serverName string, timeout time.Duration) (*http.Client, error) {
	cfg, err := tlsClientConfig(ca, cert, key, serverName)
	if err != nil {
		return nil, err
	}
	tr := &http.Transport{
		TLSClientConfig: cfg, ForceAttemptHTTP2: true,
		DialContext:         (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSHandshakeTimeout: 10 * time.Second, IdleConnTimeout: 90 * time.Second, MaxIdleConnsPerHost: 2,
		MaxResponseHeaderBytes: 64 << 10,
	}
	return &http.Client{Transport: tr, Timeout: timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, nil
}

func newRemote(c Destination) (*remote, error) {
	if c.MaxDiskBytes == 0 && !c.UnlimitedDiskBytes {
		c.MaxDiskBytes = 256 << 20
	}
	if c.Timeout == 0 {
		c.Timeout = time.Minute
	}
	if c.RetryMin == 0 {
		c.RetryMin = time.Second
	}
	if c.RetryMax == 0 {
		c.RetryMax = time.Minute
	}
	if c.TLSHandshakeTimeout == 0 {
		c.TLSHandshakeTimeout = 20 * time.Second
	}
	if c.MaxDiskBytes < 0 || c.RateLimit < 0 || c.Timeout < 0 || c.TLSHandshakeTimeout < 0 || c.RetryMin < time.Millisecond || c.RetryMax < c.RetryMin || c.RetryMax > 24*time.Hour {
		return nil, errors.New("invalid destination capacity, rate, timeout or retry interval")
	}
	if c.Username.configured() != c.Password.configured() || c.Bearer.configured() && c.Username.configured() || c.OAuth2.configured() && (c.Bearer.configured() || c.Username.configured()) {
		return nil, errors.New("use one of bearer token, basic username and password, or OAuth2")
	}
	protected := c.Bearer.configured() || c.Username.configured() || c.OAuth2.configured()
	headers := make(http.Header)
	for name, values := range c.Headers {
		if !httpguts.ValidHeaderFieldName(name) {
			return nil, errors.New("invalid remote header name")
		}
		if !strings.EqualFold(name, "AccountID") && !strings.EqualFold(name, "ProjectID") && !strings.EqualFold(name, "Content-Type") {
			protected = true
		}
		for _, v := range values {
			if !httpguts.ValidHeaderFieldValue(v) {
				return nil, errors.New("invalid remote header")
			}
			headers.Add(name, v)
		}
	}
	c.Headers = headers
	u, err := endpoint(c.URL, protected)
	if err != nil {
		return nil, err
	}
	if c.Format == "" {
		c.Format = "jsonline"
		if strings.HasSuffix(u.Path, "/native") {
			c.Format = "native"
		}
	}
	if !c.KeepPath && (u.Path == "" || u.Path == "/") {
		u.Path = "/insert/" + c.Format
	}
	switch c.Format {
	case "native":
		if !strings.HasSuffix(u.Path, "/native") {
			return nil, errors.New("native remote write URL must end in /native")
		}
		values, err := url.ParseQuery(u.RawQuery)
		if err != nil || values.Has("version") && (len(values["version"]) != 1 || values.Get("version") != "v1") {
			return nil, errors.New("expected native protocol version v1")
		}
		values.Set("version", "v1")
		u.RawQuery = values.Encode()
		if strings.HasSuffix(u.Path, "/multitenant/native") && (c.Headers.Get("AccountID") != "" || c.Headers.Get("ProjectID") != "") {
			return nil, errors.New("tenant overrides require a single-tenant endpoint")
		}
	case "jsonline":
		if strings.HasSuffix(strings.TrimSuffix(u.Path, "/"), "/native") {
			return nil, errors.New("jsonline cannot be sent to a native endpoint")
		}
	default:
		return nil, errors.New("unknown remote write format")
	}
	c.URL = u.String()
	if _, err := logdata.TenantFromHeader(c.Headers); err != nil {
		return nil, err
	}
	for name, values := range c.Headers {
		switch strings.ToLower(name) {
		case "accountid", "projectid":
			if len(values) != 1 || values[0] == "" {
				return nil, errors.New("tenant headers require exactly one value")
			}
		case "content-type":
			if c.Format != "jsonline" || len(values) != 1 || !JSONContentType(values[0]) {
				return nil, errors.New("content-type override requires a supported JSON line media type")
			}
		case "authorization", "cookie", "proxy-authorization", "content-encoding", "content-length", "host", "transfer-encoding", "connection", "proxy-connection", "upgrade", "trailer", "te":
			return nil, errors.New("reserved remote header, use credential options for authentication")
		}
	}
	for _, s := range []Secret{c.Bearer, c.Username, c.Password} {
		if _, err := s.read(); err != nil {
			return nil, err
		}
	}
	// Stable destination identities prevent queued batches from being sent
	// to a different server or tenant when flags are reordered on restart.
	identity := c.URL + "\x00" + c.Headers.Get("AccountID") + "\x00" + c.Headers.Get("ProjectID")
	d := &remote{cfg: c, key: fmt.Sprintf("%x", sha256.Sum256([]byte(identity)))}
	if err := d.configureTransport(u, protected); err != nil {
		return nil, err
	}
	if c.OAuth2.configured() {
		d.oauth, err = newOAuth(c.OAuth2, c.Timeout, c.TLSHandshakeTimeout)
		if err != nil {
			return nil, err
		}
	}
	return d, nil
}

func JSONContentType(s string) bool {
	switch strings.ToLower(s) {
	case "application/json", "application/stream+json", "application/jsonl", "application/x-ndjson":
		return true
	}
	return false
}

func (d *remote) authorize(req *http.Request) error {
	if d.cfg.Bearer.configured() {
		token, err := d.cfg.Bearer.read()
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+token)
	} else if d.cfg.Username.configured() {
		name, err := d.cfg.Username.read()
		if err != nil {
			return err
		}
		password, err := d.cfg.Password.read()
		if err != nil {
			return err
		}
		req.SetBasicAuth(name, password)
	}
	return nil
}

type response struct {
	// Zero for local failures before contacting the receiver. An attempted
	// request without a status is a transport failure.
	started     time.Time
	nonstandard bool
	status      int
	retryAfter  time.Duration
	skipped     uint64
}

// Only expose status codes. Go HTTP errors can include the full URL, and
// receiver error bodies can echo source logs or authentication details.
func (d *remote) send(ctx context.Context, t logdata.Tenant, body []byte) response {
	ctx, cancel := context.WithTimeout(ctx, d.cfg.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.requestURL, bytes.NewReader(body))
	if err != nil || d.authorize(req) != nil {
		return response{}
	}
	if d.service != nil && d.cfg.ProxyURL != "" {
		// A forward proxy dials the origin on our behalf. Resolve locally
		// before constructing the absolute HTTP URL or CONNECT authority.
		started := time.Now()
		addresses, err := d.service.addresses(ctx)
		if err != nil {
			return response{started: started}
		}
		req.URL.Host = addresses[0]
		if req.URL.Scheme == "http" {
			req.Host = req.URL.Host
		}
	}
	var token *oauth2.Token
	if d.oauth != nil {
		token, err = d.oauth.access(ctx)
		if err != nil {
			return response{}
		}
		token.SetAuthHeader(req)
	}
	t.SetHeaders(req.Header)
	for k, values := range d.cfg.Headers {
		req.Header[http.CanonicalHeaderKey(k)] = values
	}
	if req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/stream+json")
	}
	if d.cfg.Format == "native" {
		req.Header.Set("Content-Type", "application/octet-stream")
	}
	req.Header.Set("Content-Encoding", "zstd")
	req.Header.Set("User-Agent", "ovagent")
	started := time.Now()
	res, err := d.client.Do(req)
	if err != nil {
		return response{started: started}
	}
	defer res.Body.Close()
	if token != nil && res.StatusCode == http.StatusUnauthorized {
		d.oauth.invalidate(ctx, token)
	}
	n, bodyErr := io.Copy(io.Discard, io.LimitReader(res.Body, 32<<10))
	skipped, skipErr := strconv.ParseUint(res.Header.Get("X-Open-VLogs-Skipped"), 10, 64)
	values := res.Header.Values("X-Open-VLogs-Skipped")
	invalid := bodyErr != nil || n != 0 || len(values) > 1 || len(values) == 1 && skipErr != nil || len(res.Trailer) > 0
	return response{started: started, status: res.StatusCode, skipped: skipped, nonstandard: invalid, retryAfter: retryAfter(res.Header.Get("Retry-After"))}
}

func retryAfter(s string) time.Duration {
	if seconds, err := strconv.ParseUint(s, 10, 32); err == nil {
		return min(time.Duration(seconds)*time.Second, time.Hour)
	}
	if stamp, err := http.ParseTime(s); err == nil {
		return min(max(time.Until(stamp), 0), time.Hour)
	}
	return 0
}
