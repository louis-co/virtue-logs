package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

type streamReader struct {
	tenant       logdata.Tenant
	start, end   time.Time
	origin, auth string
	client       *http.Client
	destination  bool
	scope        string
}

// Follow replay's direct-origin, read-credential-only contract. Configure
// both readers before the first lookup, even if no source IDs are found.
func newStreamReader(c options, destination bool, get func(string) string) (*streamReader, error) {
	raw, prefix, t := c.SourceURL, "OVMIGRATE_SOURCE_", c.SourceTenant
	if destination {
		raw, prefix, t = c.DestinationURL, "OVMIGRATE_DESTINATION_", c.DestinationTenant
	}
	u, err := url.Parse(raw)
	if err != nil || len(raw) > 4096 || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery ||
		(u.Path != "" && u.Path != "/") || strings.ContainsAny(raw, "#%") || (u.Scheme != "https" && u.Scheme != "http") {
		return nil, errors.New("expected a plain HTTP(S) origin without credentials, path or parameters")
	}
	r := &streamReader{
		tenant: t, start: c.Start, end: c.End,
		destination: destination, origin: strings.TrimSuffix(raw, "/"),
	}
	token, user, password := get(prefix+"BEARER_TOKEN"), get(prefix+"USERNAME"), get(prefix+"PASSWORD")
	switch {
	case token != "":
		if user != "" || password != "" || strings.ContainsAny(token, "\t \r\n") {
			return nil, errors.New("invalid or conflicting authentication settings")
		}
		r.auth = "Bearer " + token
	case user != "" || password != "":
		if user == "" || password == "" || strings.Contains(user, ":") {
			return nil, errors.New("expected both username and password")
		}
		req := http.Request{Header: make(http.Header)}
		req.SetBasicAuth(user, password)
		r.auth = req.Header.Get("Authorization")
	}
	if r.auth != "" && u.Scheme != "https" && !strings.EqualFold(u.Hostname(), "localhost") && !net.ParseIP(u.Hostname()).IsLoopback() {
		return nil, errors.New("credentials require HTTPS outside loopback")
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if path := get(prefix + "CA_FILE"); path != "" {
		pem, err := os.ReadFile(path)
		cfg.RootCAs = x509.NewCertPool()
		if err != nil || !cfg.RootCAs.AppendCertsFromPEM(pem) {
			return nil, errors.New("invalid or inaccessible private CA file")
		}
	}
	r.client = &http.Client{
		Transport: &http.Transport{TLSClientConfig: cfg, MaxResponseHeaderBytes: 64 << 10, DisableCompression: true, DisableKeepAlives: true},
		Timeout:   c.Timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return r, nil
}

func (r *streamReader) checkHeaders(h http.Header) error {
	t := r.tenant
	one := func(key, want string) bool { return slices.Equal(h.Values(key), []string{want}) }
	if !one("AccountID", strconv.FormatUint(uint64(t.Account), 10)) || !one("ProjectID", strconv.FormatUint(uint64(t.Project), 10)) ||
		!one("VL-Partial-Response", "false") || h.Values("Content-Range") != nil || h.Values("X-Open-VLogs-Error") != nil {
		return errors.New("expected complete response for requested tenant")
	}
	scope := "unmarked"
	if r.destination || h.Values("X-Open-VLogs-Query-Scope") != nil || h.Values("X-Open-VLogs-Tenant") != nil {
		if !one("X-Open-VLogs-Query-Scope", "full") || !one("X-Open-VLogs-Tenant", t.String()) {
			return errors.New("reader must confirm full visibility of requested tenant")
		}
		scope = "full"
	}
	if r.scope != "" && r.scope != scope {
		return errors.New("reader changed scope declarations")
	}
	r.scope = scope
	ct, params, err := mime.ParseMediaType(h.Get("Content-Type"))
	if err != nil || len(h.Values("Content-Type")) != 1 || ct != "application/stream+json" || h.Values("Content-Encoding") != nil ||
		(params["charset"] != "" && !strings.EqualFold(params["charset"], "utf-8")) {
		return errors.New("unexpected response type or encoding")
	}
	return nil
}

func (r *streamReader) query(ctx context.Context, filter string) (streamEvidence, error) {
	var zero streamEvidence
	ctx, cancel := context.WithTimeout(ctx, r.client.Timeout)
	defer cancel()
	query := filter + streamStats
	if len(query) > 64<<10 {
		return zero, errors.New("stream lookup query too large")
	}
	form := url.Values{"query": {query}, "start": {r.start.Format(time.RFC3339Nano)}, "end": {r.end.Format(time.RFC3339Nano)}, "allow_partial_response": {"0"}, "timeout": {r.client.Timeout.String()}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.origin+"/select/logsql/query", strings.NewReader(form.Encode()))
	if err != nil {
		return zero, errors.New("invalid stream lookup URL")
	}
	r.tenant.SetHeaders(req.Header)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("User-Agent", "open-vlogs/ovmigrate")
	req.Header.Set("Cache-Control", "no-cache, no-store")
	if r.auth != "" {
		req.Header.Set("Authorization", r.auth)
	}
	res, err := r.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return zero, ctx.Err()
		}
		return zero, errors.New("transport or TLS failure")
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return zero, fmt.Errorf("server returned HTTP %d", res.StatusCode)
	}
	if err := r.checkHeaders(res.Header); err != nil {
		return zero, err
	}
	const maxBody = 128 << 10
	body, err := io.ReadAll(io.LimitReader(res.Body, maxBody+1))
	if ctx.Err() != nil {
		return zero, ctx.Err()
	}
	if err != nil || len(body) > maxBody {
		return zero, errors.New("incomplete or oversized stream lookup response")
	}
	// Open VLogs declares an error trailer even on success. Reject any
	// populated trailer, including late changes to scope or tenant.
	for _, values := range res.Trailer {
		if len(values) != 0 {
			return zero, errors.New("unexpected stream lookup trailer")
		}
	}
	row, err := streamRow(body)
	if err != nil {
		return zero, err
	}
	return r.parseStreamEvidence(row)
}

// Require exactly one newline-terminated flat object. Decoding straight
// into a struct or map would silently overwrite duplicate evidence.
func streamRow(body []byte) (map[string]string, error) {
	line, rest, found := bytes.Cut(body, []byte{'\n'})
	if !found || len(rest) != 0 || !utf8.Valid(line) {
		return nil, errStreamEvidence
	}
	dec := json.NewDecoder(bytes.NewReader(line))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return nil, errStreamEvidence
	}
	row := make(map[string]string)
	for dec.More() {
		tok, err := dec.Token()
		k, ok := tok.(string)
		if _, dup := row[k]; err != nil || !ok || dup || len(row) >= 9 {
			return nil, errStreamEvidence
		}
		tok, err = dec.Token()
		v, ok := tok.(string)
		if err != nil || !ok || v == "" || strings.ContainsRune(v, utf8.RuneError) {
			return nil, errStreamEvidence
		}
		row[k] = v
	}
	if tok, err := dec.Token(); err != nil || tok != json.Delim('}') {
		return nil, errStreamEvidence
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errStreamEvidence
	}
	return row, nil
}
