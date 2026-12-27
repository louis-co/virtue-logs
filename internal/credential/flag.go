package credential

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"
)

// ReadFlag resolves a trusted operator-supplied server credential once at
// startup. A bare endpoint key historically names an environment variable.
// Environment and file contents are final values, never another reference.
func ReadFlag(raw string, bareEnv bool) (string, error) {
	if strings.HasPrefix(raw, "http://") || strings.HasPrefix(raw, "https://") {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return readEndpoint(ctx, raw, nil)
	}
	ref, err := Value(raw)
	if err != nil || !ref.Configured() {
		return "", errors.New("missing or invalid credential reference")
	}
	if bareEnv && ref.literal != "" {
		ref = Source{Env: raw}
	}
	secret, err := ref.Read()
	if err == nil && ref.File != "" && isLocator(secret) {
		return "", errors.New("credential file returned a location")
	}
	return secret, err
}

// A mount or service returning a pointer instead of a secret is usually a
// configuration mistake. Reject locators without trying to canonicalize or
// fetch them again. Literal secrets supplied by environment remain opaque.
func isLocator(value string) bool {
	lower := strings.ToLower(strings.TrimSpace(value))
	return strings.HasPrefix(lower, "https://") || strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "file://")
}

// Disallow redirects, proxy environment variables and ambient HTTP cookies.
// No request values, upstream errors, paths or response bodies reach logs.
func readEndpoint(ctx context.Context, raw string, roots *x509.CertPool) (string, error) {
	bad := errors.New("cannot read credential from configured endpoint")
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Opaque != "" || u.ForceQuery || u.RawQuery != "" ||
		strings.Contains(raw, "#") || u.Scheme != "http" && u.Scheme != "https" {
		return "", bad
	}
	if u.Scheme == "http" {
		ip, err := netip.ParseAddr(u.Hostname())
		if err != nil || !ip.IsLoopback() || ip.Zone() != "" {
			return "", errors.New("credential endpoint requires HTTPS outside literal loopback")
		}
	}
	tr := &http.Transport{
		DisableCompression: true, DisableKeepAlives: true, MaxResponseHeaderBytes: 16 << 10,
		TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12},
	}
	defer tr.CloseIdleConnections()
	client := http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return "", bad
	}
	res, err := client.Do(req)
	if err != nil {
		return "", bad
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK || res.ContentLength > 64<<10 || len(res.Header.Values("Content-Encoding")) > 0 ||
		len(res.Header.Values("Content-Range")) > 0 || len(res.Trailer) > 0 {
		return "", bad
	}
	secret, err := readLine(res.Body)
	if err != nil || len(res.Trailer) > 0 || isLocator(secret) {
		return "", bad
	}
	return secret, nil
}
