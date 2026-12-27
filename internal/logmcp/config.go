// Package logmcp exposes a bounded, read-only LogsQL client over MCP.
// Neither the destination nor authorization headers come from tool arguments.
package logmcp

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
)

const (
	maxRPCBytes   = 1 << 20
	maxQueryBytes = 16 << 10
	maxOperations = 8
)

// Config is read from the operator's environment. Deliberately keep all
// authentication material unexported and out of protocol responses.
type Config struct {
	Mode, Listen      string
	url               string
	headers           http.Header
	token             string
	tenant            logdata.Tenant
	allowed           map[logdata.Tenant]bool
	disabled          map[string]bool
	maxBytes, maxRows int
	timeout, maxRange time.Duration
	caPEM             string
	insecure          bool
}

func tenantID(v string) (logdata.Tenant, error) {
	a, p, sep := strings.Cut(v, ":")
	if a == "" || sep && p == "" {
		return logdata.Tenant{}, errors.New("expected numeric account or account:project")
	}
	return logdata.ParseTenant(a, p)
}

func loopback(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip, err := netip.ParseAddr(host)
	return err == nil && ip.IsLoopback() && ip.Zone() == ""
}

func (c *Config) listenCheck() error {
	host, port, err := net.SplitHostPort(c.Listen)
	if err != nil || !loopback(host) {
		return errors.New("MCP_LISTEN_ADDR must be a loopback host and port")
	}
	if _, err := strconv.ParseUint(port, 10, 16); err != nil {
		return errors.New("invalid MCP_LISTEN_ADDR port")
	}
	if strings.EqualFold(host, "localhost") {
		c.Listen = net.JoinHostPort("127.0.0.1", port)
	}
	if c.token == "" || strings.ContainsAny(c.token, "\r\n\t ") {
		return errors.New("HTTP mode requires an MCP_AUTH_TOKEN without whitespace")
	}
	return nil
}

func customHeaders(v string) (http.Header, error) {
	h := http.Header{}
	if v == "" {
		return h, nil
	}
	for part := range strings.SplitSeq(v, ",") {
		k, value, ok := strings.Cut(part, "=")
		k, value = strings.TrimSpace(k), strings.TrimSpace(value)
		if !ok || k == "" || value == "" || strings.ContainsAny(value, "\r\n\x00") {
			return nil, errors.New("VL_INSTANCE_HEADERS expects comma-separated name=value pairs")
		}
		for _, r := range k {
			if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_') {
				return nil, errors.New("invalid VL_INSTANCE_HEADERS name")
			}
		}
		switch strings.ToLower(k) {
		case "host", "content-length", "connection", "content-type", "transfer-encoding", "accept-encoding", "trailer", "accountid", "projectid", "x-scope-orgid":
			return nil, errors.New("reserved header in VL_INSTANCE_HEADERS, use VL_DEFAULT_TENANT_ID for tenant scope")
		}
		if h.Get(k) != "" {
			return nil, errors.New("duplicate header in VL_INSTANCE_HEADERS")
		}
		h.Set(k, value)
	}
	return h, nil
}

// ReadConfig accepts a lookup function so tests need no process secrets.
func ReadConfig(get func(string) string) (Config, error) {
	c := Config{Mode: "stdio", Listen: "127.0.0.1:8081", url: "http://127.0.0.1:9428", timeout: 10 * time.Second, maxRange: 24 * time.Hour, maxBytes: 512 << 10, maxRows: 1000, allowed: map[logdata.Tenant]bool{}, disabled: map[string]bool{}}
	if v := get("VL_INSTANCE_ENTRYPOINT"); v != "" {
		c.url = strings.TrimRight(v, "/")
	}
	u, err := url.Parse(c.url)
	if err != nil || u.Hostname() == "" || u.User != nil || (u.Scheme != "http" && u.Scheme != "https") || u.RawQuery != "" || u.Fragment != "" || u.ForceQuery {
		return Config{}, errors.New("VL_INSTANCE_ENTRYPOINT must be a fixed HTTP(S) base URL without credentials, query or fragment")
	}
	if c.headers, err = customHeaders(get("VL_INSTANCE_HEADERS")); err != nil {
		return Config{}, err
	}
	if v := get("VL_INSTANCE_BEARER_TOKEN"); v != "" {
		if c.headers.Get("Authorization") != "" || strings.ContainsAny(v, "\r\n\t ") {
			return Config{}, errors.New("invalid or conflicting VictoriaLogs authorization")
		}
		c.headers.Set("Authorization", "Bearer "+v)
	}
	if len(c.headers) > 0 && u.Scheme == "http" && !loopback(u.Hostname()) {
		return Config{}, errors.New("use HTTPS to send configured headers to a non-loopback logs server")
	}
	if v := get("VL_DEFAULT_TENANT_ID"); v != "" {
		if c.tenant, err = tenantID(v); err != nil {
			return Config{}, fmt.Errorf("VL_DEFAULT_TENANT_ID: %w", err)
		}
	}
	c.allowed[c.tenant] = true
	for raw := range strings.SplitSeq(get("MCP_ALLOWED_TENANTS"), ",") {
		if raw = strings.TrimSpace(raw); raw != "" {
			t, err := tenantID(raw)
			if err != nil {
				return Config{}, fmt.Errorf("MCP_ALLOWED_TENANTS: %w", err)
			}
			c.allowed[t] = true
		}
	}
	for name := range strings.SplitSeq(get("MCP_DISABLED_TOOLS"), ",") {
		if name = strings.TrimSpace(name); name != "" {
			c.disabled[name] = true
		}
	}
	if get("MCP_PASSTHROUGH_HEADERS") != "" || get("VMC_API_KEY") != "" {
		return Config{}, errors.New("use a fixed logs endpoint and fixed upstream authentication, request passthrough and cloud management are unsupported")
	}
	for _, n := range []struct {
		name   string
		dest   *int
		lo, hi int
	}{
		{"MCP_MAX_RESPONSE_SIZE", &c.maxBytes, 4096, 16 << 20}, {"MCP_MAX_ROWS", &c.maxRows, 1, 10000},
	} {
		if v := get(n.name); v != "" {
			i, err := strconv.Atoi(v)
			if err != nil || i < n.lo || i > n.hi {
				return Config{}, fmt.Errorf("%s must be between %d and %d", n.name, n.lo, n.hi)
			}
			*n.dest = i
		}
	}
	for _, n := range []struct {
		name   string
		dest   *time.Duration
		lo, hi time.Duration
	}{
		{"MCP_TIMEOUT", &c.timeout, 10 * time.Millisecond, time.Minute}, {"MCP_MAX_TIME_RANGE", &c.maxRange, time.Second, 31 * 24 * time.Hour},
	} {
		if v := get(n.name); v != "" {
			d, err := ql.Duration(v)
			if err != nil || d < n.lo || d > n.hi {
				return Config{}, fmt.Errorf("%s must be between %s and %s", n.name, n.lo, n.hi)
			}
			*n.dest = d
		}
	}
	if v := get("MCP_SERVER_MODE"); v != "" {
		c.Mode = v
	}
	if v := get("MCP_LISTEN_ADDR"); v != "" {
		c.Listen = v
	}
	switch c.Mode {
	case "stdio":
	case "http":
		c.token = get("MCP_AUTH_TOKEN")
		if err := c.listenCheck(); err != nil {
			return Config{}, err
		}
		scheme, token, _ := strings.Cut(c.headers.Get("Authorization"), " ")
		if strings.EqualFold(scheme, "Bearer") && token == c.token {
			return Config{}, errors.New("use distinct MCP and upstream credentials")
		}
	default:
		return Config{}, errors.New("MCP_SERVER_MODE must be stdio or http")
	}
	if s := get("VL_INSTANCE_INSECURE_SKIP_VERIFY"); s != "" {
		if c.insecure, err = strconv.ParseBool(s); err != nil {
			return Config{}, errors.New("invalid VL_INSTANCE_INSECURE_SKIP_VERIFY")
		}
	}
	c.caPEM = strings.ReplaceAll(get("VL_INSTANCE_CA_CERT"), `\n`, "\n")
	if path := get("VL_INSTANCE_CA_CERT_FILE"); path != "" {
		if c.caPEM != "" {
			return Config{}, errors.New("set only one CA source")
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return Config{}, errors.New("cannot read VL_INSTANCE_CA_CERT_FILE")
		}
		c.caPEM = string(data)
	}
	if c.insecure && (c.caPEM != "" || !loopback(u.Hostname())) {
		return Config{}, errors.New("insecure TLS is limited to local tests without a custom CA")
	}
	return c, nil
}

type Server struct {
	cfg                Config
	client             *http.Client
	now                func() time.Time
	tools              []Tool
	slots              chan struct{}
	requests, failures atomic.Uint64
}

func New(c Config) (*Server, error) {
	if c.url == "" || c.timeout <= 0 || c.maxRange <= 0 || c.maxBytes <= 0 || c.maxRows <= 0 {
		return nil, errors.New("initialize using ReadConfig")
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: c.insecure}
	if c.caPEM != "" {
		cfg.RootCAs = x509.NewCertPool()
		if !cfg.RootCAs.AppendCertsFromPEM([]byte(c.caPEM)) {
			return nil, errors.New("invalid upstream CA certificate")
		}
	}
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.TLSClientConfig = cfg
	t.MaxConnsPerHost = maxOperations
	t.MaxResponseHeaderBytes = 64 << 10
	cl := &http.Client{Transport: t, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	s := &Server{cfg: c, client: cl, now: time.Now, slots: make(chan struct{}, maxOperations)}
	if err := s.catalog(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Server) Close() { s.client.CloseIdleConnections() }

// Bound each tool independently, including the entire investigation workflow.
func (s *Server) withLimit(ctx context.Context) (context.Context, context.CancelFunc, error) {
	select {
	case s.slots <- struct{}{}:
		child, cancel := context.WithTimeout(ctx, s.cfg.timeout)
		return child, func() { cancel(); <-s.slots }, nil
	default:
		return nil, nil, errors.New("too many in-flight calls, retry later")
	}
}
