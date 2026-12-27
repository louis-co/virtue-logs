package collector

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// Resolve the service again for each fresh TCP connection. The queue key,
// request host and verified TLS identity stay tied to the logical service.
type srvRoute struct {
	name              string
	resolver          *net.Resolver
	lookups, failures atomic.Uint64
}

func validDNSName(name string) bool {
	name = strings.TrimSuffix(name, ".")
	if name == "" || len(name) > 253 {
		return false
	}
	for label := range strings.SplitSeq(name, ".") {
		if len(label) < 1 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for i := range len(label) {
			c := label[i]
			if !(c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-' || c == '_') {
				return false
			}
		}
	}
	return true
}

func (s *srvRoute) addresses(ctx context.Context) ([]string, error) {
	s.lookups.Add(1)
	// LookupSRV honors record priority and randomizes by weight.
	_, records, err := s.resolver.LookupSRV(ctx, "", "", s.name)
	var addresses []string
	if err == nil {
		for _, record := range records {
			if record.Port == 0 || !validDNSName(record.Target) {
				continue
			}
			host := strings.TrimSuffix(record.Target, ".")
			addresses = append(addresses, net.JoinHostPort(host, strconv.Itoa(int(record.Port))))
			if len(addresses) >= 32 {
				break
			}
		}
	}
	if len(addresses) == 0 {
		s.failures.Add(1)
		return nil, errors.New("no usable remote write SRV addresses")
	}
	return addresses, nil
}

func (s *srvRoute) dial(ctx context.Context, network, _ string) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	addresses, err := s.addresses(ctx)
	if err != nil {
		return nil, err
	}
	dialer := net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
	for _, address := range addresses {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		conn, err := dialer.DialContext(ctx, network, address)
		if err == nil {
			return conn, nil
		}
	}
	return nil, errors.New("no reachable remote write SRV address")
}

func (d *remote) configureTransport(u *url.URL, protected bool) error {
	c := d.cfg
	serverName := c.ServerName
	if service, ok := strings.CutPrefix(u.Hostname(), "srv+"); ok {
		if !validDNSName(service) || u.Host != u.Hostname() || net.ParseIP(service) != nil {
			return errors.New("expected srv+DNS-name without a port")
		}
		resolver := c.Resolver
		if resolver == nil {
			resolver = net.DefaultResolver
		}
		d.service = &srvRoute{name: service, resolver: resolver}
		u.Host = strings.TrimSuffix(service, ".")
		if serverName == "" {
			serverName = u.Host
		}
	}
	d.requestURL = u.String()
	client, err := httpClient(c.CAFile, c.CertFile, c.KeyFile, serverName, c.Timeout)
	if err != nil {
		return err
	}
	d.client = client
	tr := client.Transport.(*http.Transport)
	tr.TLSHandshakeTimeout = c.TLSHandshakeTimeout
	if c.ProxyURL != "" {
		if protected && u.Scheme != "https" {
			return errors.New("authenticated writes through a proxy require an HTTPS receiver")
		}
		return c.configureProxy(tr)
	}
	if c.ProxyCAFile != "" || c.ProxyUsername.configured() || c.ProxyPassword.configured() {
		return errors.New("proxy options require a proxy URL")
	}
	if d.service != nil {
		tr.DialContext = d.service.dial
	}
	return nil
}

func (c Destination) configureProxy(tr *http.Transport) error {
	u, err := url.Parse(c.ProxyURL)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" || u.RawQuery != "" || u.ForceQuery || u.Path != "" && u.Path != "/" || u.Scheme != "http" && u.Scheme != "https" && u.Scheme != "socks5" {
		return errors.New("expected HTTP, HTTPS or SOCKS5 proxy origin without credentials, path or parameters")
	}
	if strings.HasSuffix(u.Host, ":") {
		return errors.New("invalid proxy port")
	}
	if port := u.Port(); port != "" {
		if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
			return errors.New("invalid proxy port")
		}
	}
	if c.ProxyUsername.configured() != c.ProxyPassword.configured() {
		return errors.New("pair proxy username and password references")
	}
	if c.ProxyUsername.configured() {
		if u.Scheme != "https" && u.Hostname() != "localhost" && !net.ParseIP(u.Hostname()).IsLoopback() {
			return errors.New("proxy credentials require HTTPS outside loopback")
		}
		if _, err := c.proxyCredentials(); err != nil {
			return err
		}
	}
	if u.Scheme == "https" {
		// Keep TLS to the proxy independent of receiver TLS. A shared
		// TLSClientConfig can present the receiver's mTLS certificate to a
		// proxy, or check the wrong server name during its handshake.
		cfg, err := tlsClientConfig(c.ProxyCAFile, "", "", u.Hostname())
		if err != nil {
			return errors.New("invalid HTTPS proxy CA bundle")
		}
		cfg.NextProtos = []string{"http/1.1"}
		if u.Port() == "" {
			u.Host = net.JoinHostPort(u.Hostname(), "443")
		}
		authority := u.Host
		dial := tr.DialContext
		tr.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
			if address != authority {
				return nil, errors.New("unexpected proxy authority")
			}
			conn, err := dial(ctx, network, address)
			if err != nil {
				return nil, err
			}
			secured := tls.Client(conn, cfg)
			ctx, cancel := context.WithTimeout(ctx, c.TLSHandshakeTimeout)
			defer cancel()
			if err := secured.HandshakeContext(ctx); err != nil {
				conn.Close()
				return nil, errors.New("proxy TLS verification failed")
			}
			return secured, nil
		}
		// The dialer above always returns a verified TLS connection to
		// this proxy. net/http layers ordinary proxy or CONNECT framing on it.
		u.Scheme = "http"
	} else if c.ProxyCAFile != "" {
		return errors.New("proxy CA requires an HTTPS proxy")
	}
	tr.Proxy = func(*http.Request) (*url.URL, error) {
		copy := *u
		if c.ProxyUsername.configured() {
			user, err := c.proxyCredentials()
			if err != nil {
				return nil, err
			}
			copy.User = user
		}
		return &copy, nil
	}
	return nil
}

func (c Destination) proxyCredentials() (*url.Userinfo, error) {
	user, err := c.ProxyUsername.read()
	if err != nil || strings.Contains(user, ":") {
		return nil, errors.New("invalid proxy username")
	}
	pw, err := c.ProxyPassword.read()
	if err != nil {
		return nil, errors.New("invalid proxy password")
	}
	return url.UserPassword(user, pw), nil
}

func (d *remote) close() {
	d.client.CloseIdleConnections()
	if d.oauth != nil {
		d.oauth.client.CloseIdleConnections()
	}
}
