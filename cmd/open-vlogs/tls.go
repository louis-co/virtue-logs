package main

import (
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"net"
	"slices"
	"strings"

	"github.com/louis-co/open-vlogs/internal/certificates"
	"github.com/louis-co/open-vlogs/internal/ql"
)

// An omitted boolean inside a TLS list must never downgrade an address.
type tlsList proxyList

func (*tlsList) IsBoolFlag() bool { return true }
func (l *tlsList) String() string { return (*proxyList)(l).String() }
func (l *tlsList) Set(v string) error {
	for field := range strings.SplitSeq(v, ",") {
		if strings.TrimSpace(field) == "" {
			return errors.New("expected an explicit TLS boolean for each position")
		}
	}
	return (*proxyList)(l).Set(v)
}

// A single setting is broadcast to all applicable addresses. Repeated
// arguments and comma-separated lists both reserve explicit positions.
type listenerTLS struct {
	enabled, mutual tlsList
	values          map[string][]string
}

func (s *listenerTLS) register(fs *flag.FlagSet) {
	fs.Var(&s.enabled, "tls", "enable HTTPS, once or one boolean per listener")
	fs.Var(&s.mutual, "mtls", "require verified client certificates, once or one boolean per listener")
	s.values = make(map[string][]string)
	for name, help := range map[string]string{
		"tlsCertFile":            "PEM server certificate chain",
		"tlsKeyFile":             "PEM server private key",
		"mtlsCAFile":             "trusted client CA bundle for mTLS, defaults to system roots",
		"tlsMinVersion":          "minimum TLS version, TLS12 (default) or TLS13",
		"healthcheck.caFile":     "trusted server CA bundle for health probes",
		"healthcheck.serverName": "expected TLS server name for health probes",
		"healthcheck.certFile":   "health probe client certificate chain",
		"healthcheck.keyFile":    "health probe client private key",
	} {
		fs.Func(name, help+", once or one position per address", func(raw string) error {
			list, err := ql.Split(raw, ',')
			if err != nil {
				return errors.New("invalid TLS option list")
			}
			for _, part := range list {
				value, err := ql.Unquote(part)
				if err != nil {
					return errors.New("invalid quoted TLS option")
				}
				s.values[name] = append(s.values[name], value)
			}
			return nil
		})
	}
}

func position[T any](values []T, i int) T {
	if len(values) == 1 {
		return values[0]
	}
	if i < len(values) {
		return values[i]
	}
	var zero T
	return zero
}

func (s *listenerTLS) at(name string, i int) string { return position(s.values[name], i) }

func privateAddress(addr string) bool {
	if strings.HasPrefix(addr, "unix:") {
		return true
	}
	host, _, err := net.SplitHostPort(addr)
	return err == nil && net.ParseIP(host).IsLoopback()
}

// Validate the whole layout before opening a database, a key or a socket.
// In mixed mode all routes are also available on the plaintext listener.
func (o *options) validateTLSLayout() error {
	s := &o.tls
	count := len(o.addresses)
	valid := func(n int) bool { return n <= 1 || n == count }
	if !valid(len(s.enabled)) || !valid(len(s.mutual)) {
		return errors.New("supply tls and mtls once or once per HTTP listener")
	}
	for name, values := range s.values {
		if !valid(len(values)) {
			return fmt.Errorf("supply %s once or once per HTTP listener", name)
		}
	}
	anyTLS := slices.Contains(s.enabled, true)
	anyMutual := slices.Contains(s.mutual, true)
	if !anyTLS && (o.auto.enabled() || len(o.ciphers) > 0) {
		return errors.New("certificate options require -tls")
	}
	if !o.healthcheck && o.auto.enabled() && (len(s.values["tlsCertFile"]) != 0 || len(s.values["tlsKeyFile"]) != 0) {
		return errors.New("use either automatic TLS or an explicit server certificate and key")
	}
	if anyTLS && !position(s.enabled, 0) && o.grpcAddr != "" && !privateAddress(o.grpcAddr) {
		return errors.New("mixed encryption requires TLS on the first listener or a private gRPC address")
	}
	for i, addr := range o.addresses {
		encrypted, mutual := position(s.enabled, i), position(s.mutual, i)
		if !encrypted {
			if mutual {
				return errors.New("mtls requires tls on the corresponding listener")
			}
			if anyTLS && !privateAddress(addr) {
				return errors.New("mixed encryption permits cleartext only on loopback or a private Unix socket")
			}
			if anyTLS && o.config.HTTP.HSTS != "" {
				return errors.New("HSTS requires TLS on every HTTP listener")
			}
			for _, name := range []string{"tlsCertFile", "tlsKeyFile", "healthcheck.caFile", "healthcheck.serverName", "healthcheck.certFile", "healthcheck.keyFile"} {
				if (!anyTLS || len(s.values[name]) > 1) && s.at(name, i) != "" {
					return fmt.Errorf("cleartext listener %d conflicts with %s", i+1, name)
				}
			}
		}
		if !mutual && (!anyMutual || len(s.values["mtlsCAFile"]) > 1) && s.at("mtlsCAFile", i) != "" {
			return errors.New("mtlsCAFile requires mtls")
		}
		version := s.at("tlsMinVersion", i)
		if version != "" && version != "TLS12" && version != "TLS13" {
			return errors.New("use TLS12 or TLS13")
		}
		if encrypted && version == "TLS13" && len(o.ciphers) != 0 {
			return errors.New("TLS 1.3 cipher suites are managed by Go")
		}
		if encrypted && ((s.at("healthcheck.certFile", i) == "") != (s.at("healthcheck.keyFile", i) == "")) {
			return errors.New("pair healthcheck.certFile with healthcheck.keyFile")
		}
	}
	return nil
}

func (o *options) listenerConfigs() ([]*tls.Config, error) {
	suites, err := cipherSuiteIDs(o.ciphers)
	if err != nil {
		return nil, err
	}
	var issuer *tls.Config
	if o.auto.enabled() {
		issuer, err = certificates.Issuer(certificates.Options{Hosts: o.auto.hosts, Email: o.auto.email, CacheDir: o.auto.cacheDir})
		if err != nil {
			return nil, err
		}
	}
	configs := make([]*tls.Config, len(o.addresses))
	for i := range o.addresses {
		if !position(o.tls.enabled, i) {
			continue
		}
		s := &o.tls
		l := certificates.Listener{
			CertFile: s.at("tlsCertFile", i), KeyFile: s.at("tlsKeyFile", i),
			Mutual: position(s.mutual, i), ClientCAFile: s.at("mtlsCAFile", i),
			MinVersion: tls.VersionTLS12, CipherSuites: suites, Issuer: issuer,
		}
		if s.at("tlsMinVersion", i) == "TLS13" {
			l.MinVersion = tls.VersionTLS13
		}
		configs[i], err = l.Config(false)
		if err != nil {
			return nil, fmt.Errorf("listener %d: %w", i+1, err)
		}
	}
	return configs, nil
}

func (s *listenerTLS) probe(i int) (*tls.Config, error) {
	if !position(s.enabled, i) {
		return nil, nil
	}
	roots, err := certificates.TrustBundle(s.at("healthcheck.caFile", i))
	if err != nil {
		return nil, err
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots, ServerName: s.at("healthcheck.serverName", i)}
	if s.at("tlsMinVersion", i) == "TLS13" {
		cfg.MinVersion = tls.VersionTLS13
	}
	cert, key := s.at("healthcheck.certFile", i), s.at("healthcheck.keyFile", i)
	if cert == "" && position(s.mutual, i) {
		// Earlier probes accepted their client identity in these flags.
		cert, key = s.at("tlsCertFile", i), s.at("tlsKeyFile", i)
		if cert == "" || key == "" {
			return nil, errors.New("mtls probe requires a client certificate and key")
		}
	}
	if cert != "" {
		pair, err := tls.LoadX509KeyPair(cert, key)
		if err != nil {
			return nil, errors.New("cannot load health probe certificate and key")
		}
		cfg.Certificates = []tls.Certificate{pair}
	}
	return cfg, nil
}
