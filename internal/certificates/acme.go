// Package certificates configures automatic ACME TLS-ALPN-01 issuance for a
// fixed set of public HTTPS names. It does not open a listener or issue a
// certificate until an allowed name is used in a TLS handshake.
package certificates

import (
	"crypto/tls"
	"errors"
	"net"
	"net/mail"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"golang.org/x/crypto/acme"
	"golang.org/x/crypto/acme/autocert"
	"golang.org/x/net/idna"
)

type Options struct {
	Hosts           []string
	Email, CacheDir string
}

// Loader returns a fresh application TLS configuration, including current
// mTLS roots. The caller retains the explicit certificate path separately.
type Loader func() (*tls.Config, error)

var errHost = errors.New("unlisted or missing TLS server name")
var errChallenge = errors.New("ACME requires a dedicated TLS-ALPN-01 handshake")

func dnsName(raw string) (string, error) {
	name, err := idna.Lookup.ToASCII(strings.TrimSuffix(raw, "."))
	if err != nil || len(name) > 253 || strings.Contains(name, "*") || !strings.Contains(name, ".") || net.ParseIP(name) != nil {
		return "", errHost
	}
	for label := range strings.SplitSeq(name, ".") {
		if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return "", errHost
		}
		for _, c := range label {
			if c != '-' && !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9') {
				return "", errHost
			}
		}
	}
	return name, nil
}

func validate(o Options) (map[string]bool, error) {
	if len(o.Hosts) == 0 {
		return nil, errors.New("tlsAutocertHosts must name at least one explicit DNS host")
	}
	allowed := map[string]bool{}
	for _, raw := range o.Hosts {
		host, err := dnsName(strings.TrimSpace(raw))
		if err != nil {
			return nil, errors.New("tlsAutocertHosts requires DNS names without wildcard, address or port")
		}
		allowed[host] = true
	}
	address, err := mail.ParseAddress(o.Email)
	_, domain, _ := strings.Cut(o.Email, "@")
	_, invalid := dnsName(domain)
	if err != nil || address.Name != "" || address.Address != o.Email || invalid != nil || strings.ContainsAny(o.Email, "\r\n\x00") {
		return nil, errors.New("tlsAutocertEmail requires a single contact email address")
	}
	return allowed, nil
}

func diskCache(dir string) (autocert.Cache, error) {
	if dir == "" {
		return nil, nil
	}
	dir = filepath.Clean(dir)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, errors.New("cannot create automatic TLS cache directory")
	}
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || info.Mode().Perm() != 0700 {
		return nil, errors.New("automatic TLS cache must be a private directory, use mode 0700")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, errors.New("cannot read automatic TLS cache")
	}
	for _, entry := range entries {
		fi, err := entry.Info()
		if os.IsNotExist(err) {
			continue // The cache may be removing a completed validation token.
		}
		if err != nil || !fi.Mode().IsRegular() || fi.Mode().Perm()&0077 != 0 {
			return nil, errors.New("automatic TLS cache requires private regular files")
		}
	}
	// Detect read-only mounts before starting a server that would lose its
	// account and certificates at the next restart.
	probe, err := os.CreateTemp(dir, ".acme-write-check-*")
	if err != nil {
		return nil, errors.New("cannot write automatic TLS cache")
	}
	err = probe.Close()
	if removeErr := os.Remove(probe.Name()); err != nil || removeErr != nil {
		return nil, errors.New("cannot close or remove automatic TLS cache write check")
	}
	return autocert.DirCache(dir), nil
}

// Configure uses the public Let's Encrypt directory and accepts the issuing
// authority's terms when an operator enables automatic issuance.
func Configure(o Options, load Loader) (*tls.Config, error) {
	return configure(o, load, &acme.Client{DirectoryURL: acme.LetsEncryptURL, UserAgent: "OpenVLogs"}, 0)
}

func configure(o Options, load Loader, client *acme.Client, renewBefore time.Duration) (*tls.Config, error) {
	allowed, err := validate(o)
	if err != nil {
		return nil, err
	}
	if load == nil {
		return nil, errors.New("missing application TLS settings")
	}
	base, err := load()
	if err != nil {
		return nil, err
	}
	if base == nil || len(base.Certificates) != 0 || base.GetCertificate != nil || base.GetConfigForClient != nil {
		return nil, errors.New("automatic TLS requires a base configuration without explicit certificates")
	}
	cache, err := diskCache(o.CacheDir)
	if err != nil {
		return nil, err
	}
	hosts := make([]string, 0, len(allowed))
	for host := range allowed {
		hosts = append(hosts, host)
	}
	manager := &autocert.Manager{
		Prompt: autocert.AcceptTOS, HostPolicy: autocert.HostWhitelist(hosts...), Email: o.Email,
		Cache: cache, Client: client, RenewBefore: renewBefore,
	}

	// Enforce the allowlist independently of Manager's issuance policy for
	// cached, validation and resumed handshakes too.
	check := func(hello *tls.ClientHelloInfo) (string, error) {
		if hello == nil {
			return "", errHost
		}
		host, err := dnsName(hello.ServerName)
		if err != nil || !allowed[host] {
			return "", errHost
		}
		if slices.Contains(hello.SupportedProtos, acme.ALPNProto) && len(hello.SupportedProtos) != 1 {
			return "", errChallenge
		}
		return host, nil
	}
	get := func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
		host, err := check(hello)
		if err != nil {
			return nil, err
		}
		copy := *hello
		copy.ServerName = host
		return manager.GetCertificate(&copy)
	}
	cfg := base.Clone()
	cfg.GetCertificate = get
	cfg.NextProtos = append(slices.Clone(base.NextProtos), acme.ALPNProto)
	cfg.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
		if _, err := check(hello); err != nil {
			return nil, err
		}
		if slices.Contains(hello.SupportedProtos, acme.ALPNProto) {
			// Validation peers cannot present application client certificates.
			// This branch can negotiate only the ACME protocol and only while
			// the Manager holds the corresponding single-use challenge cert.
			return &tls.Config{
				MinVersion: base.MinVersion, MaxVersion: base.MaxVersion, CipherSuites: base.CipherSuites,
				GetCertificate: get, NextProtos: []string{acme.ALPNProto}, SessionTicketsDisabled: true,
				VerifyConnection: func(s tls.ConnectionState) error {
					if s.NegotiatedProtocol != acme.ALPNProto {
						return errChallenge
					}
					return nil
				},
			}, nil
		}
		app, err := load()
		if err != nil {
			return nil, err
		}
		if app == nil || len(app.Certificates) != 0 || app.GetConfigForClient != nil || app.GetCertificate != nil {
			return nil, errors.New("invalid automatic TLS settings")
		}
		app = app.Clone()
		app.GetCertificate = get
		if app.ClientAuth != tls.NoClientCert {
			app.SessionTicketsDisabled = true
		}
		return app, nil
	}
	return cfg, nil
}

// ForGRPC preserves application verification and prevents a validation-only
// handshake from reaching the gRPC application listener.
func ForGRPC(cfg *tls.Config) *tls.Config {
	out := cfg.Clone()
	out.NextProtos = []string{"h2"}
	if cfg.GetConfigForClient == nil {
		return out
	}
	out.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
		if hello == nil || slices.Contains(hello.SupportedProtos, acme.ALPNProto) {
			return nil, errChallenge
		}
		app, err := cfg.GetConfigForClient(hello)
		if err != nil || app == nil {
			return nil, err
		}
		// A listener can return a shared config. Limit only the gRPC copy.
		app = app.Clone()
		app.NextProtos = []string{"h2"}
		return app, nil
	}
	return out
}
