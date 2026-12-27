package certificates

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"os"
	"slices"

	"golang.org/x/crypto/acme"
)

// TrustBundle loads a dedicated trust store. A blank path selects the
// platform's system roots.
func TrustBundle(filename string) (*x509.CertPool, error) {
	if filename == "" {
		return nil, nil
	}
	data, err := os.ReadFile(filename)
	roots := x509.NewCertPool()
	if err != nil || !roots.AppendCertsFromPEM(data) {
		return nil, errors.New("cannot load trusted CA bundle")
	}
	return roots, nil
}

// Issuer shares a single ACME account and outstanding challenges across
// listeners. Application policies are installed separately by each Listener.
func Issuer(o Options) (*tls.Config, error) {
	return Configure(o, func() (*tls.Config, error) {
		return &tls.Config{MinVersion: tls.VersionTLS12, NextProtos: []string{"h2", "http/1.1"}}, nil
	})
}

// Listener describes exactly one HTTPS or OTLP endpoint. Issuer is nil
// for a file-backed certificate. Its callbacks must come from Issuer().
type Listener struct {
	CertFile, KeyFile, ClientCAFile string
	Mutual                          bool
	MinVersion                      uint16
	CipherSuites                    []uint16
	Issuer                          *tls.Config
}

// Config checks the files before startup and reloads them on every new
// handshake. Never share the returned config with a second listener.
func (l Listener) Config(grpc bool) (*tls.Config, error) {
	issuer := l.Issuer
	if issuer != nil && (l.CertFile != "" || l.KeyFile != "" || issuer.GetConfigForClient == nil || issuer.GetCertificate == nil) {
		return nil, errors.New("invalid automatic TLS configuration")
	}
	apply := func(cfg *tls.Config) error {
		cfg.MinVersion = l.MinVersion
		cfg.CipherSuites = slices.Clone(l.CipherSuites)
		if issuer == nil {
			pair, err := tls.LoadX509KeyPair(l.CertFile, l.KeyFile)
			if err != nil {
				return errors.New("cannot load listener certificate and key")
			}
			cfg.Certificates = []tls.Certificate{pair}
			if grpc {
				cfg.NextProtos = []string{"h2"}
			}
		} else {
			// net/http logs handshake errors. Keep ACME responses and cache paths private.
			get := cfg.GetCertificate
			cfg.GetCertificate = func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
				pair, err := get(hello)
				if err != nil {
					return nil, errors.New("automatic TLS certificate unavailable")
				}
				return pair, nil
			}
			if slices.Equal(cfg.NextProtos, []string{acme.ALPNProto}) {
				return nil // The issuer isolated validation from all application protocols.
			}
		}
		if l.Mutual {
			roots, err := TrustBundle(l.ClientCAFile)
			if err != nil {
				return err
			}
			cfg.ClientAuth = tls.RequireAndVerifyClientCert
			cfg.SessionTicketsDisabled = true
			cfg.ClientCAs = roots
		}
		return nil
	}
	cfg := &tls.Config{NextProtos: []string{"h2", "http/1.1"}}
	if issuer != nil {
		cfg = issuer.Clone()
	}
	if err := apply(cfg); err != nil {
		return nil, err
	}
	cfg.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
		fresh := &tls.Config{NextProtos: []string{"h2", "http/1.1"}}
		if issuer != nil {
			var err error
			fresh, err = issuer.GetConfigForClient(hello)
			if err != nil {
				return nil, err
			}
		}
		if err := apply(fresh); err != nil {
			return nil, err
		}
		return fresh, nil
	}
	if grpc && issuer != nil {
		return ForGRPC(cfg), nil
	}
	return cfg, nil
}
