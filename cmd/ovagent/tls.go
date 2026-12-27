package main

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"slices"
	"strings"

	"github.com/louis-co/open-vlogs/internal/certificates"
)

type automaticTLS struct {
	names           indexed
	email, cacheDir string
	issuer          *tls.Config
}

func (h *listenerOptions) registerTLS(fs *flag.FlagSet) {
	fs.BoolFunc("tls", "enable TLS, supply once for all listeners or one boolean per address", func(raw string) error {
		// Preserve legacy empty=false lists, but don't let a trailing comma
		// create a plaintext bypass in a new mTLS or automatic TLS deployment.
		for value := range strings.SplitSeq(raw, ",") {
			if strings.TrimSpace(value) == "" {
				h.implicitHTTP = true
			}
		}
		return h.tls.Set(raw)
	})
	fs.Var(&h.mtls, "mtls", "require verified client certificates, once or one boolean per listener")
	fs.Func("tlsCipherSuites", "TLS 1.2 cipher suite names, comma-separated", listFlag(&h.cipherNames))
	h.identities = make(indexed)
	for name, usage := range map[string]string{
		"tlsCertFile":            "server certificate chain",
		"tlsKeyFile":             "server private key",
		"tlsMinVersion":          "minimum version TLS12 or TLS13",
		"mtlsCAFile":             "trusted client CA bundle for mTLS, defaults to system roots",
		"healthcheck.caFile":     "trusted server CA bundle for the health probe",
		"healthcheck.serverName": "expected server name for the health probe",
		"healthcheck.certFile":   "health probe client certificate",
		"healthcheck.keyFile":    "health probe client private key",
	} {
		h.identities.bind(fs, "", name, usage+", once or one per listener")
	}
	h.auto.names = make(indexed)
	h.auto.names.bind(fs, "", "tlsAutocertHosts", "allowed public DNS names for automatic Let's Encrypt TLS, comma-separated or repeated")
	fs.StringVar(&h.auto.email, "tlsAutocertEmail", "", "ACME account contact email for automatic TLS")
	fs.StringVar(&h.auto.cacheDir, "tlsAutocertCacheDir", "", "optional private directory for automatic certificate and account keys")
}

// Build a new probe for each address. Never carry a client identity from a
// previous listener, copy the server's atomic state or load keys for HTTP.
func (h *listenerOptions) probeOptions(i int) *listenerOptions {
	p := &listenerOptions{pathPrefix: h.pathPrefix}
	if h.encrypted(i) {
		p.probeCA = h.identity("healthcheck.caFile", i)
		p.probeName = h.identity("healthcheck.serverName", i)
		p.probeCert = h.identity("healthcheck.certFile", i)
		p.probeKey = h.identity("healthcheck.keyFile", i)
	}
	return p
}

func (a *automaticTLS) enabled() bool {
	return len(a.names["tlsAutocertHosts"]) != 0 || a.email != "" || a.cacheDir != ""
}

func (h *listenerOptions) validateTLS(probe bool) error {
	n := max(1, len(h.listeners())) // a headless gRPC server uses position zero
	if len(h.tls) > 1 && len(h.tls) != n || len(h.mtls) > 1 && len(h.mtls) != n {
		return errors.New("supply tls and mtls once or once per listener")
	}
	for _, values := range h.identities {
		if len(values) > 1 && len(values) != n {
			return errors.New("supply TLS identity fields once or once per listener")
		}
	}
	anyTLS := slices.Contains(h.tls, true)
	anyMTLS := slices.Contains(h.mtls, true)
	if h.implicitHTTP && (anyMTLS || h.auto.enabled()) {
		return errors.New("use an explicit tls=false position for a separate cleartext listener")
	}
	if h.auto.enabled() {
		if !anyTLS || len(h.listeners()) == 0 {
			return errors.New("automatic certificates require an HTTPS listener")
		}
		if len(h.identities["tlsCertFile"]) != 0 || len(h.identities["tlsKeyFile"]) != 0 {
			return errors.New("automatic TLS conflicts with explicit server certificates and keys")
		}
	}
	if !anyTLS && (h.cipherNames != nil || len(h.identities["tlsCertFile"]) != 0 || len(h.identities["tlsKeyFile"]) != 0) {
		return errors.New("certificate and cipher settings require tls")
	}
	for i := range n {
		enabled := h.encrypted(i)
		if h.mtls.enabled(i) && !enabled {
			return errors.New("mtls requires tls on the corresponding listener")
		}
		if !h.mtls.enabled(i) && h.identity("mtlsCAFile", i) != "" && (len(h.identities["mtlsCAFile"]) > 1 || !anyMTLS) {
			return errors.New("mtlsCAFile requires mtls")
		}
		if !enabled {
			if h.hsts != "" {
				return errors.New("HSTS requires TLS on every listener")
			}
			for _, name := range []string{"tlsCertFile", "tlsKeyFile", "healthcheck.caFile", "healthcheck.serverName", "healthcheck.certFile", "healthcheck.keyFile"} {
				if (len(h.identities[name]) > 1 || !anyTLS) && h.identity(name, i) != "" {
					return errors.New("cleartext listener conflicts with TLS options")
				}
			}
		} else if !probe && !h.auto.enabled() && (h.identity("tlsCertFile", i) == "" || h.identity("tlsKeyFile", i) == "") {
			return errors.New("pair tlsCertFile and tlsKeyFile with tls")
		}
		p := h.probeOptions(i)
		if (p.probeCert == "") != (p.probeKey == "") {
			return errors.New("pair the health probe certificate and key")
		}
		v := h.identity("tlsMinVersion", i)
		if v != "" && v != "TLS12" && v != "TLS13" {
			return errors.New("expected tlsMinVersion TLS12 or TLS13")
		}
		if enabled && v == "TLS13" && len(h.cipherNames) != 0 {
			return errors.New("TLS 1.3 cipher suites are managed by Go")
		}
	}
	return nil
}

func trustBundle(filename string) (*x509.CertPool, error) {
	return certificates.TrustBundle(filename)
}

func (h *listenerOptions) configureIssuer(probe bool) error {
	if probe || !h.auto.enabled() {
		return nil
	}
	cfg, err := certificates.Issuer(certificates.Options{
		Hosts: h.auto.names["tlsAutocertHosts"], Email: h.auto.email, CacheDir: h.auto.cacheDir,
	})
	if err != nil {
		return err
	}
	h.auto.issuer = cfg
	return nil
}

func (h *listenerOptions) tlsConfig(i int, grpc bool) (*tls.Config, error) {
	if !h.encrypted(i) {
		return nil, nil
	}
	cert, key := h.identity("tlsCertFile", i), h.identity("tlsKeyFile", i)
	issuer := h.auto.issuer
	minVersion := uint16(tls.VersionTLS12)
	if h.identity("tlsMinVersion", i) == "TLS13" {
		minVersion = tls.VersionTLS13
	}
	return (certificates.Listener{
		CertFile: cert, KeyFile: key, MinVersion: minVersion, CipherSuites: h.ciphers,
		Mutual: h.mtls.enabled(i), ClientCAFile: h.identity("mtlsCAFile", i), Issuer: issuer,
	}).Config(grpc)
}
