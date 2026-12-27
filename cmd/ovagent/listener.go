package main

import (
	"crypto/tls"
	"errors"
	"flag"
	"net/http"
	"net/url"
	"os"
	"path"
	"slices"
	"strings"
	"sync/atomic"
	"time"
)

type listenerOptions struct {
	tls, mtls                               boolList
	implicitHTTP                            bool
	auto                                    automaticTLS
	identities                              indexed
	addresses, cipherNames                  []string
	ciphers                                 []uint16
	proxy                                   boolList
	tcp6, omitHostname, disableCORS         bool
	corsOrigin                              string
	connTimeout                             time.Duration
	pathPrefix                              string
	probeCA, probeName, probeCert, probeKey string
	csp, frameOptions, hsts                 string
	idleTimeout, shutdownDelay              time.Duration
	disableKeepAlive                        bool
	disableCompression                      bool
	draining                                atomic.Bool
}

func (h *listenerOptions) register(fs *flag.FlagSet) {
	h.networkFlags(fs)
	fs.StringVar(&h.pathPrefix, "http.pathPrefix", "", "mount HTTP ingestion, probes and metrics below one absolute prefix")
	fs.DurationVar(&h.idleTimeout, "http.idleConnTimeout", time.Minute, "HTTP idle timeout")
	fs.DurationVar(&h.shutdownDelay, "http.shutdownDelay", 0, "report unhealthy before stopping HTTP ingestion")
	fs.BoolVar(&h.disableKeepAlive, "http.disableKeepAlive", false, "close idle HTTP connections after each request")
	fs.BoolVar(&h.disableCompression, "http.disableResponseCompression", false, "disable gzip compression of metrics and flags")
	fs.StringVar(&h.csp, "http.header.csp", "", "Content-Security-Policy header value")
	fs.StringVar(&h.frameOptions, "http.header.frameOptions", "", "X-Frame-Options header value")
	fs.StringVar(&h.hsts, "http.header.hsts", "", "Strict-Transport-Security header value for HTTPS")
	h.registerTLS(fs)
}

func (h *listenerOptions) validate(probe bool) error {
	if err := h.validateAddresses(probe); err != nil {
		return err
	}
	if h.corsOrigin != "" {
		u, err := url.Parse(h.corsOrigin)
		if err != nil || u.Hostname() == "" || u.User != nil || u.Scheme != "http" && u.Scheme != "https" || h.corsOrigin != u.Scheme+"://"+u.Host {
			return errors.New("http.corsOrigin requires a single explicit HTTP(S) origin")
		}
	}
	p := strings.TrimSuffix(h.pathPrefix, "/")
	if p != "" && (p == "/" || !strings.HasPrefix(p, "/") || path.Clean(p) != p || (&url.URL{Path: p}).EscapedPath() != p || strings.ContainsAny(p, "\\?#")) {
		return errors.New("http.pathPrefix must be an absolute path without escapes or relative segments")
	}
	h.pathPrefix = p
	if h.idleTimeout < 0 || h.shutdownDelay < 0 || h.connTimeout < 0 {
		return errors.New("invalid listener duration")
	}
	if strings.ContainsAny(h.csp+h.frameOptions+h.hsts, "\r\n\x00") {
		return errors.New("invalid HTTP response headers")
	}
	h.ciphers = nil
	if h.cipherNames != nil && len(h.cipherNames) == 0 {
		return errors.New("tlsCipherSuites requires TLS and a TLS 1.2 minimum")
	}
	for _, name := range h.cipherNames {
		before := len(h.ciphers)
		for _, c := range tls.CipherSuites() {
			if c.Name == name && slices.Contains(c.SupportedVersions, tls.VersionTLS12) {
				h.ciphers = append(h.ciphers, c.ID)
				break
			}
		}
		if len(h.ciphers) == before {
			return errors.New("unsupported TLS 1.2 cipher suite")
		}
	}
	return h.configureIssuer(probe)
}

func (h *listenerOptions) wrap(handler http.Handler) http.Handler {
	protected := http.NewCrossOriginProtection().Handler(handler)
	hostname := ""
	if !h.omitHostname {
		hostname, _ = os.Hostname()
	}
	serve := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hostname != "" {
			w.Header().Set("X-Server-Hostname", hostname)
		}
		if opened, ok := r.Context().Value(openedAt{}).(time.Time); ok && h.connTimeout > 0 && time.Since(opened) >= h.connTimeout {
			w.Header().Set("Connection", "close")
		}
		if h.csp != "" {
			w.Header().Set("Content-Security-Policy", h.csp)
		}
		if h.frameOptions != "" {
			w.Header().Set("X-Frame-Options", h.frameOptions)
		}
		if h.hsts != "" {
			w.Header().Set("Strict-Transport-Security", h.hsts)
		}
		if h.draining.Load() && (r.URL.Path == "/ready" || r.URL.Path == "/health" || r.URL.Path == "/-/ready" || r.URL.Path == "/ping" || r.URL.Path == "/insert/ready") {
			w.Header().Set("Connection", "close")
			http.Error(w, "draining", http.StatusServiceUnavailable)
			return
		}
		p := r.URL.Path
		if !h.disableCORS && h.corsOrigin != "" && (p == "/metrics" || strings.HasPrefix(p, "/insert/")) && path.Clean(p) == p {
			w.Header().Add("Vary", "Origin")
			if r.Header.Get("Origin") == h.corsOrigin {
				w.Header().Set("Access-Control-Allow-Origin", h.corsOrigin)
				w.Header().Set("Access-Control-Allow-Methods", "GET, HEAD, POST, OPTIONS")
				w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, AccountID, ProjectID, X-Auth-Key")
				if r.Method == http.MethodOptions {
					w.WriteHeader(http.StatusNoContent)
					return
				}
				handler.ServeHTTP(w, r)
				return
			}
		}
		protected.ServeHTTP(w, r)
	})
	if h.pathPrefix == "" {
		return serve
	}
	stripped := http.StripPrefix(h.pathPrefix, serve)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, h.pathPrefix+"/") {
			http.NotFound(w, r)
			return
		}
		stripped.ServeHTTP(w, r)
	})
}
