package app

import (
	"compress/gzip"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/pprof"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"
)

// HTTPOptions applies to all listeners. Cross-origin browser reads require
// an explicit opt-in and are restricted to the query APIs.
type HTTPOptions struct {
	PathPrefix, CORSOrigin, CSP, FrameOptions, HSTS            string
	DisableCORS, DisableCompression, ServerHostname, Profiling bool
}

func (o HTTPOptions) Prefix() (string, error) {
	if o.PathPrefix == "" || o.PathPrefix == "/" {
		return "", nil
	}
	v := strings.TrimSuffix(o.PathPrefix, "/")
	if v == "/" || !strings.HasPrefix(v, "/") || path.Clean(v) != v || (&url.URL{Path: v}).EscapedPath() != v || strings.ContainsAny(v, "\\?#") {
		return "", errors.New("http.pathPrefix must be an absolute path without escapes or relative segments")
	}
	return v, nil
}

func (a *App) httpHandler() (http.Handler, error) {
	o := a.cfg.HTTP
	prefix, err := o.Prefix()
	if err != nil {
		return nil, err
	}
	if origin := o.CORSOrigin; origin != "" && origin != "*" {
		u, err := url.Parse(origin)
		if err != nil || u.Hostname() == "" || u.User != nil || u.Scheme != "http" && u.Scheme != "https" || u.Scheme+"://"+u.Host != origin {
			return nil, errors.New("http.corsOrigin expects a single HTTP(S) origin or *")
		}
	}
	if strings.ContainsAny(o.CSP+o.FrameOptions+o.HSTS, "\r\n") {
		return nil, errors.New("HTTP header values must not contain a line break")
	}
	if o.Profiling {
		a.mux.HandleFunc("GET /debug/pprof/", pprof.Index)
		// Process arguments may contain credentials or private file paths.
		a.mux.HandleFunc("GET /debug/pprof/cmdline", http.NotFound)
		a.mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
		a.mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
		a.mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	}
	hostname := ""
	if o.ServerHostname {
		hostname, _ = os.Hostname()
	}
	sameSite := http.NewCrossOriginProtection().Handler(http.HandlerFunc(a.route))
	server := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		enc := &responseWriter{ResponseWriter: w, prefix: prefix, csp: o.CSP}
		w = enc
		defer func() {
			enc.finish()
			a.httpStats.RecordWithInvalidLines(enc.route, enc.status, enc.bytes, time.Since(start), enc.invalidLines)
		}()
		h := w.Header()
		if hostname != "" {
			h.Set("X-Server-Hostname", hostname)
		}
		if o.CSP != "" {
			h.Set("Content-Security-Policy", o.CSP)
		}
		if o.HSTS != "" {
			h.Set("Strict-Transport-Security", o.HSTS)
		}
		if o.FrameOptions != "" {
			h.Set("X-Frame-Options", o.FrameOptions)
		}
		p := r.URL.Path
		if a.draining.Load() && (p == "/health" || p == "/ready" || p == "/-/ready" || p == "/insert/ready" || p == "/ping") {
			h.Set("Connection", "close")
			http.Error(w, "draining", http.StatusServiceUnavailable)
			return
		}
		if p == "/select/logsql/tail" || p == "/internal/rpc/select/tail" {
			ctx, cancel := context.WithCancel(r.Context())
			stop := context.AfterFunc(a.tails, cancel)
			defer stop()
			defer cancel()
			r = r.WithContext(ctx)
		}
		compress := !o.DisableCompression && (strings.HasPrefix(p, "/select/") || strings.HasPrefix(p, "/api/") || p == "/metrics" || p == "/flags") && r.Header.Get("Range") == "" && r.Method != "HEAD" && r.Method != "OPTIONS" && !strings.HasSuffix(p, ".woff2")
		if compress {
			h.Add("Vary", "Accept-Encoding")
			compress = acceptGzip(r.Header.Values("Accept-Encoding"))
		}
		enc.compress = compress
		if !o.DisableCORS && o.CORSOrigin != "" && strings.HasPrefix(p, "/select/logsql/") && path.Clean(p) == p {
			h.Add("Vary", "Origin")
			if origin := r.Header.Get("Origin"); origin != "" && (o.CORSOrigin == "*" || o.CORSOrigin == origin) {
				h.Set("Access-Control-Allow-Origin", o.CORSOrigin)
				h.Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
				h.Set("Access-Control-Allow-Headers", "Authorization, Content-Type, AccountID, ProjectID, X-Open-VLogs-Workspace")
				h.Set("Access-Control-Expose-Headers", "VL-Request-Duration-Seconds, VL-Partial-Response")
				a.route(w, r)
				return
			}
		}
		sameSite.ServeHTTP(w, r)
	})
	if prefix == "" {
		return server, nil
	}
	stripped := http.StripPrefix(prefix, server)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == prefix {
			u := url.URL{Path: prefix + "/", RawQuery: r.URL.RawQuery}
			http.Redirect(w, r, u.String(), http.StatusTemporaryRedirect)
			return
		}
		if !strings.HasPrefix(r.URL.Path, prefix+"/") {
			http.NotFound(w, r)
			return
		}
		stripped.ServeHTTP(w, r)
	}), nil
}

func acceptGzip(values []string) bool {
	wildcard := false
	for _, v := range values {
		for field := range strings.SplitSeq(v, ",") {
			name, args, _ := strings.Cut(field, ";")
			name = strings.TrimSpace(name)
			if !strings.EqualFold(name, "gzip") && name != "*" {
				continue
			}
			allowed := true
			for arg := range strings.SplitSeq(args, ";") {
				k, q, ok := strings.Cut(strings.TrimSpace(arg), "=")
				if !ok || !strings.EqualFold(strings.TrimSpace(k), "q") {
					continue
				}
				n, err := strconv.ParseFloat(strings.TrimSpace(q), 64)
				allowed = err == nil && n > 0 && n <= 1
			}
			if name != "*" {
				return allowed
			}
			wildcard = allowed
		}
	}
	return wildcard
}

var compressors = sync.Pool{New: func() any {
	g, _ := gzip.NewWriterLevel(io.Discard, gzip.BestSpeed)
	return g
}}

type responseWriter struct {
	http.ResponseWriter
	route           string
	status          int
	bytes           uint64
	invalidLines    uint64
	prefix, csp     string
	compress, wrote bool
	gz              *gzip.Writer
}

func (w *responseWriter) SetInvalidLines(n uint64)    { w.invalidLines = n }
func (w *responseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *responseWriter) WriteHeader(code int) {
	if w.wrote {
		return
	}
	if code < 200 {
		w.ResponseWriter.WriteHeader(code)
		return
	}
	w.wrote = true
	w.status = code
	h := w.Header()
	if w.csp != "" {
		h.Set("Content-Security-Policy", w.csp)
	}
	if location := h.Get("Location"); w.prefix != "" && strings.HasPrefix(location, "/") && !strings.HasPrefix(location, "//") {
		h.Set("Location", w.prefix+location)
	}
	if w.compress && code == http.StatusOK && h.Get("Content-Encoding") == "" && h.Get("Content-Range") == "" && h.Get("Content-Length") != "0" {
		h.Set("Content-Encoding", "gzip")
		h.Del("Content-Length")
		h.Del("Accept-Ranges")
		w.gz = compressors.Get().(*gzip.Writer)
		w.gz.Reset(w.ResponseWriter)
	}
	w.ResponseWriter.WriteHeader(code)
}
func (w *responseWriter) Write(b []byte) (int, error) {
	if !w.wrote {
		if w.Header().Get("Content-Type") == "" && len(b) > 0 {
			w.Header().Set("Content-Type", http.DetectContentType(b))
		}
		w.WriteHeader(http.StatusOK)
	}
	var n int
	var err error
	if w.gz != nil {
		n, err = w.gz.Write(b)
	} else {
		n, err = w.ResponseWriter.Write(b)
	}
	w.bytes += uint64(n)
	return n, err
}
func (w *responseWriter) Flush() {
	w.WriteHeader(http.StatusOK)
	if w.gz != nil {
		_ = w.gz.Flush()
	}
	_ = http.NewResponseController(w.ResponseWriter).Flush()
}
func (w *responseWriter) finish() {
	if !w.wrote {
		return
	}
	if w.gz != nil {
		_ = w.gz.Close()
		w.gz.Reset(io.Discard)
		compressors.Put(w.gz)
	}
}

// BeginDrain fails readiness probes immediately while serving the remaining
// clients of a load balancer. StopTails releases long-lived streaming queries.
func (a *App) BeginDrain() { a.draining.Store(true) }
func (a *App) StopTails()  { a.cancelTails() }

var _ http.Flusher = (*responseWriter)(nil)
