package collector

import (
	"context"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/pprof"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/metrics"
	"github.com/louis-co/open-vlogs/internal/mirror"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type Auth struct{ Bearer, Username, Password Secret }

func (a Auth) Configured() bool {
	return a.Bearer.configured() || a.Username.configured() || a.Password.configured()
}

func (a Auth) expected() (string, error) {
	if a.Bearer.configured() && a.Username.configured() || a.Username.configured() != a.Password.configured() {
		return "", errors.New("use either bearer or paired basic credentials")
	}
	if a.Bearer.configured() {
		s, err := a.Bearer.read()
		return "Bearer " + s, err
	}
	if a.Username.configured() {
		user, err := a.Username.read()
		if err != nil {
			return "", err
		}
		if strings.Contains(user, ":") {
			return "", errors.New("invalid Basic authentication username")
		}
		password, err := a.Password.read()
		if err != nil {
			return "", err
		}
		return "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+password)), nil
	}
	return "", nil
}

func (a Auth) allowed(values []string) bool {
	expected, err := a.expected()
	if err != nil {
		return false
	}
	if expected == "" {
		return true
	}
	if len(values) != 1 {
		return false
	}
	scheme, value, ok := strings.Cut(values[0], " ")
	wantScheme, want, _ := strings.Cut(expected, " ")
	return ok && strings.EqualFold(scheme, wantScheme) && subtle.ConstantTimeCompare([]byte(value), []byte(want)) == 1
}

// Protocol-specific credentials are accepted on their own endpoints only.
// Ambiguous or repeated credentials fail authentication.
func (a Auth) authorizeHTTP(r *http.Request) bool {
	if a.Bearer.configured() {
		return a.allowed(ingest.SenderAuthorization(r))
	}
	return a.allowed(r.Header.Values("Authorization"))
}

func (a Auth) UnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if !a.allowed(metadata.ValueFromIncomingContext(ctx, "authorization")) {
			return nil, status.Error(codes.Unauthenticated, "authentication required")
		}
		return handler(ctx, req)
	}
}

// Handler exposes ingestion and health endpoints without any query APIs.
func Handler(q *Queue, s *ingest.Server, auth Auth, readers ...*Files) (http.Handler, error) {
	return RelayOptions{}.Handler(q, s, auth, readers...)
}

type RelayOptions struct {
	DisableInternalInsert                       bool
	InternalInsertBytes                         int64
	DisableInsert                               bool
	Flags                                       map[string]string
	MetricsKey, FlagsKey, ProfileKey, MirrorKey Secret
	ExposeMetadata, ShowURL, DisableCompression bool
	Pusher                                      *metrics.Pusher
	HTTP                                        *metrics.HTTP
}

func (o RelayOptions) HasEndpointKeys() bool {
	return o.MetricsKey.configured() || o.FlagsKey.configured() || o.ProfileKey.configured() || o.MirrorKey.configured()
}

func (o RelayOptions) Validate(auth Auth) error {
	if _, err := auth.expected(); err != nil {
		return err
	}
	for _, key := range []Secret{o.MetricsKey, o.FlagsKey, o.ProfileKey, o.MirrorKey} {
		if _, err := key.read(); err != nil {
			return err
		}
	}
	return nil
}

func (o RelayOptions) endpointKey(p string) Secret {
	switch p {
	case "/metrics":
		return o.MetricsKey
	case "/flags":
		return o.FlagsKey
	}
	if p == "/debug/pprof" || strings.HasPrefix(p, "/debug/pprof/") {
		return o.ProfileKey
	}
	return Secret{}
}

func acceptsKey(r *http.Request, key Secret) bool {
	expected, err := key.read()
	if err != nil || expected == "" {
		return false
	}
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return false
	}
	values := slices.Concat(r.Header.Values("X-Auth-Key"), q["authKey"])
	return len(values) == 1 && subtle.ConstantTimeCompare([]byte(expected), []byte(values[0])) == 1
}

func (o RelayOptions) Handler(q *Queue, s *ingest.Server, auth Auth, readers ...*Files) (http.Handler, error) {
	if err := o.Validate(auth); err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	ready := func(w http.ResponseWriter, r *http.Request) {
		if !q.Ready() || slices.ContainsFunc(readers, func(f *Files) bool { return f.stats.paused.Load() != nil }) {
			http.Error(w, "collector unavailable", http.StatusServiceUnavailable)
			return
		}
		if r.URL.Path == "/insert/ready" {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"status":"ok"}`)
			return
		}
		fmt.Fprintln(w, "OK")
	}
	if !o.DisableInsert {
		s.RegisterJSON(mux)
		s.RegisterNative(mux)
		if !o.DisableInternalInsert {
			handler := s.VictoriaInsert(o.InternalInsertBytes, func(ctx context.Context) error {
				ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
				defer cancel()
				return q.WaitEmpty(ctx)
			})
			for _, p := range []string{"/internal/insert", "/internal/rpc/insert", "/internal/rpc/force_flush"} {
				mux.HandleFunc("POST "+p, handler)
			}
		}
		s.RegisterJournal(mux)
		s.RegisterTelemetry(mux)
		mux.HandleFunc("GET /insert/ready", ready)
	}
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "OK") })
	mux.HandleFunc("GET /ready", ready)
	mux.HandleFunc("GET /-/ready", ready)
	mux.HandleFunc("GET /ping", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", metrics.ContentType)
		writeReport(w, r, o.Report(q, s, nil, readers...), o.DisableCompression)
	})
	if o.FlagsKey.configured() || auth.Configured() {
		var flags strings.Builder
		for _, key := range slices.Sorted(maps.Keys(o.Flags)) {
			fmt.Fprintf(&flags, "-%s=%q\n", key, o.Flags[key])
		}
		body := []byte(flags.String())
		mux.HandleFunc("GET /flags", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.Header().Set("Cache-Control", "no-store")
			writeReport(w, r, body, o.DisableCompression)
		})
	}
	// Profiles are separately opt-in and never expose /cmdline.
	if o.ProfileKey.configured() {
		mux.HandleFunc("GET /debug/pprof/", pprof.Index)
		mux.HandleFunc("GET /debug/pprof/cmdline", http.NotFound)
		mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
		mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
	}
	var checkMirror http.HandlerFunc
	if o.MirrorKey.configured() {
		if q.mirrorDir == "" {
			return nil, errors.New("enable mirror tracking when opening the queue")
		}
		var err error
		if checkMirror, err = q.mirrorHandler(o, auth); err != nil {
			return nil, err
		}
	}
	serve := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		if p == mirror.Path && checkMirror != nil {
			checkMirror(w, r)
			return
		}
		if !o.DisableInsert && ingest.SplunkProbe(w, r) {
			return
		}
		probe := (r.Method == "GET" || r.Method == "HEAD") && (p == "/health" || p == "/ready" || p == "/-/ready" || p == "/ping")
		if key := o.endpointKey(p); key.configured() {
			if r.Method != "GET" && r.Method != "HEAD" || r.URL.EscapedPath() != p || path.Clean(p) != strings.TrimSuffix(p, "/") || !acceptsKey(r, key) {
				http.Error(w, "access denied", http.StatusForbidden)
				return
			}
			if strings.HasPrefix(p, "/debug/pprof/") {
				if v := r.URL.Query().Get("seconds"); v != "" {
					n, err := strconv.Atoi(v)
					if err != nil || n < 1 || n > 120 {
						http.Error(w, "invalid profile duration", http.StatusBadRequest)
						return
					}
				}
			}
		} else if !probe && !auth.authorizeHTTP(r) {
			if auth.Username.configured() {
				w.Header().Set("WWW-Authenticate", `Basic realm="ovagent", charset="UTF-8"`)
			}
			http.Error(w, "authentication required", http.StatusUnauthorized)
			return
		}
		mux.ServeHTTP(w, r)
	})
	return recordHTTP(o.HTTP, serve), nil
}
