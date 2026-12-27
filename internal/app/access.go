package app

import (
	"context"
	"crypto/subtle"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"strings"
	"sync"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/search"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Identity refers to a credential source. Credentials do not belong in
// policy files or the flags returned by the administrative endpoint.
type Identity struct {
	TokenEnv    string            `json:"token_env"`
	TokenFile   string            `json:"token_file"`
	Tenant      logdata.Tenant    `json:"tenant"`
	Admin       bool              `json:"admin"`
	Read        bool              `json:"read"`
	Write       bool              `json:"write"`
	Hidden      []string          `json:"hide"`
	Filters     []string          `json:"filters"`
	ExtraFields map[string]string `json:"extra_fields"`
	token       string
	grant       *grant
}
type Access struct {
	Username, Password string
	EndpointKeys       map[string]string

	// Hold reloadMu for file reads, never the lock used by requests.
	reloadMu sync.Mutex
	mu       sync.RWMutex
	users    []Identity
	file     string
	state    policyState
}
type identityKey struct{}

func (a *Access) enabled() bool {
	if a == nil {
		return false
	}
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.hasAuth()
}

// HasAdministrator checks that the loaded policy can authorize an
// administrator. A server with access controls off does not qualify.
func (a *Access) HasAdministrator() bool {
	if a == nil {
		return false
	}
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.Username != "" && a.Password != "" {
		return true
	}
	for _, user := range a.users {
		if user.Admin && user.token != "" {
			return true
		}
	}
	return false
}

func (a *Access) hasAuth() bool {
	return a.Username != "" || a.Password != "" || len(a.users) != 0
}

func (a *Access) isAdmin(r *http.Request) bool {
	if !a.enabled() {
		return true
	}
	id, _ := r.Context().Value(identityKey{}).(*Identity)
	return id != nil && id.Admin
}
func same(a, b string) bool { return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1 }

func (a *Access) identity(r *http.Request) *Identity {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if !a.hasAuth() {
		return &Identity{Admin: true}
	}
	values := ingest.SenderAuthorization(r)
	if len(values) != 1 {
		return nil
	}
	if user, pw, ok := r.BasicAuth(); ok && a.Username != "" && a.Password != "" && same(user, a.Username) && same(pw, a.Password) {
		return &Identity{Admin: true}
	}
	scheme, token, ok := strings.Cut(values[0], " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || token == "" {
		return nil
	}
	for i := range a.users {
		if same(token, a.users[i].token) {
			return &a.users[i]
		}
	}
	return nil
}

// IsInsertPath identifies the public log shipping endpoints and protocol aliases.
func IsInsertPath(p string) bool {
	return strings.HasPrefix(p, "/insert/") || p == "/_bulk" || strings.HasPrefix(p, "/services/collector") || p == "/api/v1/validate" || p == "/api/v2/logs" || p == "/loki/api/v1/push" || p == "/api/prom/push" || p == "/v1/logs" || p == "/otlp/v1/logs"
}
func (a *Access) authorize(w http.ResponseWriter, r *http.Request) (*http.Request, bool) {
	p := path.Clean(r.URL.Path)
	if p == "/health" || p == "/ready" || p == "/-/ready" || p == "/ping" {
		return r, true
	}
	for prefix, key := range a.EndpointKeys {
		if key != "" && (p == prefix || strings.HasPrefix(p, prefix+"/")) {
			q, err := url.ParseQuery(r.URL.RawQuery)
			values := r.Header.Values("X-Auth-Key")
			if len(values) == 0 {
				values = q["authKey"]
			} else if q.Has("authKey") {
				values = nil
			}
			if err == nil && len(values) == 1 && same(values[0], key) {
				return r.WithContext(context.WithValue(r.Context(), identityKey{}, &Identity{Admin: true})), true
			}
			http.Error(w, "access denied", 403)
			return nil, false
		}
	}
	id := a.identity(r)
	if id == nil {
		if a.Username != "" {
			w.Header().Set("WWW-Authenticate", `Basic realm="Open VLogs", charset="UTF-8"`)
		}
		http.Error(w, "authentication required", 401)
		return nil, false
	}
	ctx := context.WithValue(r.Context(), identityKey{}, id)
	if id.Admin {
		return r.WithContext(ctx), true
	}
	read := p == "/" || p == "/select/buildinfo" || strings.HasPrefix(p, "/select/vmui") || strings.HasPrefix(p, "/select/logsql/") || p == "/api/workspace" || p == "/api/query/translate"
	if !((id.Read && read) || (id.Write && IsInsertPath(p))) {
		http.Error(w, "permission denied", 403)
		return nil, false
	}
	// Check the original identity before a scoped credential replaces it.
	exactNative := p == "/insert/native" && len(r.Header.Values(ingest.NativeExactHeader)) != 0
	if exactNative {
		if t, err := logdata.TenantFromHeader(r.Header); err != nil || t != id.Tenant {
			http.Error(w, "exact native write cannot remap tenant", http.StatusPreconditionFailed)
			return nil, false
		}
	}
	r = r.Clone(search.WithPolicy(ctx, search.Policy{Filters: id.Filters, Hidden: id.Hidden}))
	id.Tenant.SetHeaders(r.Header)
	r.Header.Del("X-Scope-OrgID")
	if id.Write && IsInsertPath(p) {
		r = r.WithContext(ingest.WithWritePolicy(r.Context(), id.Tenant, id.ExtraFields))
		q := r.URL.Query()
		// Exact native checks the original debug request before committing.
		// The write policy still disables debug execution in NewBatch.
		if !exactNative {
			r.Header.Del("VL-Debug")
			q.Del("debug")
		}
		if len(id.ExtraFields) > 0 {
			// A writer must not remove or repurpose a mandatory policy dimension.
			for _, k := range []string{"ignore_fields", "_time_field", "_msg_field", "decolorize_fields"} {
				values := ingest.ListOption(r, q, k)
				for forced := range id.ExtraFields {
					if logdata.Matches(values, forced) {
						http.Error(w, "ingestion options conflict with a required field", 403)
						return nil, false
					}
				}
			}
		}
		r.URL.RawQuery = q.Encode()
	}
	return r, true
}

// UnaryInterceptor applies the same authentication and pinned tenant rules
// to OTLP gRPC. Stream and packet listeners use independent trusted bindings.
func (a *Access) UnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if !a.enabled() {
			return next(ctx, req)
		}
		md, _ := metadata.FromIncomingContext(ctx)
		r := &http.Request{Header: make(http.Header), URL: &url.URL{Path: "/v1/logs"}}
		for k, vs := range md {
			for _, v := range vs {
				r.Header.Add(k, v)
			}
		}
		id := a.identity(r)
		if id == nil {
			return nil, status.Error(codes.Unauthenticated, "authentication required")
		}
		ctx, release := id.grant.bind(ctx)
		if release == nil {
			return nil, status.Error(codes.Unauthenticated, "authentication required")
		}
		defer release()
		if id.Admin {
			return next(ctx, req)
		}
		if !id.Write {
			return nil, status.Error(codes.PermissionDenied, "permission denied")
		}
		md = md.Copy()
		md.Delete("vl-debug")
		md.Set("accountid", fmt.Sprint(id.Tenant.Account))
		md.Set("projectid", fmt.Sprint(id.Tenant.Project))
		return next(metadata.NewIncomingContext(ingest.WithWritePolicy(ctx, id.Tenant, id.ExtraFields), md), req)
	}
}
