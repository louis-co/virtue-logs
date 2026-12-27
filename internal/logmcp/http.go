package logmcp

import (
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"mime"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// The inspection page contains fixed operator documentation only. In
// particular, never include upstream endpoints, tenant IDs, or credentials.
var inspection = template.Must(template.New("inspect").Parse(`<!doctype html>
<html lang=en><head><meta charset=utf-8><title>Open VLogs MCP</title></head>
<body><main><h1>Open VLogs MCP</h1>
<p>Connect a Streamable HTTP client to <code>/mcp</code> with its configured bearer token. Run <code>tools/list</code> for input schemas.</p>
<h2>Read-only tools</h2>
<dl>{{range .}}<dt><code>{{.Name}}</code></dt><dd>{{.Description}}</dd>{{end}}</dl>
<p>Health probes are available at <code>/health/liveness</code> and <code>/health/readiness</code>.</p></main></body></html>`))

func localOrigin(r *http.Request) bool {
	host, port, err := net.SplitHostPort(r.Host)
	if err != nil {
		host = r.Host
		if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
			host = host[1 : len(host)-1]
		} else if strings.Contains(host, ":") {
			return false
		}
	} else if _, err := strconv.ParseUint(port, 10, 16); err != nil {
		return false
	}
	if !loopback(host) {
		return false
	}
	if origins := r.Header.Values("Origin"); len(origins) != 0 {
		return len(origins) == 1 && strings.EqualFold(origins[0], "http://"+r.Host)
	}
	return true
}

func (s *Server) authorized(r *http.Request) bool {
	h := r.Header.Values("Authorization")
	if len(h) != 1 || s.cfg.Mode != "http" || s.cfg.token == "" {
		return false
	}
	scheme, token, ok := strings.Cut(h[0], " ")
	return ok && strings.EqualFold(scheme, "Bearer") && subtle.ConstantTimeCompare([]byte(token), []byte(s.cfg.token)) == 1
}

func acceptsJSON(h http.Header) bool {
	if len(h.Values("Accept")) == 0 {
		return true
	}
	for _, line := range h.Values("Accept") {
		for v := range strings.SplitSeq(line, ",") {
			kind, params, err := mime.ParseMediaType(v)
			if err != nil || kind != "application/json" && kind != "application/*" && kind != "*/*" {
				continue
			}
			if q, ok := params["q"]; ok {
				if x, err := strconv.ParseFloat(q, 64); err != nil || !(x > 0 && x <= 1) {
					continue
				}
			}
			return true
		}
	}
	return false
}

func headerNameEqual(v, name string) bool {
	if strings.HasPrefix(v, "=?base64?") && strings.HasSuffix(v, "?=") {
		raw := strings.TrimSuffix(strings.TrimPrefix(v, "=?base64?"), "?=")
		data, err := base64.StdEncoding.Strict().DecodeString(raw)
		return err == nil && utf8.Valid(data) && string(data) == name
	}
	for _, r := range v {
		if r < 32 || r > 126 {
			return false
		}
	}
	return v == name
}

// Check transport metadata against the actual request, including on clients
// that send optional routing headers with the earlier MCP revisions.
func validateHeaders(h http.Header, r request) *response {
	mismatch := func() *response { return rpcFailure(r.id, -32020, "HTTP headers differ from the request body") }
	versions := h.Values("MCP-Protocol-Version")
	if len(versions) > 1 {
		return mismatch()
	}
	version := h.Get("MCP-Protocol-Version")
	modern := r.modern() || version == modernVersion
	if modern {
		if version == "" || version != str(r.meta[metaVersion]) {
			return mismatch()
		}
		if version != modernVersion {
			return unsupported(r.id, version)
		}
	} else if len(versions) > 0 && !slices.Contains(legacyVersions, version) {
		return unsupported(r.id, version)
	}
	methods := h.Values("Mcp-Method")
	if (modern || len(methods) > 0) && (len(methods) != 1 || methods[0] != r.method) {
		return mismatch()
	}
	var name string
	switch r.method {
	case "tools/call", "prompts/get":
		name = str(r.params["name"])
	case "resources/read":
		name = str(r.params["uri"])
	}
	names := h.Values("Mcp-Name")
	if (modern && name != "" || len(names) > 0) && (len(names) != 1 || name == "" || !headerNameEqual(names[0], name)) {
		return mismatch()
	}
	return nil
}

func replyJSON(w http.ResponseWriter, status int, value *response) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func (s *Server) post(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	kind, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || kind != "application/json" || r.Header.Get("Content-Encoding") != "" {
		w.WriteHeader(http.StatusUnsupportedMediaType)
		return
	}
	if !acceptsJSON(r.Header) {
		w.WriteHeader(http.StatusNotAcceptable)
		return
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxRPCBytes))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
		} else {
			w.WriteHeader(http.StatusBadRequest)
		}
		return
	}
	rpc, bad := parseRequest(data)
	if bad == nil {
		bad = validateHeaders(r.Header, rpc)
	}
	if bad != nil {
		replyJSON(w, http.StatusBadRequest, bad)
		return
	}
	// No shared request-ID namespace over HTTP. Disconnecting the request
	// cancels only its own backend work, even with two clients using ID 1.
	res := s.dispatch(r.Context(), rpc)
	if res == nil {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	replyJSON(w, http.StatusOK, res)
}

// HTTPHandler exposes stateless Streamable HTTP with a JSON response per
// request. The service never opens a callback channel or serves SSE.
func (s *Server) HTTPHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'; base-uri 'none'")
		if !localOrigin(r) {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		path := r.URL.Path
		probe := path == "/health/liveness" || path == "/health/readiness"
		if !probe && !s.authorized(r) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="ovmcp"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if path == "/mcp" {
			s.post(w, r)
			return
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		switch path {
		case "/":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_ = inspection.Execute(w, s.tools)
		case "/health/liveness", "/health/readiness":
			w.Header().Set("Content-Type", "text/plain")
			_, _ = io.WriteString(w, "ok\n")
		case "/metrics":
			w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
			_, _ = fmt.Fprintf(w, "ovmcp_requests_total %d\novmcp_tool_errors_total %d\novmcp_tools_in_flight %d\n", s.requests.Load(), s.failures.Load(), len(s.slots))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})
}
