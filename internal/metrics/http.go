package metrics

import (
	"maps"
	"slices"
	"strings"
	"sync"
	"time"
)

type routeTotals struct {
	Requests, Errors, StatusErrors, Bytes uint64
	Duration                              time.Duration
}
type HTTP struct {
	mu     sync.Mutex
	routes map[string]routeTotals
}

// Record takes Go's registered ServeMux pattern, never a raw request path.
// Redirects can carry a cleaned version of a user-supplied URL in Pattern.
func (h *HTTP) Record(pattern string, code int, size uint64, elapsed time.Duration) {
	h.RecordWithInvalidLines(pattern, code, size, elapsed, 0)
}

// RecordWithInvalidLines records the parser's count with the completed request.
// A 400 for a wholly invalid JSON Lines batch describes the same errors.
func (h *HTTP) RecordWithInvalidLines(pattern string, code int, size uint64, elapsed time.Duration, invalidLines uint64) {
	if _, p, ok := strings.Cut(pattern, " "); ok {
		pattern = p
	}
	if pattern == "" || code >= 300 && code < 400 || !strings.HasPrefix(pattern, "/") {
		pattern = "*"
	}
	if pattern == "/{$}" {
		pattern = "/"
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.routes == nil {
		h.routes = make(map[string]routeTotals)
	}
	s := h.routes[pattern]
	s.Requests++
	if pattern != "/insert/jsonline" {
		invalidLines = 0
	}
	s.Errors += invalidLines
	if code >= 400 {
		s.StatusErrors++
		if code != 400 || invalidLines == 0 {
			s.Errors++
		}
	}
	s.Bytes += size
	s.Duration += elapsed
	h.routes[pattern] = s
}

func (h *HTTP) Append(r *Report) {
	h.mu.Lock()
	values := maps.Clone(h.routes)
	h.mu.Unlock()
	var total uint64
	for _, path := range slices.Sorted(maps.Keys(values)) {
		s := values[path]
		total += s.Requests
		r.Counter("vl_http_requests_total", "Completed HTTP requests by registered path.", s.Requests, "path", path)
		r.Counter("vl_http_errors_total", "HTTP errors, counting each invalid JSON line even on partial success.", s.Errors, "path", path)
		r.Counter("open_vlogs_http_status_errors_total", "Completed HTTP requests with a status of 400 or greater.", s.StatusErrors, "path", path)
		r.Summary("vl_http_request_duration_seconds", "HTTP processing and queue time in seconds.", s.Requests, s.Duration.Seconds(), "path", path)
		r.Counter("open_vlogs_http_response_bytes_total", "Response bytes before HTTP compression.", s.Bytes, "path", path)
	}
	r.Counter("vm_http_requests_all_total", "Completed HTTP requests on this server.", total)
}
