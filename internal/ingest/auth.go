package ingest

import (
	"net/http"
	"path"
	"strings"
)

// SenderAuthorization recognizes vendor headers only on their own endpoints.
// An ambiguous Datadog request must not pick a credential based on wire order.
// Callers still authenticate the value and reject repeated Authorization.
func SenderAuthorization(r *http.Request) []string {
	values := r.Header.Values("Authorization")
	p := path.Clean(r.URL.Path)
	switch p {
	case "/api/v1/validate", "/api/v2/logs", "/insert/datadog/api/v1/validate", "/insert/datadog/api/v2/logs":
		if keys := r.Header.Values("DD-API-KEY"); len(keys) > 0 {
			if len(keys) != 1 || len(values) > 0 {
				return nil
			}
			return []string{"Bearer " + keys[0]}
		}
	}
	if len(values) == 1 && (p == "/services/collector" || strings.HasPrefix(p, "/services/collector/") || p == "/insert/splunk/services/collector" || strings.HasPrefix(p, "/insert/splunk/services/collector/")) {
		if scheme, token, ok := strings.Cut(values[0], " "); ok && strings.EqualFold(scheme, "Splunk") {
			return []string{"Bearer " + token}
		}
	}
	return values
}
