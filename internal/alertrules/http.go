package alertrules

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
)

// Register exposes cross-tenant operational data. Mount these routes under
// administrator authorization, including the vmalert compatibility aliases.
func (e *Engine) Register(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/rules/status", e.serveStatus)
	mux.HandleFunc("POST /api/rules/reload", func(w http.ResponseWriter, _ *http.Request) {
		if err := e.Reload(); err != nil {
			writeResponse(w, http.StatusBadRequest, map[string]any{"status": "error", "error": err.Error()})
			return
		}
		writeResponse(w, http.StatusOK, map[string]any{"status": "success", "data": e.published.Load()})
	})
	for _, prefix := range []string{"/api/v1/", "/select/vmalert/api/v1/"} {
		mux.HandleFunc("GET "+prefix+"rules", e.serveStatus)
		mux.HandleFunc("GET "+prefix+"alerts", e.serveStatus)
	}
}

func writeResponse(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func (e *Engine) serveStatus(w http.ResponseWriter, req *http.Request) {
	status := *e.published.Load()
	q := req.URL.Query()
	kind := strings.ToLower(q.Get("type"))
	if kind != "" && kind != "alert" && kind != "record" {
		writeResponse(w, 400, map[string]string{"status": "error", "error": "type must be alert or record"})
		return
	}
	active := []Alert{}
	groups := []GroupStatus{}
	for _, g := range status.Groups {
		if keys := q["group_name[]"]; len(keys) > 0 && !slices.Contains(keys, g.Name) {
			continue
		}
		if files := q["file[]"]; len(files) > 0 && !slices.Contains(files, g.File) {
			continue
		}
		rules := []RuleStatus{}
		for _, r := range g.Rules {
			if !strings.HasPrefix(r.Type, kind) {
				continue
			}
			if names := q["rule_name[]"]; len(names) > 0 && !slices.Contains(names, r.Name) {
				continue
			}
			for _, a := range r.Alerts {
				if a.State != "resolved" {
					active = append(active, a)
				}
			}
			if q.Get("exclude_alerts") == "true" {
				r.Alerts = []Alert{}
			}
			rules = append(rules, r)
		}
		if len(rules) > 0 {
			g.Rules = rules
			groups = append(groups, g)
		}
	}
	status.Groups = groups
	var data any = status
	if strings.HasSuffix(req.URL.Path, "/alerts") {
		data = map[string]any{"alerts": active}
	}
	writeResponse(w, http.StatusOK, map[string]any{"status": "success", "data": data})
}
