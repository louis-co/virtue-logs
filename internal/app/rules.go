package app

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/alertrules"
)

// rulesRoutes mounts cross-tenant inspection under the administrator boundary.
// Native status and reload routes remain available with an external UI proxy.
func (a *App) rulesRoutes() error {
	var proxy *httputil.ReverseProxy
	if raw := a.cfg.AlertProxy; raw != "" {
		upstream, err := url.Parse(raw)
		if err != nil || upstream.Hostname() == "" || upstream.User != nil || upstream.RawQuery != "" || upstream.Fragment != "" || (upstream.Scheme != "http" && upstream.Scheme != "https") {
			return errors.New("vmalert.proxyURL expects an HTTP(S) base URL without credentials, query or fragment")
		}
		tr := http.DefaultTransport.(*http.Transport).Clone()
		tr.Proxy = nil
		tr.ResponseHeaderTimeout = 30 * time.Second
		proxy = &httputil.ReverseProxy{
			Transport: tr,
			Rewrite: func(p *httputil.ProxyRequest) {
				// The service is configured independently. Never relay credentials,
				// tenant selection, cookies or arbitrary security headers.
				h := make(http.Header)
				for _, k := range []string{"Accept", "Content-Type", "If-None-Match", "Accept-Language"} {
					if x := p.In.Header.Get(k); x != "" {
						h.Set(k, x)
					}
				}
				p.Out.Header = h
				p.Out.URL.Path = strings.TrimPrefix(p.In.URL.Path, "/select")
				p.Out.URL.RawPath = ""
				p.SetURL(upstream)
			},
			ModifyResponse: func(res *http.Response) error {
				res.Header.Del("Set-Cookie")
				if u := res.Header.Get("Location"); strings.HasPrefix(u, "/vmalert/") {
					res.Header.Set("Location", "/select"+u)
				}
				return nil
			},
			ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
				http.Error(w, "cannot reach alerting service", 502)
			},
		}
		a.mux.Handle("/select/vmalert/", proxy)
	}
	if len(a.cfg.Rules.Files) == 0 {
		if a.cfg.Rules.NotifierURL != "" || a.cfg.Rules.RemoteWriteURL != "" {
			return errors.New("delivery endpoints require at least one -rule file")
		}
		return nil
	}
	cfg := a.cfg.Rules
	cfg.Search = a.cfg.Search
	engine, err := alertrules.New(cfg)
	if err != nil {
		return fmt.Errorf("loading rules: %w", err)
	}
	a.rules = engine
	if proxy == nil {
		engine.Register(a.mux)
	} else {
		mux := http.NewServeMux()
		engine.Register(mux)
		a.mux.Handle("/api/rules/", mux)
		a.mux.Handle("/api/v1/rules", mux)
		a.mux.Handle("/api/v1/alerts", mux)
	}
	return nil
}

func (a *App) ReloadRules() error {
	if a.rules == nil {
		return nil
	}
	return a.rules.Reload()
}
