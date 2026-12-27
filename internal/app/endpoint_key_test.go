package app

import (
	"crypto/rand"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestEndpointKeyHeader(t *testing.T) {
	key := rand.Text()
	ac := &Access{EndpointKeys: map[string]string{"/metrics": key, "/debug/pprof": key}}
	a := database(t, Config{Access: ac, HTTP: HTTPOptions{Profiling: true}})
	for _, tc := range []struct {
		path   string
		header []string
		status int
	}{
		{"/metrics", []string{key}, 200},
		{"/metrics", []string{"other"}, 403},
		{"/metrics", []string{key, key}, 403},
		{"/metrics?authKey=" + key, []string{key}, 403},
		{"/metrics?authKey=" + key + "&authKey=" + key, nil, 403},
		{"/metrics?authKey=" + key + "&authKey=%xy", nil, 403},
		{"/metrics?authKey=" + key, nil, 200},
		{"/debug/pprof/", []string{key}, 200},
		{"/debug/pprof/cmdline", []string{key}, 404},
	} {
		r := httptest.NewRequest(http.MethodGet, tc.path, nil)
		for _, value := range tc.header {
			r.Header.Add("X-Auth-Key", value)
		}
		w := httptest.NewRecorder()
		a.ServeHTTP(w, r)
		if w.Code != tc.status {
			t.Errorf("unexpected %s status %d, want %d", r.URL.Path, w.Code, tc.status)
		}
	}
}
