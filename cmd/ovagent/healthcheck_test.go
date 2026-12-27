package main

import (
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestHealthcheckEntryPoint(t *testing.T) {
	var status atomic.Int32
	status.Store(200)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.Header.Get("Authorization") != "" || (r.URL.Path != "/ready" && r.URL.Path != "/health") {
			t.Error("unexpected probe")
		}
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("Location", "/other")
		w.WriteHeader(int(status.Load()))
	}))
	t.Cleanup(s.Close)
	_, port, err := net.SplitHostPort(strings.TrimPrefix(s.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	for _, host := range []string{"127.0.0.1", "0.0.0.0", ""} {
		o := parse(t, "-healthcheck", "-httpListenAddr="+net.JoinHostPort(host, port))
		if err := o.run(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
	}
	o := parse(t, "-healthcheck", "-httpListenAddr=127.0.0.1:"+port)
	for _, code := range []int32{302, 403, 503} {
		status.Store(code)
		if err := o.run(t.Context(), nil); err == nil {
			t.Errorf("unexpected success for HTTP %d", code)
		}
	}
	live := parse(t, "-healthcheck", "-healthcheck.liveness", "-httpListenAddr=127.0.0.1:"+port)
	if err := live.run(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	s.Close()
	if o.run(t.Context(), nil) == nil {
		t.Fatal("probe to closed listener succeeded")
	}
}
