package credential

import (
	"context"
	"crypto/rand"
	"crypto/x509"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
)

func TestFlagFileAndEnvironment(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	secret := rand.Text()
	name := "OV_SYNTHETIC_KEY"
	t.Setenv(name, secret)
	file := filepath.Join(dir, "key")
	if err := os.WriteFile(file, []byte(secret+"\r\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{"file://" + file, "file://./key", "env:" + name, "%{" + name + "}"} {
		for _, bare := range []bool{true, false} {
			if v, err := ReadFlag(raw, bare); err != nil || v != secret {
				t.Fatal("failed to resolve a supported reference")
			}
		}
	}
	if v, err := ReadFlag(name, true); err != nil || v != secret {
		t.Fatal("bare endpoint environment name lost")
	}
	if v, err := ReadFlag(name, false); err != nil || v != name {
		t.Fatal("bare password treated as a variable name")
	}
	if v, err := ReadFlag(secret, true); err == nil || v != "" {
		t.Fatal("unknown endpoint key used as literal")
	}
	if err := syscall.Mkfifo(filepath.Join(dir, "pipe"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{"file://", "file:./key", "File://./key", "file://server/key", "file://./pipe", "file://./absent", "file://./key?param", "file://./key#frag", "file://" + dir, "file:/bad", "HTTP://localhost", "http:localhost", "https:invalid", "ftp://a", " env:OV_SYNTHETIC_KEY", "env:", "%{missing}", "%{bad", " \t"} {
		if val, err := ReadFlag(raw, false); err == nil || val != "" || strings.Contains(err.Error(), raw) {
			t.Fatal("bad reference accepted or exposed")
		}
	}
	if err := os.WriteFile(file, []byte("file://"+file+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if v, err := ReadFlag("file://"+file, false); err == nil || v != "" {
		t.Fatal("accepted self-referencing file")
	}
	if v, err := ReadFlag("file://./key", false); err == nil || v != "" {
		t.Fatal("relative locator accepted its absolute equivalent")
	}
	if err := os.WriteFile(file, []byte(secret+"\r"), 0600); err != nil {
		t.Fatal(err)
	}
	if v, err := ReadFlag("file://./key", false); err == nil || v != "" {
		t.Fatal("accepted a lone carriage return")
	}
	// Environment contents are opaque. A string supplied by a secret manager cannot
	// turn the application into a recursive credential fetcher.
	t.Setenv(name, "file://./key")
	if got, err := ReadFlag("env:"+name, false); err != nil || got != "file://./key" {
		t.Fatal("unexpected recursive read")
	}
}

func TestCredentialEndpoint(t *testing.T) {
	secret := rand.Text()
	var redirects atomic.Int32
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
			t.Error("unexpected credential request")
		}
		switch r.URL.Path {
		case "/get":
			io.WriteString(w, secret+"\n")
		case "/", "/echo":
			io.WriteString(w, "http://"+r.Host+r.URL.Path+"\n")
		case "/redirect":
			http.Redirect(w, r, "/target", 302)
		case "/target":
			redirects.Add(1)
		case "/huge":
			io.WriteString(w, strings.Repeat("x", 65537))
		case "/multiline":
			io.WriteString(w, secret+"\n"+secret)
		case "/partial":
			w.Header().Set("Content-Range", "bytes 0-1/5")
			io.WriteString(w, "ab")
		case "/empty":
			w.WriteHeader(200)
		case "/error":
			http.Error(w, secret, 403)
		default:
			t.Error("unexpected HTTP path")
		}
	})
	s := httptest.NewServer(h)
	defer s.Close()
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")
	for _, bare := range []bool{false, true} {
		if got, err := ReadFlag(s.URL+"/get", bare); err != nil || got != secret {
			t.Fatal("loopback read failed")
		}
	}
	for _, raw := range []string{s.URL, s.URL + "/echo", s.URL + "/redirect", s.URL + "/huge", s.URL + "/multiline", s.URL + "/partial", s.URL + "/empty", s.URL + "/error", s.URL + "/get?key=" + secret, s.URL + "/get#frag", strings.Replace(s.URL, "://", "://a:"+secret+"@", 1) + "/get", "http://192.0.2.1/not-contacted", "http://localhost", "https:///bad-host", "http://[::1%25zone]/bad"} {
		if got, err := ReadFlag(raw, false); err == nil || got != "" || strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), raw) {
			t.Fatal("unsafe or malformed response accepted or disclosed")
		}
	}
	if redirects.Load() != 0 {
		t.Fatal("followed redirected credential request")
	}
	if _, err := Value(s.URL + "/get"); err == nil {
		t.Fatal("remote reference accepted where only local sources are allowed")
	}
	tls := httptest.NewTLSServer(h)
	defer tls.Close()
	if value, err := ReadFlag(tls.URL+"/get", false); err == nil || value != "" {
		t.Fatal("accepted untrusted certificate")
	}
	pool := x509.NewCertPool()
	pool.AddCert(tls.Certificate())
	if value, err := readEndpoint(t.Context(), tls.URL+"/get", pool); err != nil || value != secret {
		t.Fatal("trusted TLS failed")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if v, err := readEndpoint(ctx, tls.URL+"/get", pool); err == nil || v != "" {
		t.Fatal("canceled read returned a value")
	}
}
