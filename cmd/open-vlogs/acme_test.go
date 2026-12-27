package main

import (
	"crypto/tls"
	"encoding/pem"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/louis-co/open-vlogs/internal/certificates"
	"golang.org/x/crypto/acme"
)

const (
	autoHosts = "-tlsAutocertHosts=logs.example.test,archive.example.test"
	autoEmail = "-tlsAutocertEmail=operator@example.test"
)

func TestAutocertFlags(t *testing.T) {
	root := t.TempDir()
	cache := filepath.Join(root, "cache")
	roots := filepath.Join(root, "client-ca.pem")
	server := httptest.NewTLSServer(http.NotFoundHandler())
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	server.Close()
	writeRoots := func(p []byte) {
		t.Helper()
		if err := os.WriteFile(roots, p, 0600); err != nil {
			t.Fatal(err)
		}
	}
	writeRoots(ca)
	o, err := parseOptions("-httpListenAddr=127.0.0.1:0", "-tls", autoHosts, "-tlsAutocertHosts=events.example.test", autoEmail, "-tlsAutocertCacheDir="+cache, "-tlsMinVersion=TLS13", "-mtls", "-mtlsCAFile="+roots, "-secret.flags=tlsAutocertEmail")
	if err != nil {
		t.Fatal(err)
	}
	if o.config.Flags["tlsAutocertEmail"] != "<redacted>" {
		t.Fatal("flag masking failed")
	}
	configs, err := o.listenerConfigs()
	if err != nil {
		t.Fatal(err)
	}
	cfg := configs[0]
	if cfg.GetCertificate == nil || cfg.GetConfigForClient == nil || len(cfg.Certificates) != 0 || !slices.Contains(cfg.NextProtos, acme.ALPNProto) {
		t.Fatal("missing ACME callbacks")
	}
	// Inspect handshake routing only. Issuance runs exclusively against the
	// local test authority in internal/certificates.
	for _, name := range []string{"logs.example.test", "archive.example.test", "events.example.test"} {
		app, err := cfg.GetConfigForClient(&tls.ClientHelloInfo{ServerName: name, SupportedProtos: []string{"http/1.1"}})
		if err != nil {
			t.Fatal(err)
		}
		if app.MinVersion != tls.VersionTLS13 || !slices.Equal(app.NextProtos, []string{"h2", "http/1.1"}) || app.ClientAuth != tls.RequireAndVerifyClientCert || app.ClientCAs == nil || !app.SessionTicketsDisabled {
			t.Fatal("incomplete application TLS policy")
		}
	}
	hello := &tls.ClientHelloInfo{ServerName: "logs.example.test", SupportedProtos: []string{"h2"}}
	grpc := certificates.ForGRPC(cfg)
	if app, err := grpc.GetConfigForClient(hello); err != nil || app.ClientAuth != tls.RequireAndVerifyClientCert || !slices.Equal(app.NextProtos, []string{"h2"}) {
		t.Fatal("incorrect gRPC policy", err)
	}
	if _, err := cfg.GetConfigForClient(&tls.ClientHelloInfo{ServerName: "unlisted.example.test"}); err == nil {
		t.Fatal("accepted unlisted host")
	}
	writeRoots([]byte("invalid"))
	if _, err := cfg.GetConfigForClient(hello); err == nil {
		t.Fatal("continued with unreadable trust roots")
	}
	if _, err := grpc.GetConfigForClient(hello); err == nil {
		t.Fatal("gRPC continued with unreadable trust roots")
	}
	writeRoots(ca)
	if _, err := cfg.GetConfigForClient(hello); err != nil {
		t.Fatal(err)
	}
	if files, err := os.ReadDir(cache); err != nil || len(files) != 0 {
		t.Fatal("unexpected cache activity", err)
	}
}

func TestAutocertInvalidFlags(t *testing.T) {
	for _, args := range [][]string{
		{autoHosts, autoEmail},
		{"-tls", autoHosts},
		{"-tls", autoEmail},
		{"-tls", "-tlsAutocertCacheDir=" + filepath.Join(t.TempDir(), "cache")},
		{"-tls", autoEmail, "-tlsAutocertHosts=*.example.test"},
		{"-tls", autoEmail, "-tlsAutocertHosts=a.example.test,"},
		{"-tls", autoEmail, autoHosts, "-tlsCertFile=conflict.pem"},
		{"-tls", autoEmail, autoHosts, "-tlsKeyFile=conflict.key"},
		{"-tls", autoEmail, autoHosts, "-mtlsCAFile=unused.pem"},
		{"-tls", autoEmail, autoHosts, "-mtls", "-mtlsCAFile=" + filepath.Join(t.TempDir(), "missing.pem")},
	} {
		o, err := parseOptions(args...)
		if err == nil {
			_, err = o.listenerConfigs()
		}
		if err == nil {
			t.Errorf("accepted incompatible flags %v", args)
		}
	}
}

func TestAutocertHealthServerName(t *testing.T) {
	var observed atomic.Bool
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/ready" && r.TLS != nil && r.TLS.ServerName == "example.com" {
			observed.Store(true)
			w.WriteHeader(http.StatusOK)
			return
		}
		http.Error(w, "unexpected name", http.StatusBadRequest)
	}))
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	server.StartTLS()
	defer server.Close()
	roots := filepath.Join(t.TempDir(), "roots.pem")
	if err := os.WriteFile(roots, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	o, err := parseOptions("-healthcheck", "-tls", "-httpListenAddr="+server.Listener.Addr().String(), "-healthcheck.caFile="+roots, "-healthcheck.serverName=example.com")
	if err != nil {
		t.Fatal(err)
	}
	if o.auto.enabled() {
		t.Fatal("probing enabled issuance")
	}
	if err := o.run(t.Context()); err != nil || !observed.Load() {
		t.Fatal("SNI probe failed", err)
	}
	o.tls.values["healthcheck.serverName"][0] = "unknown.example.test"
	if err := o.run(t.Context()); err == nil {
		t.Fatal("accepted wrong server name")
	}
}
