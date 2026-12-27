package certificates

import (
	"crypto/tls"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/crypto/acme"
)

func options(dir string) Options {
	return Options{Hosts: []string{"LOGS.example.test."}, Email: testContact, CacheDir: dir}
}
func baseTLS() (*tls.Config, error) {
	return &tls.Config{MinVersion: tls.VersionTLS12, NextProtos: []string{"h2", "http/1.1"}}, nil
}

func TestIssueAndRenew(t *testing.T) {
	a := authority(t, true)
	released := false
	defer func() {
		if !released {
			close(a.renew)
		}
	}()
	o := options(filepath.Join(t.TempDir(), "cache"))
	cfg, err := configure(o, baseTLS, a.client(), 10*time.Minute)
	require(t, err)
	address, hits, _ := a.serve(t, cfg)
	client := &tls.Config{ServerName: testHost, RootCAs: a.roots, NextProtos: []string{"http/1.1"}}
	serial, err := request(address, client)
	require(t, err)
	if serial != 11 || hits.Load() != 1 || a.checked.Load() != 1 || a.issued.Load() != 1 {
		t.Fatal(serial, hits.Load(), a.checked.Load(), a.issued.Load())
	}
	close(a.renew)
	released = true
	deadline := time.Now().Add(5 * time.Second)
	for serial != 12 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
		serial, err = request(address, client)
		require(t, err)
	}
	if serial != 12 || a.checked.Load() != 2 || a.issued.Load() != 2 || a.accounts.Load() != 1 {
		t.Fatal("expected automatic renewal", serial, a.checked.Load(), a.issued.Load(), a.accounts.Load())
	}
}

func TestPersistAndRestrictCachedNames(t *testing.T) {
	a := authority(t, false)
	o := options(filepath.Join(t.TempDir(), "cache"))
	cfg, err := configure(o, baseTLS, a.client(), 0)
	require(t, err)
	addr, hits, stop := a.serve(t, cfg)
	client := &tls.Config{RootCAs: a.roots, ServerName: testHost, NextProtos: []string{"http/1.1"}}
	for _, host := range []string{"", "unknown.example.test", "*.example.test"} {
		c := client.Clone()
		c.ServerName = host
		if _, err := request(addr, c); err == nil {
			t.Fatal("unlisted SNI admitted")
		}
	}
	mixed := client.Clone()
	mixed.NextProtos = []string{acme.ALPNProto, "http/1.1"}
	if _, err := request(addr, mixed); err == nil || hits.Load() != 0 || a.accounts.Load() != 0 {
		t.Fatal("unexpected certificate negotiation")
	}
	first, err := request(addr, client)
	require(t, err)
	if first != 11 || hits.Load() != 1 {
		t.Fatal(first, hits.Load())
	}
	stop()
	files, err := os.ReadDir(o.CacheDir)
	require(t, err)
	if len(files) < 2 {
		t.Fatal("missing account or certificate cache")
	}
	for _, file := range files {
		info, err := file.Info()
		require(t, err)
		if info.Mode().Perm()&0077 != 0 {
			t.Fatal("cache file accessible to other users")
		}
	}
	next, err := configure(o, baseTLS, a.client(), 0)
	require(t, err)
	addr, hits, stop = a.serve(t, next)
	serial, err := request(addr, client)
	require(t, err)
	if serial != first || a.issued.Load() != 1 || a.accounts.Load() != 1 || hits.Load() != 1 {
		t.Fatal("unexpected issue on restart")
	}
	stop()
	o.Hosts = []string{"other.example.test"}
	next, err = configure(o, baseTLS, a.client(), 0)
	require(t, err)
	addr, hits, _ = a.serve(t, next)
	if _, err := request(addr, client); err == nil || hits.Load() != 0 || a.accounts.Load() != 1 {
		t.Fatal("removed hostname served from cache")
	}
}

func TestChallengeAndApplicationSeparation(t *testing.T) {
	a := authority(t, false)
	var invalid atomic.Bool
	load := func() (*tls.Config, error) {
		if invalid.Load() {
			return nil, errors.New("trust roots unavailable")
		}
		cfg, _ := baseTLS()
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
		cfg.ClientCAs = a.roots
		return cfg, nil
	}
	cfg, err := configure(options(""), load, a.client(), 0)
	require(t, err)
	addr, hits, _ := a.serve(t, cfg)
	client := &tls.Config{RootCAs: a.roots, ServerName: testHost, NextProtos: []string{"http/1.1"}}
	if _, err := request(addr, client); err == nil || hits.Load() != 0 {
		t.Fatal("application admitted unauthenticated peer")
	}
	client.Certificates = []tls.Certificate{a.clientIdentity(t)}
	serial, err := request(addr, client)
	require(t, err)
	if serial != 11 || a.checked.Load() != 1 || hits.Load() != 1 {
		t.Fatal(serial, hits.Load(), a.checked.Load())
	}
	grpc := ForGRPC(cfg)
	if _, err := grpc.GetConfigForClient(&tls.ClientHelloInfo{ServerName: testHost, SupportedProtos: []string{acme.ALPNProto}}); err == nil {
		t.Fatal("gRPC admitted validation connection")
	}
	application, err := grpc.GetConfigForClient(&tls.ClientHelloInfo{ServerName: testHost, SupportedProtos: []string{"h2"}})
	require(t, err)
	if !slices.Equal(application.NextProtos, []string{"h2"}) || application.ClientAuth != tls.RequireAndVerifyClientCert {
		t.Fatal("gRPC settings changed")
	}
	invalid.Store(true)
	if _, err := request(addr, client); err == nil || hits.Load() != 1 {
		t.Fatal("failed trust reload admitted a client")
	}
	invalid.Store(false)
	_, err = request(addr, client)
	require(t, err)
}
