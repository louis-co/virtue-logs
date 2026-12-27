package certificates

import (
	"crypto/tls"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/crypto/acme"
)

func TestAutocertValidation(t *testing.T) {
	valid := options("")
	valid.Hosts = append(valid.Hosts, "bücher.example", testHost)
	names, err := validate(valid)
	require(t, err)
	if len(names) != 2 || !names[testHost] || !names["xn--bcher-kva.example"] {
		t.Fatal("DNS names not normalized")
	}
	for _, name := range []string{"", "   ", "*", "*.example.test", "foo.*.example", "localhost", "127.0.0.1", "2001:db8::1", "a..b", "..", ".a.test", "bad host.test", "name.example:443", "https://example.test", "-a.test", "a-.test", "a.test..", strings.Repeat("a", 64) + ".test", strings.Repeat("x.", 128) + "test"} {
		o := options("")
		o.Hosts = append(o.Hosts, name)
		if _, err := validate(o); err == nil {
			t.Errorf("accepted invalid DNS name %q", name)
		}
	}
	if _, err := validate(Options{Email: testContact}); err == nil {
		t.Error("missing allowlist accepted")
	}
	for _, contact := range []string{"", "abc", "op@local", "op@*.example", "test@example.test\n", "Operator <office@example.test>", "a@example.test, b@example.test"} {
		o := options("")
		o.Email = contact
		if _, err := validate(o); err == nil {
			t.Errorf("accepted invalid email %q", contact)
		}
	}
	for _, loader := range []Loader{
		nil,
		func() (*tls.Config, error) { return nil, nil },
		func() (*tls.Config, error) { return nil, os.ErrPermission },
		func() (*tls.Config, error) { return &tls.Config{Certificates: []tls.Certificate{{}}}, nil },
		func() (*tls.Config, error) {
			return &tls.Config{GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return nil, nil }}, nil
		},
	} {
		if _, err := Configure(valid, loader); err == nil {
			t.Error("accepted invalid application TLS settings")
		}
	}
	static := &tls.Config{Certificates: []tls.Certificate{{}}, NextProtos: []string{"http/1.1"}}
	if grpc := ForGRPC(static); grpc == static || len(grpc.Certificates) != 1 || grpc.GetConfigForClient != nil {
		t.Fatal("changed static certificate path")
	}
}

func TestAutocertPrivateCache(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "private")
	_, err := diskCache(dir)
	require(t, err)
	entries, err := os.ReadDir(dir)
	require(t, err)
	if len(entries) != 0 {
		t.Fatal("startup left files in a new cache")
	}
	reject := func(path string) {
		t.Helper()
		if _, err := diskCache(path); err == nil {
			t.Errorf("unsafe cache accepted %s", path)
		}
	}
	for _, mode := range []os.FileMode{0755, 0770, 0500} {
		require(t, os.Chmod(dir, mode))
		reject(dir)
	}
	require(t, os.Chmod(dir, 0700))
	symlink := filepath.Join(root, "alias")
	require(t, os.Symlink(dir, symlink))
	reject(symlink)
	reject(symlink + string(os.PathSeparator))
	child := filepath.Join(dir, "entry")
	require(t, os.Mkdir(child, 0700))
	reject(dir)
	require(t, os.Remove(child))
	require(t, os.Symlink(root, child))
	reject(dir)
	require(t, os.Remove(child))
	require(t, os.WriteFile(child, []byte("synthetic"), 0600))
	reject(child)
	require(t, os.Chmod(child, 0644))
	reject(dir)
	require(t, os.Chmod(child, 0600))
	_, err = diskCache(dir)
	require(t, err)
}

func TestAutocertWithoutPersistence(t *testing.T) {
	a := authority(t, false)
	client := &tls.Config{RootCAs: a.roots, ServerName: testHost, NextProtos: []string{"http/1.1"}}
	for i := 1; i <= 2; i++ {
		cfg, err := configure(options(""), baseTLS, a.client(), 0)
		require(t, err)
		addr, hits, stop := a.serve(t, cfg)
		for j := 0; j < 2; j++ {
			serial, err := request(addr, client)
			require(t, err)
			if serial != int64(10+i) || a.accounts.Load() != int32(i) || a.issued.Load() != int32(i) || hits.Load() != int32(j+1) {
				t.Fatal("unexpected issuance", serial, a.accounts.Load(), a.issued.Load(), hits.Load())
			}
		}
		stop()
	}
}

func TestAutocertNoOrderWithoutApplicationHandshake(t *testing.T) {
	a := authority(t, false)
	cfg, err := configure(options(""), baseTLS, a.client(), 0)
	require(t, err)
	for _, hello := range []*tls.ClientHelloInfo{
		nil,
		{ServerName: "unknown.example.test"},
		{ServerName: testHost, SupportedProtos: []string{acme.ALPNProto, "h2"}},
		{ServerName: testHost, SupportedProtos: []string{acme.ALPNProto}},
	} {
		if _, err := cfg.GetCertificate(hello); err == nil {
			t.Fatal("returned a certificate for an invalid or inactive challenge")
		}
	}
	if a.issued.Load() != 0 || a.accounts.Load() != 0 {
		t.Fatal("began issuance without an application request")
	}
}
