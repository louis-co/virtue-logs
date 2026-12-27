package main

import (
	"context"
	"crypto/tls"
	"flag"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/testcert"
	logsgrpc "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	"golang.org/x/crypto/acme"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func TestAgentListenerTrustAndProbeRotation(t *testing.T) {
	dir := t.TempDir()
	a, ak, _ := testcert.Identity(t, dir, "server-a", 1)
	b, bk, _ := testcert.Identity(t, dir, "server-b", 2)
	clientA, keyA, pairA := testcert.Identity(t, dir, "client-a", 3)
	clientB, keyB, pairB := testcert.Identity(t, dir, "client-b", 4)
	clientC, keyC, pairC := testcert.Identity(t, dir, "client-c", 5)
	trust := filepath.Join(dir, "trusted-by-first.pem")
	replace := func(src, dst string) {
		t.Helper()
		data, err := os.ReadFile(src)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dst, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	replace(clientA, trust)
	dst := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) }))
	defer dst.Close()
	bound, stop := start(t, parse(t, "-tmpDataPath="+dir, "-remoteWrite.url="+dst.URL,
		"-httpListenAddr=127.0.0.1:0,127.0.0.1:0,127.0.0.1:0,127.0.0.1:0", "-otlp.grpcListenAddr=127.0.0.1:0",
		"-tls=true,true,true,false", "-tlsCertFile="+a+","+b+","+b+",", "-tlsKeyFile="+ak+","+bk+","+bk+",",
		"-mtls", "-mtls=true,false,false", "-mtlsCAFile="+trust, "-mtlsCAFile="+clientB+",,"))
	defer stop()
	probe := func(roots, names, certs, keys string, want bool) {
		t.Helper()
		o := parse(t, "-httpListenAddr="+strings.Join(bound.Listeners, ","), "-healthcheck", "-tls=true,true,true,false",
			"-healthcheck.caFile="+roots, "-healthcheck.serverName="+names,
			"-healthcheck.certFile="+certs, "-healthcheck.keyFile="+keys)
		if err := o.run(t.Context(), nil); (err == nil) != want {
			t.Fatalf("probe success wanted %t, got %v", want, err)
		}
	}
	rpc := func(pair tls.Certificate, want bool) {
		t.Helper()
		roots, err := trustBundle(a)
		if err != nil {
			t.Fatal(err)
		}
		// Force presentation even when the requested issuer doesn't match.
		cfg := &tls.Config{RootCAs: roots, ServerName: "relay.example.test", GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &pair, nil }}
		conn, err := grpc.NewClient(bound.GRPC, grpc.WithTransportCredentials(credentials.NewTLS(cfg)))
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		_, err = logsgrpc.NewLogsServiceClient(conn).Export(ctx, &logsgrpc.ExportLogsServiceRequest{})
		if (err == nil) != want {
			t.Fatalf("gRPC success wanted %t, got %v", want, err)
		}
	}
	roots, names := a+","+b+","+b+",", "relay.example.test,127.0.0.1,,"
	probe(roots, names, clientA+","+clientB+",,", keyA+","+keyB+",,", true)
	probe(roots, names, clientB+","+clientB+",,", keyB+","+keyB+",,", false)
	probe(roots, names, clientA+","+clientA+",,", keyA+","+keyA+",,", false)
	probe(roots, names, clientA+",,,", keyA+",,,", false)
	probe(roots, "relay.example.test,wrong.example.test,,", clientA+","+clientB+",,", keyA+","+keyB+",,", false)
	probe(a+","+a+","+b+",", names, clientA+","+clientB+",,", keyA+","+keyB+",,", false)
	rpc(pairA, true)
	rpc(pairB, false)
	replace(clientC, trust)
	probe(roots, names, clientA+","+clientB+",,", keyA+","+keyB+",,", false)
	probe(roots, names, clientC+","+clientB+",,", keyC+","+keyB+",,", true)
	rpc(pairA, false)
	rpc(pairC, true)
	if err := os.WriteFile(trust, []byte("invalid"), 0600); err != nil {
		t.Fatal(err)
	}
	probe(roots, names, clientC+","+clientB+",,", keyC+","+keyB+",,", false)
	rpc(pairC, false)
	if err := parse(t, "-healthcheck", "-tls", "-httpListenAddr="+bound.Listeners[1], "-healthcheck.caFile="+b, "-healthcheck.certFile="+clientB, "-healthcheck.keyFile="+keyB).run(t.Context(), nil); err != nil {
		t.Fatal("second listener affected by first listener trust failure", err)
	}
	replace(clientC, trust)
	old := filepath.Join(dir, "previous.pem")
	replace(a, old)
	testcert.Identity(t, dir, "server-a", 6)
	probe(old+","+b+","+b+",", names, clientC+","+clientB+",,", keyC+","+keyB+",,", false)
	probe(roots, names, clientC+","+clientB+",,", keyC+","+keyB+",,", true)
	rpc(pairC, true)
}

const agentHosts = "-tlsAutocertHosts=relay.example.test,logs.example.test"
const agentEmail = "-tlsAutocertEmail=operator@example.test"

func TestAgentAutocertRouting(t *testing.T) {
	dir := t.TempDir()
	cache := filepath.Join(dir, "cache")
	ca, _, _ := testcert.Identity(t, dir, "first", 7)
	ca2, _, _ := testcert.Identity(t, dir, "second", 8)
	o := parse(t, "-httpListenAddr=127.0.0.1:0,127.0.0.1:0,127.0.0.1:0", "-tls=true,true,false",
		agentHosts, agentEmail, "-tlsAutocertHosts=other.example.test", "-tlsAutocertCacheDir="+cache,
		"-tlsMinVersion=TLS13,TLS12,", "-mtls=true,true,false", "-mtlsCAFile="+ca+","+ca2+",", "-secret.flags=tlsAutocertEmail")
	if err := o.http.validate(false); err != nil {
		t.Fatal(err)
	}
	if o.service.flags["tlsAutocertEmail"] != "<redacted>" {
		t.Fatal("unmasked email")
	}
	// Only exercise the handshake router. Never ask the production issuer
	// for a certificate. The loopback ACME tests cover actual orders.
	for _, tc := range []struct {
		i       int
		rpc     bool
		ca      string
		version uint16
	}{{0, false, ca, tls.VersionTLS13}, {0, true, ca, tls.VersionTLS13}, {1, false, ca2, tls.VersionTLS12}} {
		cfg, err := o.http.tlsConfig(tc.i, tc.rpc)
		if err != nil {
			t.Fatal(err)
		}
		roots, err := trustBundle(tc.ca)
		if err != nil {
			t.Fatal(err)
		}
		hello := func(name string, protos ...string) (*tls.Config, error) {
			return cfg.GetConfigForClient(&tls.ClientHelloInfo{ServerName: name, SupportedProtos: protos})
		}
		for _, name := range []string{"RELAY.example.test.", "logs.example.test", "other.example.test"} {
			app, err := hello(name, "h2")
			if err != nil {
				t.Fatal(err)
			}
			if app.GetCertificate == nil || app.ClientAuth != tls.RequireAndVerifyClientCert || !app.SessionTicketsDisabled || app.ClientCAs == nil || !app.ClientCAs.Equal(roots) || app.MinVersion != tc.version || !slices.Contains(app.NextProtos, "h2") || slices.Contains(app.NextProtos, acme.ALPNProto) || tc.rpc && len(app.NextProtos) != 1 {
				t.Fatal("wrong application TLS policy")
			}
		}
		if _, err := cfg.GetConfigForClient(nil); err == nil {
			t.Error("accepted a missing hello")
		}
		for _, host := range []string{"", "unlisted.example.test", "127.0.0.1"} {
			if _, err := hello(host, "h2"); err == nil {
				t.Error("accepted unlisted SNI")
			}
			if _, err := hello(host, acme.ALPNProto); err == nil {
				t.Error("accepted unlisted challenge")
			}
		}
		if _, err := hello("logs.example.test", "h2", acme.ALPNProto); err == nil {
			t.Error("mixed challenge and application ALPN")
		}
		challenge, err := hello("logs.example.test", acme.ALPNProto)
		if tc.rpc {
			if err == nil {
				t.Error("accepted ACME on gRPC")
			}
		} else if err != nil || !slices.Equal(challenge.NextProtos, []string{acme.ALPNProto}) || challenge.ClientAuth != tls.NoClientCert || challenge.VerifyConnection == nil || !challenge.SessionTicketsDisabled {
			t.Fatal("invalid challenge policy", err)
		}
		if err := os.WriteFile(tc.ca, []byte("invalid"), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := hello("logs.example.test", "h2"); err == nil {
			t.Fatal("used stale trust roots")
		}
		testcert.Identity(t, dir, strings.TrimSuffix(filepath.Base(tc.ca), ".crt"), 9)
	}
	if files, err := os.ReadDir(cache); err != nil || len(files) != 0 {
		t.Fatal("unexpected cache activity", err)
	}
}

func TestAgentTLSInvalidSettings(t *testing.T) {
	const two = "-httpListenAddr=127.0.0.1:0,127.0.0.1:0"
	const marker = "PRIVATE-SENTINEL"
	for _, args := range [][]string{
		{two, "-tls", "-mtls=true,false,true", agentHosts, agentEmail},
		{two, "-tls", "-mtls=true,false", "-mtlsCAFile=," + marker, agentHosts, agentEmail},
		{two, "-tls", "-mtls", "-mtlsCAFile=" + marker + ",,", agentHosts, agentEmail},
		{two, "-tls=true,false", "-mtls=false,true", agentHosts, agentEmail},
		{two, "-tls=true,", agentHosts, agentEmail},
		{two, "-tls=true,", "-mtls=true,false", "-tlsCertFile=" + marker, "-tlsKeyFile=" + marker},
		{two, "-tls", "-healthcheck.certFile=" + marker + ",", "-healthcheck.keyFile=," + marker, agentHosts, agentEmail},
		{two, "-tls", "-healthcheck.caFile=" + marker + ",,", agentHosts, agentEmail},
		{"-httpListenAddr=127.0.0.1:0,:0", "-tls=true,false", agentHosts, agentEmail},
		{"-httpListenAddr=127.0.0.1:0,192.0.2.1:0", "-tls=true,false", "-tlsCertFile=" + marker, "-tlsKeyFile=" + marker},
		{"-httpListenAddr=", "-tls", agentHosts, agentEmail},
		{agentHosts, agentEmail}, {"-tls", agentHosts}, {"-tls", agentEmail},
		{"-tls", "-tlsAutocertHosts=*.example.test", agentEmail},
		{"-tls", "-tlsAutocertHosts=logs.example.test,", agentEmail},
		{"-tls", agentHosts, "-tlsAutocertEmail=" + marker},
		{"-tls", agentHosts, agentEmail, "-tlsCertFile=" + marker},
		{"-tls", agentHosts, agentEmail, "-tlsKeyFile=" + marker},
		{"-tls", agentHosts, agentEmail, "-tlsAutocertCacheDir=" + filepath.Join(t.TempDir(), marker+"\x00")},
		{"-tls", agentHosts, agentEmail, "-mtls", "-mtlsCAFile=" + filepath.Join(t.TempDir(), marker)},
		{"-tls", "-tlsCertFile=" + filepath.Join(t.TempDir(), marker), "-tlsKeyFile=" + marker},
		{"-mtls=" + marker},
	} {
		o := &options{}
		fs := flag.NewFlagSet("ovagent", flag.ContinueOnError)
		o.flags(fs)
		err := o.parse(fs, args)
		if err == nil {
			err = o.http.validate(false)
		}
		if err == nil {
			_, err = o.http.tlsConfig(0, false)
		}
		if err == nil || strings.Contains(err.Error(), marker) {
			t.Errorf("expected redacted error for %v, got %v", args, err)
		}
	}
}

func TestAgentTLSBroadcastAndLocalOnly(t *testing.T) {
	dir := t.TempDir()
	server, key, _ := testcert.Identity(t, dir, "server", 10)
	client, _, _ := testcert.Identity(t, dir, "client", 11)
	const addresses = "-httpListenAddr=127.0.0.1:0,127.0.0.1:0,127.0.0.1:0"
	for _, ca := range []string{client, ""} {
		o := parse(t, addresses, "-tls=true,true,false", "-mtls=true,false,false",
			"-tlsCertFile="+server, "-tlsKeyFile="+key, "-mtlsCAFile="+ca)
		if err := o.http.validate(false); err != nil {
			t.Fatal(err)
		}
		for i := range 3 {
			cfg, err := o.http.tlsConfig(i, false)
			if err != nil {
				t.Fatal(err)
			}
			switch i {
			case 0:
				if cfg.ClientAuth != tls.RequireAndVerifyClientCert || (cfg.ClientCAs == nil) != (ca == "") {
					t.Fatal("incorrect mTLS roots")
				}
			case 1:
				if cfg.ClientAuth != tls.NoClientCert || cfg.ClientCAs != nil {
					t.Fatal("mTLS policy leaked to HTTPS listener")
				}
			case 2:
				if cfg != nil {
					t.Fatal("unexpected TLS on private HTTP listener")
				}
			}
		}
	}
	// No gRPC port should be opened when the first position is plaintext
	// and the configured bind is not loopback. Check before calling Listen.
	o := parse(t, "-httpListenAddr=127.0.0.1:0,127.0.0.1:0", "-tls=false,true", "-mtls=false,true",
		"-tlsCertFile="+server, "-tlsKeyFile="+key, "-mtlsCAFile="+client,
		"-otlp.grpcListenAddr=:0", "-remoteWrite.url=http://127.0.0.1:1", "-tmpDataPath="+dir)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := o.run(ctx, nil); err == nil || !strings.Contains(err.Error(), "loopback") {
		t.Fatal("expected rejection of public plaintext gRPC", err)
	}
}
