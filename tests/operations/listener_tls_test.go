package operations_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/certificates"
	"github.com/louis-co/open-vlogs/internal/testcert"
	logsgrpc "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

// Start one server with two independently trusted mTLS listeners, a third
// HTTPS listener without client auth and a local plain HTTP probe endpoint.
func (e engine) listenerTLS(t *testing.T) {
	dir := t.TempDir()
	a, ak, _ := testcert.Identity(t, dir, "server-a", 1)
	b, bk, _ := testcert.Identity(t, dir, "server-b", 2)
	ca, ka, pairA := testcert.Identity(t, dir, "client-a", 3)
	cb, kb, pairB := testcert.Identity(t, dir, "client-b", 4)
	cc, kc, pairC := testcert.Identity(t, dir, "client-c", 5)
	trust := filepath.Join(dir, "first-roots.pem")
	install := func(src string) {
		t.Helper()
		data, err := os.ReadFile(src)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(trust, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	install(ca)
	env := []string{"HOME=" + dir, "TZ=UTC"}
	const layout = "-tls=true,true,true,false"
	const loopback = "127.0.0.1:0"
	s := &service{engine: e, root: filepath.Join(dir, "data"), done: make(chan error, 1),
		client: &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{}}}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, e.path, "-storageDataPath="+s.root, "-http.maxGracefulShutdownDuration=750ms",
		"-httpListenAddr="+strings.Repeat(loopback+",", 3)+loopback, "-otlp.grpcListenAddr="+loopback,
		layout, "-mtls=true,true,false,false", "-mtlsCAFile="+trust+","+cb+",,",
		"-tlsMinVersion=TLS13,TLS12,TLS12,", "-tlsCertFile="+a+","+b+","+b+",", "-tlsKeyFile="+ak+","+bk+","+bk+",")
	cmd.Dir, cmd.Env, cmd.Stdout, cmd.Stderr = dir, env, &s.logs, &s.logs
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	s.cmd = cmd
	go func() { s.done <- cmd.Wait() }()
	defer s.stop(t)
	httpPattern := regexp.MustCompile(`listening at (https?)://(127\.0\.0\.1:[0-9]+)`)
	grpcPattern := regexp.MustCompile(`OTLP gRPC at (127\.0\.0\.1:[0-9]+)`)
	var addrs []string
	var rpcAddr string
	poll(t, "all five listener addresses", func() bool {
		select {
		case err := <-s.done:
			s.cmd = nil
			t.Fatalf("server startup: %v", err)
		default:
		}
		s.logs.mu.Lock()
		defer s.logs.mu.Unlock()
		out := s.logs.buf.String()
		all, rpc := httpPattern.FindAllStringSubmatch(out, -1), grpcPattern.FindStringSubmatch(out)
		if len(all) != 4 || rpc == nil {
			return false
		}
		for i, m := range all {
			if (i < 3) != (m[1] == "https") {
				t.Fatalf("incorrect scheme on listener %d", i+1)
			}
			addrs = append(addrs, m[2])
		}
		rpcAddr = rpc[1]
		return true
	})
	s.base = "http://" + addrs[3]
	if !bytes.Contains(s.get(t, "/flags"), []byte("-storageDataPath="+strconv.Quote(s.root)+"\n")) {
		t.Fatal("unexpected server")
	}
	check := func(want bool, args ...string) {
		t.Helper()
		p := exec.CommandContext(ctx, e.path, append([]string{"-healthcheck"}, args...)...)
		p.Dir, p.Env = dir, env
		out, err := p.CombinedOutput()
		if (err == nil) != want || ctx.Err() != nil {
			t.Fatalf("probe expected success=%t: %v %s", want, err, out)
		}
	}
	probe := func(want bool, roots, names, clients, keys string) {
		t.Helper()
		check(want, "-httpListenAddr="+strings.Join(addrs, ","), layout,
			"-healthcheck.caFile="+roots, "-healthcheck.serverName="+names,
			"-healthcheck.certFile="+clients, "-healthcheck.keyFile="+keys)
	}
	rpc := func(pair tls.Certificate, want bool) {
		t.Helper()
		roots, err := certificates.TrustBundle(a)
		if err != nil {
			t.Fatal(err)
		}
		cfg := &tls.Config{RootCAs: roots, ServerName: "relay.example.test", MinVersion: tls.VersionTLS13,
			GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &pair, nil }}
		conn, err := grpc.NewClient(rpcAddr, grpc.WithTransportCredentials(credentials.NewTLS(cfg)))
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		call, stop := context.WithTimeout(ctx, 3*time.Second)
		defer stop()
		_, err = logsgrpc.NewLogsServiceClient(conn).Export(call, &logsgrpc.ExportLogsServiceRequest{})
		if (err == nil) != want || call.Err() != nil {
			t.Fatalf("gRPC expected success=%t: %v", want, err)
		}
	}
	roots, names, clients, keys := a+","+b+","+b+",", "relay.example.test,127.0.0.1,,", ca+","+cb+",,", ka+","+kb+",,"
	probe(true, roots, names, clients, keys)
	probe(false, roots, names, cb+","+cb+",,", kb+","+kb+",,")
	probe(false, roots, names, ca+","+ca+",,", ka+","+ka+",,")
	probe(false, roots, names, ca+",,,", ka+",,,")
	probe(false, roots, "relay.example.test,wrong.example.test,,", clients, keys)
	probe(false, a+","+a+","+b+",", names, clients, keys)
	env = append(env, "OVCHECK_tlsAutocertHosts=relay.example.test", "OVCHECK_tlsAutocertEmail=ops@example.test")
	check(true, "-envflag.enable", "-envflag.prefix=OVCHECK_", "-httpListenAddr="+addrs[0], "-tls", "-mtls", "-tlsCertFile="+ca, "-tlsKeyFile="+ka, "-healthcheck.caFile="+a)
	rpc(pairA, true)
	rpc(pairB, false)
	// The first listener requires TLS 1.3 even though the adjacent one permits TLS 1.2.
	for i, cert := range []string{a, b} {
		pool, err := certificates.TrustBundle(cert)
		if err != nil {
			t.Fatal(err)
		}
		cfg := &tls.Config{RootCAs: pool, MaxVersion: tls.VersionTLS12, Certificates: []tls.Certificate{pairA, pairB}}
		conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 3 * time.Second}, "tcp", addrs[i], cfg)
		if conn != nil {
			conn.Close()
		}
		if (err == nil) != (i == 1) {
			t.Fatalf("TLS 1.2 listener %d: %v", i+1, err)
		}
	}
	if err := os.WriteFile(trust, []byte("incomplete CA update"), 0600); err != nil {
		t.Fatal(err)
	}
	probe(false, roots, names, clients, keys)
	check(true, "-httpListenAddr="+addrs[1], "-tls", "-healthcheck.certFile="+cb, "-healthcheck.keyFile="+kb, "-healthcheck.caFile="+b)
	install(cc)
	probe(false, roots, names, clients, keys)
	probe(true, roots, names, cc+","+cb+",,", kc+","+kb+",,")
	rpc(pairA, false)
	rpc(pairC, true)
	// Rotating only the first server certificate must not affect its neighbors.
	testcert.Identity(t, dir, "server-a", 6)
	probe(true, roots, names, cc+","+cb+",,", kc+","+kb+",,")
	rpc(pairC, true)

	// A client that connected but has not finished TLS must not hold up a
	// graceful shutdown. A subsequent successful RPC proves readiness.
	stalled, err := net.DialTimeout("tcp", rpcAddr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer stalled.Close()
	rpc(pairC, true)
	start := time.Now()
	s.stop(t)
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("unfinished gRPC handshake delayed shutdown by %v", elapsed)
	}
}
