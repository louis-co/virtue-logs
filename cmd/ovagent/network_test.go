package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/testcert"
	logsgrpc "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	logs "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

func TestRelayListenersAndProxyProtocol(t *testing.T) {
	dir, err := os.MkdirTemp("", "ova-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	socket := filepath.Join(dir, "relay.sock")
	dst := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
	defer dst.Close()
	a, stop := start(t, parse(t, "-httpListenAddr=127.0.0.1:0,127.0.0.1:0", "-httpListenAddr=unix:"+socket, "-tmpDataPath="+dir,
		"-httpListenAddr.useProxyProtocol=false,true,", "-remoteWrite.url="+dst.URL, "-http.pathPrefix=/logs"))
	if len(a.Listeners) != 3 || a.Listeners[0] != a.HTTP || a.Listeners[2] != "unix:"+socket {
		t.Fatal("listener registration")
	}
	if info, err := os.Stat(socket); err != nil || info.Mode().Perm() != 0600 {
		t.Fatal("socket permissions", err)
	}
	check := parse(t, "-healthcheck", "-httpListenAddr="+strings.Join(a.Listeners, ","), "-httpListenAddr.useProxyProtocol=false,true,false", "-http.pathPrefix=/logs")
	if err := check.run(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	if err := parse(t, "-healthcheck", "-httpListenAddr="+a.Listeners[1], "-http.pathPrefix=/logs").run(t.Context(), nil); err == nil {
		t.Fatal("accepted a connection without a PROXY header")
	}
	for _, header := range []string{
		"PROXY TCP4 192.0.2.1 192.0.2.2 1234 9429\r\n",
		"\r\n\r\n\x00\r\nQUIT\n\x20\x00\x00\x00",
	} {
		c, err := net.DialTimeout("tcp", a.Listeners[1], time.Second)
		if err != nil {
			t.Fatal(err)
		}
		c.SetDeadline(time.Now().Add(2 * time.Second))
		_, err = io.WriteString(c, header+"GET /logs/-/ready HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
		if err != nil {
			c.Close()
			t.Fatal(err)
		}
		reply, err := http.ReadResponse(bufio.NewReader(c), nil)
		if err != nil {
			c.Close()
			t.Fatal(err)
		}
		reply.Body.Close()
		c.Close()
		if reply.StatusCode != 200 {
			t.Fatal(reply.StatusCode)
		}
	}
	stop()
	if _, err := os.Stat(socket); !os.IsNotExist(err) {
		t.Fatal("Unix socket not cleaned up", err)
	}
}

func TestAgentHTTPOriginAndCompression(t *testing.T) {
	dst := httptest.NewServer(http.NotFoundHandler())
	defer dst.Close()
	for _, disabled := range []bool{false, true} {
		a, stop := start(t, parse(t, "-tmpDataPath="+t.TempDir(), "-httpListenAddr=127.0.0.1:0", "-remoteWrite.url="+dst.URL,
			"-http.corsOrigin=https://trusted.example.test", fmt.Sprintf("-http.disableCORS=%t", disabled), "-http.disableResponseCompression"))
		for _, origin := range []string{"https://trusted.example.test", "https://elsewhere.example.test"} {
			req, _ := http.NewRequest("GET", "http://"+a.HTTP+"/metrics", nil)
			req.Header.Set("Accept-Encoding", "gzip")
			req.Header.Set("Origin", origin)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			want := ""
			if origin == "https://trusted.example.test" && !disabled {
				want = origin
			}
			if resp.Header.Get("Access-Control-Allow-Origin") != want || resp.Header.Get("Content-Encoding") != "" || resp.Header.Get("X-Server-Hostname") != "" {
				t.Fatal("unexpected response headers")
			}
			req.Method = "OPTIONS"
			req.URL.Path = "/insert/jsonline"
			resp, err = http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.Header.Get("Access-Control-Allow-Origin") != want || want != "" && resp.StatusCode != 204 {
				t.Fatal("unexpected preflight policy")
			}
		}
		stop()
	}
}

func TestAgentMutualTLSReloadAndGRPCLimit(t *testing.T) {
	dir := t.TempDir()
	cert, key, _ := testcert.Identity(t, dir, "relay", 11)
	clientCert, clientKey, clientPair := testcert.Identity(t, dir, "client", 12)
	dst := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
	defer dst.Close()
	a, stop := start(t, parse(t, "-httpListenAddr=127.0.0.1:0", "-httpListenAddr.useProxyProtocol", "-otlp.grpcListenAddr=127.0.0.1:0", "-opentelemetry.maxRequestSize=512",
		"-tmpDataPath="+dir, "-remoteWrite.url="+dst.URL, "-tls", "-tlsCertFile="+cert, "-tlsKeyFile="+key, "-mtls", "-mtlsCAFile="+clientCert,
		"-tlsCipherSuites=TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256"))
	defer stop()
	base := []string{"-healthcheck", "-tls", "-httpListenAddr=" + a.HTTP, "-httpListenAddr.useProxyProtocol", "-healthcheck.caFile=" + cert, "-healthcheck.serverName=relay.example.test"}
	anon := parse(t, base...)
	probe := parse(t, append(base, "-healthcheck.certFile="+clientCert, "-healthcheck.keyFile="+clientKey)...)
	if err := anon.run(t.Context(), nil); err == nil {
		t.Fatal("anonymous client admitted")
	}
	if err := probe.run(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	roots, err := trustBundle(cert)
	if err != nil {
		t.Fatal(err)
	}
	clientTLS := &tls.Config{RootCAs: roots, ServerName: "relay.example.test", MinVersion: tls.VersionTLS12, MaxVersion: tls.VersionTLS12, Certificates: []tls.Certificate{clientPair}}
	rpc, err := grpc.NewClient(a.GRPC, grpc.WithTransportCredentials(credentials.NewTLS(clientTLS)))
	if err != nil {
		t.Fatal(err)
	}
	defer rpc.Close()
	grpcClient := logsgrpc.NewLogsServiceClient(rpc)
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	export := func(msg string) error {
		req := &logsgrpc.ExportLogsServiceRequest{ResourceLogs: []*logs.ResourceLogs{{ScopeLogs: []*logs.ScopeLogs{{LogRecords: []*logs.LogRecord{{Body: &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: msg}}}}}}}}}
		_, err := grpcClient.Export(ctx, req)
		return err
	}
	if err := export("test"); err != nil {
		t.Fatal(err)
	}
	if err := export(strings.Repeat("a", 900)); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("oversized RPC status %v", status.Code(err))
	}
	if err := os.WriteFile(cert, []byte("invalid"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := probe.run(t.Context(), nil); err == nil {
		t.Fatal("invalid trust bundle accepted")
	}
	testcert.Identity(t, dir, "relay", 13)
	if err := probe.run(t.Context(), nil); err != nil {
		t.Fatal("server failed to reload certificates", err)
	}
	original, err := os.ReadFile(clientCert)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(clientCert, []byte("invalid"), 0600); err != nil {
		t.Fatal(err)
	}
	clientPath := filepath.Join(dir, "caller.pem")
	if err := os.WriteFile(clientPath, original, 0600); err != nil {
		t.Fatal(err)
	}
	probe = parse(t, append(base, "-healthcheck.certFile="+clientPath, "-healthcheck.keyFile="+clientKey)...)
	if err := probe.run(t.Context(), nil); err == nil {
		t.Fatal("invalid server client trust store was accepted")
	}
	if err := os.WriteFile(clientCert, original, 0600); err != nil {
		t.Fatal(err)
	}
	if err := probe.run(t.Context(), nil); err != nil {
		t.Fatal("client CA reload failed", err)
	}
}

func TestInvalidListenerAndServiceOptions(t *testing.T) {
	for _, args := range [][]string{
		{"-httpListenAddr=unix:relative"},
		{"-httpListenAddr=unix:/unused", "-httpListenAddr.useProxyProtocol"},
		{"-httpListenAddr=", "-httpListenAddr=127.0.0.1:0"},
		{"-httpListenAddr.useProxyProtocol=true,false"},
		{"-http.connTimeout=-1s"},
		{"-http.corsOrigin=*"},
		{"-http.corsOrigin=https://bad.example.test/extra"},
		{"-tlsCipherSuites=unknown"},
		{"-tls", "-tlsCertFile=missing", "-tlsKeyFile=missing", "-tlsCipherSuites=TLS_RSA_WITH_RC4_128_SHA"},
	} {
		o := parse(t, append([]string{"-remoteWrite.url=http://127.0.0.1:1"}, args...)...)
		if _, _, err := o.configuration(); err == nil {
			t.Fatal("invalid listener settings accepted", args)
		}
	}
	for _, args := range [][]string{
		{"-pushmetrics.interval=0s"},
		{"-pushmetrics.header=Authorization:env:OVA_UNSET", "-pushmetrics.url=https://metrics.example.invalid"},
		{"-pushmetrics.header=X-Mode:test"},
		{"-metricsAuthKey=env:OVA_MISSING"},
		{"-httpAuth.password=env:OVA_MISSING"},
	} {
		o := parse(t, args...)
		if _, err := o.service.relay(o.auth, false, false); err == nil {
			t.Fatal("invalid service configuration was accepted")
		}
	}
}

func TestAgentPerListenerTLS(t *testing.T) {
	dir := t.TempDir()
	certA, keyA, _ := testcert.Identity(t, dir, "first", 31)
	certB, keyB, _ := testcert.Identity(t, dir, "second", 32)
	dst := httptest.NewServer(http.NotFoundHandler())
	defer dst.Close()
	listen := "127.0.0.1:0,127.0.0.1:0,127.0.0.1:0"
	a, stop := start(t, parse(t, "-httpListenAddr="+listen, "-tls=true,true,false", "-tlsCertFile="+certA+","+certB+",", "-tlsKeyFile="+keyA+","+keyB+",", "-tlsMinVersion=TLS12,TLS13,", "-tmpDataPath="+dir, "-remoteWrite.url="+dst.URL))
	defer stop()
	for i, name := range []string{certA, certB} {
		roots, err := trustBundle(name)
		if err != nil {
			t.Fatal(err)
		}
		cfg := &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12, MaxVersion: tls.VersionTLS12}
		conn, err := tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp", a.Listeners[i], cfg)
		if i == 1 {
			if err == nil {
				conn.Close()
				t.Fatal("second listener accepted TLS 1.2")
			}
			cfg.MaxVersion = tls.VersionTLS13
			conn, err = tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp", a.Listeners[i], cfg)
		}
		if err != nil {
			t.Fatal(err)
		}
		n := conn.ConnectionState().PeerCertificates[0].SerialNumber.Int64()
		conn.Close()
		if n != int64(31+i) {
			t.Fatalf("listener %d served certificate %d", i, n)
		}
	}
	pool := filepath.Join(dir, "trusted.pem")
	var combined []byte
	for _, name := range []string{certA, certB} {
		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		combined = append(combined, data...)
	}
	if err := os.WriteFile(pool, combined, 0600); err != nil {
		t.Fatal(err)
	}
	probe := parse(t, "-httpListenAddr="+strings.Join(a.Listeners, ","), "-tls=true,true,false", "-healthcheck", "-healthcheck.caFile="+pool)
	if err := probe.run(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"-tls=true,false"},
		{"-tls=true,true,false", "-tlsCertFile=" + certA, "-tlsKeyFile=" + keyA, "-mtls"},
		{"-tls=true,true,false", "-tlsCertFile=" + certA + "," + certB, "-tlsKeyFile=" + keyA},
		{"-tls=true,true,false", "-tlsCertFile=" + certA + "," + certB + "," + certA, "-tlsKeyFile=" + keyA},
		{"-tls", "-tlsCertFile=" + certA, "-tlsKeyFile=" + keyA, "-tlsMinVersion=TLS11"},
	} {
		o := parse(t, append([]string{"-httpListenAddr=" + listen, "-remoteWrite.url=" + dst.URL}, args...)...)
		if _, _, err := o.configuration(); err == nil {
			t.Fatal("invalid listener identities accepted")
		}
	}
}

func TestShutdownWithUnfinishedGRPCHandshake(t *testing.T) {
	target := httptest.NewServer(http.NotFoundHandler())
	defer target.Close()
	o := parse(t, "-httpListenAddr=127.0.0.1:0", "-otlp.grpcListenAddr=127.0.0.1:0",
		"-tmpDataPath="+t.TempDir(), "-remoteWrite.url="+target.URL, "-shutdownTimeout=500ms")
	a, stop := start(t, o)
	conn, err := net.DialTimeout("tcp", a.GRPC, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	// Read the start of the server's HTTP/2 settings without sending
	// a preface. No RPC has started, but the server owns the connection.
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	if _, err := io.ReadFull(conn, b[:]); err != nil {
		t.Fatal(err)
	}
	began := time.Now()
	stop()
	if elapsed := time.Since(began); elapsed > 2*time.Second {
		t.Fatalf("shutdown with idle gRPC connection took %v", elapsed)
	}
}
