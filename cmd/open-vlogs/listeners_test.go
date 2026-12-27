package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/pem"
	"flag"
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
)

func parseOptions(args ...string) (*options, error) {
	o := &options{}
	fs := flag.NewFlagSet("open-vlogs", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	o.flags(fs)
	return o, o.parse(fs, args)
}

func TestConfigPrecedenceAndMasks(t *testing.T) {
	t.Setenv("OVTEST_http_pathPrefix", "/from-env")
	t.Setenv("OVTEST_rule", "rule.yaml")
	t.Setenv("OVTEST_search_maxQueryDuration", "3s")
	t.Setenv("OVTEST_retentionPeriod", "14d")
	o, err := parseOptions("-envflag.enable", "-envflag.prefix=OVTEST_", "-retentionPeriod", "3d", "-httpListenAddr=127.0.0.1:0", "-httpListenAddr", "unix:/tmp/example-overrides", "-httpListenAddr.useProxyProtocol=true,false", "-rule=a.yml", "-rule=b.yml", "-secret.flags=rule,retentionPeriod")
	if err != nil {
		t.Fatal(err)
	}
	if !o.useProxy(0) || o.useProxy(1) || o.config.HTTP.PathPrefix != "/from-env" || o.config.Search.MaxDuration != 3*time.Second || o.storage.Retention != 72*time.Hour || strings.Join(o.config.Rules.Files, ",") != "a.yml,b.yml" {
		t.Fatal("precedence")
	}
	if o.config.Flags["rule"] != "<redacted>" || o.config.Flags["retentionPeriod"] != "<redacted>" || o.config.Flags["search.maxQueryDuration"] != "3s" || o.config.Flags["httpListenAddr"] != "127.0.0.1:0,unix:/tmp/example-overrides" {
		t.Fatal(o.config.Flags)
	}
	o, err = parseOptions("-envflag.prefix=OVTEST_", "-insert.disable")
	if err != nil || len(o.config.Flags) != 2 || o.storage.Retention != 7*24*time.Hour || !o.config.DisableInsert || o.config.HTTP.ServerHostname {
		t.Fatalf("disabled env defaults %v", err)
	}
	for _, args := range [][]string{
		{"-httpListenAddr=unix:/tmp/invalid", "-tls"},
		{"-httpListenAddr=unix:/tmp/invalid", "-httpListenAddr.useProxyProtocol"},
		{"-httpListenAddr.useProxyProtocol=true,false"},
		{"-http.maxGracefulShutdownDuration=0"},
		{"-http.idleConnTimeout=-1s"},
		{"-httpListenAddr=,localhost:0"},
		{"-demo", "argument"},
	} {
		if _, err := parseOptions(args...); err == nil {
			t.Errorf("invalid flags accepted %v", args)
		}
	}
}

func TestProbesWithTLSAndPrefix(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/logs/ready" {
			http.Redirect(w, r, "/logs/ready", 307)
			return
		}
		fmt.Fprintln(w, "OK")
	}))
	defer server.Close()
	ca := filepath.Join(t.TempDir(), "root.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(t.TempDir(), "must-stay-absent")
	o, err := parseOptions("-healthcheck", "-storageDataPath="+root, "-httpListenAddr="+server.Listener.Addr().String(), "-http.pathPrefix=/logs", "-tls", "-healthcheck.caFile="+ca)
	if err != nil {
		t.Fatal(err)
	}
	if err = o.run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(root); !os.IsNotExist(err) {
		t.Fatal("probe opened storage")
	}
	o.liveness = true
	if err = o.run(t.Context()); err == nil {
		t.Fatal("accepted redirect from /health")
	}
	o.liveness = false
	delete(o.tls.values, "healthcheck.caFile")
	if err = o.run(t.Context()); err == nil {
		t.Fatal("accepted untrusted certificate")
	}
	const suite = "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"
	if ids, err := cipherSuiteIDs([]string{suite}); err != nil || len(ids) != 1 || ids[0] != tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256 {
		t.Fatal(ids, err)
	}
	if _, err := cipherSuiteIDs([]string{"TLS_RSA_WITH_RC4_128_SHA"}); err == nil {
		t.Fatal("insecure cipher accepted")
	}
}

func TestProxyProtocolOnWire(t *testing.T) {
	o, err := parseOptions("-httpListenAddr.useProxyProtocol")
	if err != nil {
		t.Fatal(err)
	}
	l, err := o.listen("127.0.0.1:0", true)
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprintln(w, r.RemoteAddr) })}
	go server.Serve(l)
	defer server.Close()
	addr := l.Addr().String()
	if err := probe(t.Context(), addr, "/ready", false, nil, true); err != nil {
		t.Fatal(err)
	}
	if err := probe(t.Context(), addr, "/ready", false, nil, false); err == nil {
		t.Fatal("accepted plain connection")
	}
	for _, header := range []string{
		"PROXY TCP4 192.0.2.8 198.51.100.9 4567 80\r\n",
		"\r\n\r\n\x00\r\nQUIT\n\x21\x11\x00\x0c\xc0\x00\x02\x08\xc6\x33\x64\x09\x11\xd7\x00\x50",
	} {
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		conn.SetDeadline(time.Now().Add(2 * time.Second))
		_, err = io.WriteString(conn, header+"GET / HTTP/1.1\r\nHost: example.test\r\nConnection: close\r\n\r\n")
		if err != nil {
			t.Fatal(err)
		}
		res, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(res.Body)
		res.Body.Close()
		conn.Close()
		if err != nil || strings.TrimSpace(string(body)) != "192.0.2.8:4567" {
			t.Fatalf("%q: %v", body, err)
		}
	}
}

func TestMultipleListenersAndGracefulDrain(t *testing.T) {
	// macOS limits the socket path to 103 bytes, including test directories.
	dir, err := os.MkdirTemp("/tmp", "ov-sockets-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	first, second := "unix:"+dir+"/a", "unix:"+dir+"/b"
	o, err := parseOptions("-httpListenAddr="+first+","+second, "-storageDataPath="+t.TempDir(), "-http.pathPrefix=/logs", "-http.shutdownDelay=200ms", "-http.maxGracefulShutdownDuration=2s")
	if err != nil {
		t.Fatal(err)
	}
	o.access.Username = ""
	o.access.Password = ""
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	done := make(chan error, 1)
	go func() { done <- o.run(ctx) }()
	check, err := parseOptions("-healthcheck", "-httpListenAddr="+first+","+second, "-http.pathPrefix=/logs")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	for {
		err = check.run(t.Context())
		if err == nil {
			break
		}
		select {
		case e := <-done:
			t.Fatal("early exit", e)
		case <-time.After(10 * time.Millisecond):
			if time.Since(start) > 5*time.Second {
				t.Fatal(err)
			}
		}
	}
	open := func(sock, head string) net.Conn {
		t.Helper()
		c, err := net.Dial("unix", strings.TrimPrefix(sock, "unix:"))
		if err != nil {
			t.Fatal(err)
		}
		c.SetDeadline(time.Now().Add(4 * time.Second))
		if _, err = io.WriteString(c, head); err != nil {
			t.Fatal(err)
		}
		return c
	}
	line := "{\"_msg\":\"finish during shutdown\"}\n"
	c := open(first, fmt.Sprintf("POST /logs/insert/jsonline HTTP/1.1\r\nHost: localhost\r\nContent-Length: %d\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n", len(line)))
	defer c.Close()
	rd := bufio.NewReader(c)
	interim, err := http.ReadResponse(rd, nil)
	if err != nil || interim.StatusCode != 100 {
		t.Fatalf("upload not ready: %v %v", interim, err)
	}
	interim.Body.Close()
	stop()
	start = time.Now()
	for {
		err = check.run(t.Context())
		if err != nil {
			break
		}
		if time.Since(start) > time.Second {
			t.Fatal("still healthy after drain")
		}
	}
	if !strings.Contains(err.Error(), "503") {
		t.Fatalf("expected draining, got %v", err)
	}
	if _, err = io.WriteString(c, line); err != nil {
		t.Fatal(err)
	}
	res, err := http.ReadResponse(rd, nil)
	if err != nil || res.StatusCode != 200 || res.Header.Get("X-Open-VLogs-Ingested") != "1" {
		t.Fatalf("in-flight upload dropped: %v %v", res, err)
	}
	res.Body.Close()
	select {
	case err = <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown hung")
	}
	if err = check.run(t.Context()); err == nil {
		t.Fatal("listener remained active")
	}
}

func TestIngestCacheOptions(t *testing.T) {
	o, err := parseOptions()
	if err != nil {
		t.Fatal(err)
	}
	s := o.config.Ingest
	if s.InternStringMaxLen != 500 || s.InternStringCacheExpireDuration != 6*time.Minute || s.InternStringDisableCache {
		t.Fatal("default string options")
	}
	o, err = parseOptions("-internStringMaxLen=2456", "-internStringCacheExpireDuration=9m", "-internStringDisableCache")
	if err != nil {
		t.Fatal(err)
	}
	s = o.config.Ingest
	if s.InternStringMaxLen != 2456 || s.InternStringCacheExpireDuration != 9*time.Minute || !s.InternStringDisableCache {
		t.Fatal("custom string options")
	}
	for _, arg := range []string{"-internStringMaxLen=-10", "-internStringCacheExpireDuration=0"} {
		if _, err := parseOptions(arg); err == nil {
			t.Fatal("accepted", arg)
		}
	}
}

func TestPushFlags(t *testing.T) {
	o, err := parseOptions("-metrics.exposeMetadata", "-pushmetrics.url=http://127.0.0.1:9401/a", "-pushmetrics.url=http://127.0.0.1:9402/b", "-pushmetrics.interval=4s", "-pushmetrics.extraLabel=cluster=\"a,b\"", "-pushmetrics.header=X-Team:engineering", "-pushmetrics.disableCompression")
	if err != nil {
		t.Fatal(err)
	}
	m := o.config.Metrics
	if !m.ExposeMetadata || !m.DisableCompression || m.Interval != 4*time.Second || len(m.URLs) != 2 || len(m.Headers) != 1 || len(m.ExtraLabels) != 1 || m.ExtraLabels[0] != `cluster="a,b"` {
		t.Fatal("bad options")
	}
	if o.config.Flags["pushmetrics.url"] != "<redacted>" || o.config.Flags["pushmetrics.header"] != "<redacted>" {
		t.Fatal("push destinations must be redacted")
	}
	if _, err := parseOptions("-pushmetrics.interval=0s"); err == nil {
		t.Fatal("zero interval")
	}
}
