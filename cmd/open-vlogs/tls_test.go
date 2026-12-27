package main

import (
	"crypto/tls"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"golang.org/x/crypto/acme"
)

func TestListenerTLSLayout(t *testing.T) {
	const local = "-httpListenAddr=127.0.0.1:0,127.0.0.1:0"
	const mixed = "-httpListenAddr=127.0.0.1:0,192.0.2.50:0"
	for _, args := range [][]string{
		{local, "-tls=true,"}, {local, "-tls=,true"}, {local, "-tls", "-mtls=true,"},
		{local, "-tls=true,true,false"}, {local, "-tls", "-mtls=true,true,false"},
		{local, "-tls", "-tlsKeyFile=a,b,c"}, {local, "-tls", "-healthcheck.serverName=a,b,c"},
		{local, "-tls=true,false", "-mtls"}, {local, "-tls", "-mtls=true,false", "-mtlsCAFile=a,b"},
		{local, "-tls=false,true", "-tlsCertFile=unused,valid"},
		{local, "-tls=true,false", "-http.header.hsts=max-age=3600"},
		{local, "-tls=true,true", "-tlsMinVersion=TLS13,TLS11"},
		{local, "-tls", "-tlsMinVersion=TLS12,TLS13", "-tlsCipherSuites=TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256"},
		{local, "-tls", "-healthcheck.certFile=a,b", "-healthcheck.keyFile=a,"},
		{local, "-tls=false,true", "-otlp.grpcListenAddr=:4317"},
		{mixed, "-tls=true,false"}, {mixed, "-tls=true,"},
		{mixed, "-tls=true,false", readFlag, "-auth.file=x"},
		{mixed, "-tls=true,false", "-internaldelete.enable", "-internaldelete.victoriaLogs", "-auth.file=x"},
		{local, "-tls=true,false", "-healthcheck.caFile=a,b"},
	} {
		if _, err := parseOptions(args...); err == nil {
			t.Errorf("accepted invalid TLS layout %q", args)
		}
	}
	for _, args := range [][]string{
		{mixed, "-tls=false,true", readFlag, "-auth.file=x"},
		{local, "-tls", "-mtls=true,false", "-mtlsCAFile=roots.pem"},
		{local, "-tls=true,false", "-healthcheck", "-healthcheck.certFile=client.pem", "-healthcheck.keyFile=client.key,"},
		{local, "-tls=true,false", "-healthcheck", "-healthcheck.certFile=client.pem,", "-healthcheck.keyFile=client.key"},
		{local, "-tls", "-healthcheck", "-mtls", autoHosts, autoEmail, "-tlsCertFile=probe.pem", "-tlsKeyFile=probe.key"},
		{local, "-tls=false,true", "-otlp.grpcListenAddr=127.0.0.1:4317"},
		{"-httpListenAddr=unix:/tmp/example,127.0.0.1:0", "-tls=false,true"},
	} {
		if _, err := parseOptions(args...); err != nil {
			t.Errorf("valid TLS layout %q: %v", args, err)
		}
	}
	t.Setenv("OV_TEST_tls", "false")
	t.Setenv("OV_TEST_tlsCertFile", `'a,1.pem',b.pem`)
	o, err := parseOptions(local, "-envflag.enable", "-envflag.prefix=OV_TEST_", "-tls", "-tls=true", "-tlsKeyFile=k1", "-tlsKeyFile=k2")
	if err != nil || !slices.Equal(o.tls.enabled, tlsList{true, true}) || o.tls.at("tlsCertFile", 0) != "a,1.pem" || o.tls.at("tlsKeyFile", 1) != "k2" {
		t.Fatal("indexed environment or repeated options failed", err)
	}
}

func TestServerPerListenerAutomaticTLS(t *testing.T) {
	root := t.TempDir()
	cache := filepath.Join(root, "cache")
	o, err := parseOptions("-httpListenAddr=127.0.0.1:0,127.0.0.1:0", "-tls", "-mtls=true,false",
		"-tlsMinVersion=TLS13,TLS12", autoEmail, autoHosts, "-tlsAutocertCacheDir="+cache)
	if err != nil {
		t.Fatal(err)
	}
	configs, err := o.listenerConfigs()
	if err != nil {
		t.Fatal(err)
	}
	if configs[0] == configs[1] {
		t.Fatal("shared mutable listener config")
	}
	for i, cfg := range configs {
		hello := &tls.ClientHelloInfo{ServerName: "archive.example.test", SupportedProtos: []string{"h2"}}
		next, err := cfg.GetConfigForClient(hello)
		if err != nil {
			t.Fatal(err)
		}
		if next.MinVersion != []uint16{tls.VersionTLS13, tls.VersionTLS12}[i] || next.ClientAuth != []tls.ClientAuthType{tls.RequireAndVerifyClientCert, tls.NoClientCert}[i] {
			t.Fatalf("listener %d lost its version or client policy", i)
		}
		hello.SupportedProtos = []string{acme.ALPNProto}
		check, err := cfg.GetConfigForClient(hello)
		if err != nil || !slices.Equal(check.NextProtos, []string{acme.ALPNProto}) || check.ClientAuth != tls.NoClientCert {
			t.Fatalf("challenge isolation: %v", err)
		}
		hello.SupportedProtos = []string{"h2", acme.ALPNProto}
		if _, err = cfg.GetConfigForClient(hello); err == nil {
			t.Fatal("mixed ACME and application protocols")
		}
	}
	if files, err := os.ReadDir(cache); err != nil || len(files) != 0 {
		t.Fatal("unexpected issuance", err)
	}
}
