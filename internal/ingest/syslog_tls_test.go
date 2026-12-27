package ingest

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"flag"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// The only key material used by these tests is a fresh, short-lived fixture
// generated for the loopback listener. No credentials or certificates ship.
func syslogTestIdentity(t *testing.T) (string, string, tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true, IsCA: true, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	dir := t.TempDir()
	certPath, keyPath := filepath.Join(dir, "fixture.crt"), filepath.Join(dir, "fixture.key")
	if err := os.WriteFile(certPath, certPEM, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0600); err != nil {
		t.Fatal(err)
	}
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(certPEM) {
		t.Fatal("invalid fixture")
	}
	return certPath, keyPath, pair, pool
}

func TestSyslogTLSAndMutualAuthentication(t *testing.T) {
	cert, key, pair, pool := syslogTestIdentity(t)
	for _, mode := range []string{"tls", "mtls"} {
		t.Run(mode, func(t *testing.T) {
			var flags SystemFlags
			fs := flag.NewFlagSet("syslog", flag.ContinueOnError)
			flags.Register(fs)
			args := []string{"-syslog.listenAddr.tcp=127.0.0.1:0", "-syslog.tls", "-syslog.tlsCertFile=" + cert, "-syslog.tlsKeyFile=" + key}
			if mode == "mtls" {
				args = append(args, "-syslog.mtls", "-syslog.mtlsCAFile="+cert)
			} else {
				args = append(args, "-syslog.tlsMinVersion=TLS12", "-syslog.tlsCipherSuites=TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256")
			}
			if err := fs.Parse(args); err != nil {
				t.Fatal(err)
			}
			s, events := systemReceiver(t)
			ls, err := flags.Start(t.Context(), s)
			if err != nil {
				t.Fatal(err)
			}
			defer ls.Close()
			addr := ls[0].Addr().String()
			dialer := &net.Dialer{Timeout: 3 * time.Second}
			client := &tls.Config{RootCAs: pool}
			if mode == "mtls" {
				// With TLS 1.3 a client can finish its half of the handshake
				// before it learns that the server requires a certificate.
				bad, err := tls.DialWithDialer(dialer, "tcp", addr, client)
				if err == nil {
					bad.SetDeadline(time.Now().Add(time.Second))
					io.WriteString(bad, "<13>1 - host agent 7 id - must reject\n")
					if _, err := bad.Read(make([]byte, 1)); err == nil || os.IsTimeout(err) {
						t.Errorf("server failed to reject a client without a certificate: %v", err)
					}
					bad.Close()
				}
				client = client.Clone()
				client.Certificates = []tls.Certificate{pair}
			} else {
				client.MaxVersion = tls.VersionTLS12
			}
			c, err := tls.DialWithDialer(dialer, "tcp", addr, client)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			syslogSend(t, c, "<13>1 - host agent 7 id - encrypted\n")
			systemFields(t, systemNext(t, events).Fields, map[string]string{"_msg": "encrypted", "app_name": "agent"})
		})
	}
}

func TestSyslogInvalidSettingsFailBeforeServing(t *testing.T) {
	for _, args := range [][]string{
		{"-syslog.timezone=Invalid/Timezone"},
		{"-syslog.listenAddr.udp=127.0.0.1:0", "-syslog.compressMethod.udp=bad"},
		{"-syslog.listenAddr.tcp=127.0.0.1:0", "-syslog.tls"},
		{"-syslog.listenAddr.tcp=127.0.0.1:0", "-syslog.mtls"},
		{"-syslog.listenAddr.tcp=127.0.0.1:0", "-syslog.streamFields.tcp=[unquoted]"},
		{"-syslog.listenAddr.tcp=127.0.0.1:0", "-syslog.extraFields.tcp=bad"},
		{"-syslog.listenAddr.tcp=127.0.0.1:0", "-syslog.tenantID.tcp=4294967296:1"},
		{"-journald.tenantID=-3:4"},
		{"-syslog.tenantID.tcp=1:3"},
	} {
		var flags SystemFlags
		fs := flag.NewFlagSet("syslog", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		flags.Register(fs)
		if err := fs.Parse(args); err != nil {
			continue
		}
		if ls, err := flags.Start(t.Context(), &Server{}); err == nil {
			ls.Close()
			t.Errorf("accepted invalid flags: %v", args)
		}
	}
}
