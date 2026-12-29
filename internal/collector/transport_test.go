package collector

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"golang.org/x/net/dns/dnsmessage"
)

func proxyAuth(t *testing.T, c *Destination) string {
	t.Helper()
	t.Setenv("OVA_TEST_PROXY_USER", rand.Text())
	t.Setenv("OVA_TEST_PROXY_PASSWORD", rand.Text())
	c.ProxyUsername = Secret{Env: "OVA_TEST_PROXY_USER"}
	c.ProxyPassword = Secret{Env: "OVA_TEST_PROXY_PASSWORD"}
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(os.Getenv(c.ProxyUsername.Env)+":"+os.Getenv(c.ProxyPassword.Env)))
}

func sendOne(t *testing.T, c Destination) response {
	t.Helper()
	remote, err := newRemote(c)
	if err != nil {
		t.Fatal(err)
	}
	defer remote.close()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	return remote.send(ctx, logdata.Tenant{Account: 5, Project: 1}, []byte("synthetic"))
}

func TestForwardProxy(t *testing.T) {
	c := Destination{URL: "http://127.0.0.1:12345/insert/jsonline?plain=1", Headers: http.Header{"Content-Type": {"application/json"}}}
	expected := proxyAuth(t, &c)
	var calls atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.RequestURI != c.URL || r.Header.Get("Proxy-Authorization") != expected || r.Header.Get("Authorization") != "" || r.Header.Get("AccountID") != "5" || r.Header.Get("Content-Type") != "application/json" {
			t.Error("incorrect HTTP proxy request")
		}
		w.WriteHeader(204)
	}))
	defer proxy.Close()
	c.ProxyURL = proxy.URL
	if r := sendOne(t, c); r.status != 204 || calls.Load() != 1 {
		t.Fatal(r.status, calls.Load())
	}
}

func relaySocket(front, back net.Conn) {
	defer front.Close()
	defer back.Close()
	done := make(chan struct{})
	go func() { io.Copy(back, front); back.Close(); close(done) }()
	io.Copy(front, back)
	front.Close()
	<-done
}

func TestProxyCONNECT(t *testing.T) {
	for _, secure := range []bool{false, true} {
		name := "HTTP"
		if secure {
			name = "HTTPS"
		}
		t.Run(name, func(t *testing.T) {
			var connects, received atomic.Int32
			t.Setenv("OVA_TEST_RECEIVER", rand.Text())
			receiver := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				received.Add(1)
				if r.TLS == nil || r.Header.Get("Authorization") != "Bearer "+os.Getenv("OVA_TEST_RECEIVER") || r.Header.Get("Proxy-Authorization") != "" {
					t.Error("misrouted receiver or proxy credentials")
				}
				if len(r.TLS.PeerCertificates) == 0 {
					t.Error("receiver did not get its client certificate")
				}
				w.WriteHeader(204)
			}))
			receiver.TLS = &tls.Config{ClientAuth: tls.RequireAnyClientCert, MinVersion: tls.VersionTLS12}
			receiver.Config.ErrorLog = log.New(io.Discard, "", 0)
			receiver.StartTLS()
			defer receiver.Close()
			c := Destination{URL: receiver.URL, CAFile: testCA(t, receiver), Bearer: Secret{Env: "OVA_TEST_RECEIVER"}}
			expected := proxyAuth(t, &c)
			var wg sync.WaitGroup
			proxy := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "CONNECT" || r.Host != receiver.Listener.Addr().String() || r.Header.Get("Proxy-Authorization") != expected || r.Header.Get("Authorization") != "" || r.Header.Get("AccountID") != "" {
					t.Error("unexpected CONNECT target or headers")
					w.WriteHeader(403)
					return
				}
				if secure && (r.TLS == nil || len(r.TLS.PeerCertificates) > 0) {
					t.Error("HTTPS proxy received receiver TLS identity")
				}
				back, err := net.DialTimeout("tcp", receiver.Listener.Addr().String(), 2*time.Second)
				if err != nil {
					t.Error(err)
					w.WriteHeader(502)
					return
				}
				// After Hijack, proxy.Close no longer waits for this handler.
				// Register before handing off the connection so Wait cannot
				// race with the first Add or return while the relay is live.
				wg.Add(1)
				defer wg.Done()
				front, _, err := w.(http.Hijacker).Hijack()
				if err != nil {
					back.Close()
					t.Error(err)
					return
				}
				connects.Add(1)
				io.WriteString(front, "HTTP/1.1 200 Connection Established\r\n\r\n")
				relaySocket(front, back)
			}))
			proxy.Config.ErrorLog = log.New(io.Discard, "", 0)
			if secure {
				proxy.TLS = &tls.Config{MinVersion: tls.VersionTLS12, ClientAuth: tls.RequestClientCert}
				proxy.StartTLS()
			} else {
				proxy.Start()
			}
			defer func() { proxy.Close(); wg.Wait() }()
			c.ProxyURL = proxy.URL
			if secure {
				if r := sendOne(t, c); r.status != 0 || connects.Load() != 0 {
					t.Fatal("receiver CA was used to trust the proxy")
				}
				c.ProxyCAFile = testCA(t, proxy)
			}
			d, err := newRemote(c)
			if err != nil {
				t.Fatal(err)
			}
			defer d.close()
			// Use the synthetic in-memory TLS key pair supplied by httptest.
			d.client.Transport.(*http.Transport).TLSClientConfig.Certificates = receiver.TLS.Certificates
			if r := d.send(t.Context(), logdata.Tenant{}, []byte("synthetic")); r.status != 204 || connects.Load() != 1 || received.Load() != 1 {
				t.Fatal(r.status, connects.Load(), received.Load())
			}
		})
	}
}

func TestSOCKS5Proxy(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
	defer server.Close()
	addr := server.Listener.Addr().(*net.TCPAddr)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	err = listener.(*net.TCPListener).SetDeadline(time.Now().Add(4 * time.Second))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		front, err := listener.Accept()
		if err != nil {
			t.Error(err)
			return
		}
		defer front.Close()
		front.SetDeadline(time.Now().Add(4 * time.Second))
		var b [10]byte
		if _, err := io.ReadFull(front, b[:3]); err != nil || b[0] != 5 || b[1] != 1 || b[2] != 0 {
			t.Error("invalid SOCKS5 handshake")
			return
		}
		front.Write([]byte{5, 0})
		if _, err := io.ReadFull(front, b[:]); err != nil || b[0] != 5 || b[1] != 1 || b[3] != 1 || !net.IP(b[4:8]).Equal(addr.IP) || int(binary.BigEndian.Uint16(b[8:])) != addr.Port {
			t.Error("invalid SOCKS5 target")
			return
		}
		back, err := net.DialTimeout("tcp", addr.String(), 2*time.Second)
		if err != nil {
			t.Error(err)
			return
		}
		b[1] = 0
		front.Write(b[:])
		relaySocket(front, back)
	}()
	r := sendOne(t, Destination{URL: server.URL, ProxyURL: "socks5://" + listener.Addr().String()})
	<-done
	if r.status != 204 {
		t.Fatal(r.status)
	}
}

func TestInvalidProxyAndServiceConfig(t *testing.T) {
	ref := Secret{Env: "OVA_TEST_LOGIN"}
	t.Setenv(ref.Env, rand.Text())
	for _, c := range []Destination{
		{URL: "http://srv+"}, {URL: "http://srv+host:1234"}, {URL: "http://srv+test..invalid"}, {URL: "http://srv+127.0.0.1"},
		{ProxyURL: "http://user@proxy.invalid"}, {ProxyURL: "http://proxy.invalid/path"}, {ProxyURL: "ftp://proxy.invalid"},
		{ProxyURL: "http://127.0.0.1:0"}, {ProxyURL: "socks5://127.0.0.1:99999"}, {ProxyURL: "https://proxy.invalid?key=x"},
		{ProxyURL: "http://proxy.invalid", ProxyCAFile: "ca"}, {ProxyURL: "https://proxy.invalid", ProxyUsername: ref},
		{ProxyURL: "http://proxy.invalid", ProxyPassword: ref, ProxyUsername: ref},
		{URL: "http://127.0.0.1", ProxyURL: "http://127.0.0.1", Bearer: ref},
		{ProxyPassword: ref}, {TLSHandshakeTimeout: -time.Second},
		{Headers: http.Header{"Content-Type": {"application/yaml"}}},
		{Format: "native", Headers: http.Header{"Content-Type": {"application/json"}}},
	} {
		if c.URL == "" {
			c.URL = "https://receiver.invalid"
		}
		if _, err := newRemote(c); err == nil {
			t.Error("accepted invalid proxy, media type or service configuration")
		}
	}
}

// Serve real DNS packets on loopback. The injected resolver never consults
// system DNS for the synthetic service name.
func dnsService(t *testing.T, port *atomic.Uint32) *net.Resolver {
	t.Helper()
	conn, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	t.Cleanup(func() { conn.Close(); <-done })
	go func() {
		defer close(done)
		var b [4096]byte
		for {
			n, addr, err := conn.ReadFrom(b[:])
			if err != nil {
				return
			}
			var m dnsmessage.Message
			if err := m.Unpack(b[:n]); err != nil || len(m.Questions) != 1 || m.Questions[0].Type != dnsmessage.TypeSRV || m.Questions[0].Name.String() != "logs.test." {
				t.Error("unexpected DNS request")
				return
			}
			m.Header.Response = true
			m.Header.RecursionAvailable = true
			m.Additionals = nil
			m.Answers = []dnsmessage.Resource{{Header: dnsmessage.ResourceHeader{Name: m.Questions[0].Name, Type: dnsmessage.TypeSRV, Class: dnsmessage.ClassINET, TTL: 1}, Body: &dnsmessage.SRVResource{Port: uint16(port.Load()), Target: dnsmessage.MustNewName("localhost.")}}}
			data, err := m.Pack()
			if err != nil {
				t.Error(err)
				return
			}
			if _, err := conn.WriteTo(data, addr); err != nil {
				return
			}
		}
	}()
	return &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "udp4", conn.LocalAddr().String())
	}}
}

func TestSRVNewConnectionsAndProxy(t *testing.T) {
	var port atomic.Uint32
	dns := dnsService(t, &port)
	c := Destination{URL: "http://srv+logs.test./insert/jsonline", Resolver: dns, Timeout: 3 * time.Second}
	d, err := newRemote(c)
	if err != nil {
		t.Fatal(err)
	}
	defer d.close()
	if r := d.send(t.Context(), logdata.Tenant{}, nil); r.status != 0 || d.service.failures.Load() != 1 {
		t.Error("invalid SRV record accepted")
	}
	for _, status := range []int{201, 202} {
		receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Host != "logs.test" || r.URL.Path != "/insert/jsonline" {
				t.Error("wrong logical host or path")
			}
			w.Header().Set("Connection", "close")
			w.WriteHeader(status)
		}))
		port.Store(uint32(receiver.Listener.Addr().(*net.TCPAddr).Port))
		r := d.send(t.Context(), logdata.Tenant{}, nil)
		receiver.Close()
		if r.status != status {
			t.Fatalf("stale SRV address or failed resolution, got %d", r.status)
		}
	}
	if d.service.lookups.Load() != 3 {
		t.Error(d.service.lookups.Load())
	}
	port.Store(12345)
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.RequestURI, "http://localhost:12345/") {
			t.Error("proxy did not receive resolved address")
		}
		w.WriteHeader(204)
	}))
	defer proxy.Close()
	c.ProxyURL = proxy.URL
	if r := sendOne(t, c); r.status != 204 {
		t.Fatal(r.status)
	}
}
