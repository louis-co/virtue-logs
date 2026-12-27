package certificates

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/crypto/acme"
)

const testHost = "logs.example.test"
const testContact = "operator@example.test"

// A minimal loopback ACME peer. It exercises the library's order, ALPN
// challenge, CSR, issuance and renewal behavior. It trusts its own test
// client's JOSE envelope and does not implement account authorization.
type testAuthority struct {
	t                         *testing.T
	cert                      *x509.Certificate
	key                       ed25519.PrivateKey
	roots                     *x509.CertPool
	api                       *httptest.Server
	mu                        sync.Mutex
	listener                  string
	orders                    map[int]*testOrder
	accounts, checked, issued atomic.Int32
	renew                     chan struct{}
}
type testOrder struct {
	number int
	token  string
	valid  bool
	pem    []byte
}

func require(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func authority(t *testing.T, renew bool) *testAuthority {
	t.Helper()
	public, key, err := ed25519.GenerateKey(rand.Reader)
	require(t, err)
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "Ephemeral local test CA"},
		NotBefore: now.Add(-24 * time.Hour), NotAfter: now.Add(365 * 24 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	raw, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, public, key)
	require(t, err)
	cert, err := x509.ParseCertificate(raw)
	require(t, err)
	a := &testAuthority{t: t, cert: cert, key: key, roots: x509.NewCertPool(), orders: make(map[int]*testOrder)}
	a.roots.AddCert(cert)
	if renew {
		a.renew = make(chan struct{})
	}
	a.api = httptest.NewTLSServer(http.HandlerFunc(a.handle))
	t.Cleanup(a.api.Close)
	return a
}

func (a *testAuthority) client() *acme.Client {
	c := *a.api.Client()
	c.Timeout = 5 * time.Second
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	tr := c.Transport.(*http.Transport).Clone()
	tr.Proxy = nil
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr != a.api.Listener.Addr().String() {
			return nil, errors.New("unexpected non-mock ACME address")
		}
		return (&net.Dialer{}).DialContext(ctx, network, addr)
	}
	c.Transport = tr
	a.t.Cleanup(c.CloseIdleConnections)
	return &acme.Client{HTTPClient: &c, DirectoryURL: a.api.URL + "/directory", RetryBackoff: func(int, *http.Request, *http.Response) time.Duration { return 0 }}
}

func (a *testAuthority) end(path string, n int) string {
	return a.api.URL + "/" + path + "/" + strconv.Itoa(n)
}

type object = map[string]any

func jsonReply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func (a *testAuthority) handle(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Replay-Nonce", rand.Text())
	w.Header().Set("Cache-Control", "no-store")
	base := a.api.URL
	if r.URL.Path == "/directory" && r.Method == "GET" {
		jsonReply(w, 200, object{"newNonce": base + "/nonce", "newAccount": base + "/accounts", "newOrder": base + "/orders", "revokeCert": base + "/revoke", "keyChange": base + "/change", "meta": object{"termsOfService": base + "/terms"}})
		return
	}
	if r.URL.Path == "/nonce" && r.Method == "HEAD" {
		w.WriteHeader(204)
		return
	}
	var envelope struct{ Protected, Payload, Signature string }
	if r.Method != "POST" || json.NewDecoder(io.LimitReader(r.Body, 128<<10)).Decode(&envelope) != nil || envelope.Protected == "" || envelope.Signature == "" {
		a.t.Error("expected a signed ACME POST")
		w.WriteHeader(400)
		return
	}
	raw, err := base64.RawURLEncoding.DecodeString(envelope.Payload)
	if err != nil {
		w.WriteHeader(400)
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	switch r.URL.Path {
	case "/accounts":
		var reg struct {
			Contact              []string
			TermsOfServiceAgreed bool
		}
		if json.Unmarshal(raw, &reg) != nil || len(reg.Contact) != 1 || reg.Contact[0] != "mailto:"+testContact || !reg.TermsOfServiceAgreed {
			a.t.Error("unexpected test registration")
			w.WriteHeader(400)
			return
		}
		status := 201
		if a.accounts.Add(1) > 1 {
			status = 200
		}
		w.Header().Set("Location", base+"/account/1")
		jsonReply(w, status, object{"status": "valid", "contact": reg.Contact, "orders": base + "/orders"})
		return
	case "/orders":
		var order struct {
			Identifiers []struct{ Type, Value string }
		}
		if json.Unmarshal(raw, &order) != nil || len(order.Identifiers) != 1 || order.Identifiers[0].Type != "dns" || order.Identifiers[0].Value != testHost {
			a.t.Error("unexpected test certificate identifier")
			w.WriteHeader(400)
			return
		}
		n := len(a.orders) + 1
		if n == 2 && a.renew != nil {
			select {
			case <-a.renew:
			case <-time.After(4 * time.Second):
				w.WriteHeader(400)
				return
			}
		}
		o := &testOrder{number: n, token: rand.Text()}
		a.orders[n] = o
		w.Header().Set("Location", a.end("order", n))
		jsonReply(w, 201, a.order(o))
		return
	}
	kind, id, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	n, _ := strconv.Atoi(id)
	o := a.orders[n]
	if o == nil {
		a.t.Error("unknown test order")
		w.WriteHeader(404)
		return
	}
	switch kind {
	case "auth":
		if strings.Contains(string(raw), "deactivated") {
			jsonReply(w, 200, object{"status": "deactivated"})
			return
		}
		status := "pending"
		if o.valid {
			status = "valid"
		}
		jsonReply(w, 200, object{
			"identifier": object{"type": "dns", "value": testHost}, "status": status,
			"challenges": []object{{"type": "tls-alpn-01", "url": a.end("challenge", n), "token": o.token, "status": status}},
		})
	case "challenge":
		if err := probeChallenge(a.listener); err != nil {
			a.t.Errorf("TLS-ALPN-01 probe: %v", err)
			w.WriteHeader(400)
			return
		}
		o.valid = true
		a.checked.Add(1)
		jsonReply(w, 200, object{"type": "tls-alpn-01", "url": a.end("challenge", n), "token": o.token, "status": "valid"})
	case "order":
		w.Header().Set("Location", a.end("order", n))
		jsonReply(w, 200, a.order(o))
	case "finalize":
		pem, err := a.issue(o, raw)
		if err != nil {
			a.t.Error(err)
			w.WriteHeader(400)
			return
		}
		o.pem = pem
		a.issued.Add(1)
		w.Header().Set("Location", a.end("order", n))
		jsonReply(w, 200, a.order(o))
	case "cert":
		if len(o.pem) == 0 {
			w.WriteHeader(404)
			return
		}
		w.Header().Set("Content-Type", "application/pem-certificate-chain")
		w.Write(o.pem)
	default:
		a.t.Error("unexpected ACME route")
		w.WriteHeader(404)
	}
}

func (a *testAuthority) order(o *testOrder) object {
	n := o.number
	order := object{"status": "pending", "identifiers": []object{{"type": "dns", "value": testHost}}, "authorizations": []string{a.end("auth", n)}, "finalize": a.end("finalize", n)}
	if o.valid {
		order["status"] = "ready"
	}
	if len(o.pem) > 0 {
		order["status"] = "valid"
		order["certificate"] = a.end("cert", n)
	}
	return order
}

func (a *testAuthority) issue(o *testOrder, payload []byte) ([]byte, error) {
	var req struct{ CSR string }
	if !o.valid || json.Unmarshal(payload, &req) != nil {
		return nil, errors.New("missing validation or CSR")
	}
	der, err := base64.RawURLEncoding.DecodeString(req.CSR)
	if err != nil {
		return nil, err
	}
	csr, err := x509.ParseCertificateRequest(der)
	if err != nil {
		return nil, err
	}
	if csr.CheckSignature() != nil || len(csr.DNSNames) != 1 || csr.DNSNames[0] != testHost {
		return nil, errors.New("invalid certificate request")
	}
	now := time.Now()
	until := now.Add(90 * 24 * time.Hour)
	if o.number == 1 && a.renew != nil {
		until = now.Add(5 * time.Minute)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(int64(o.number + 10)), Subject: csr.Subject, DNSNames: csr.DNSNames,
		NotBefore: now.Add(-time.Hour), NotAfter: until,
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	leaf, err := x509.CreateCertificate(rand.Reader, template, a.cert, csr.PublicKey, a.key)
	if err != nil {
		return nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leaf}), nil
}

func (a *testAuthority) clientIdentity(t *testing.T) tls.Certificate {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	require(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(99), Subject: pkix.Name{CommonName: "synthetic client"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	leaf, err := x509.CreateCertificate(rand.Reader, tmpl, a.cert, pub, a.key)
	require(t, err)
	return tls.Certificate{Certificate: [][]byte{leaf}, PrivateKey: key}
}

// ACME validation certificates are self-signed with a critical extension.
// Verify the protocol-specific identity here instead of using public PKI.
func probeChallenge(address string) error {
	if host, _, err := net.SplitHostPort(address); err != nil || host != "127.0.0.1" {
		return errors.New("unexpected challenge peer")
	}
	verify := func(s tls.ConnectionState) error {
		if s.NegotiatedProtocol != acme.ALPNProto || len(s.PeerCertificates) != 1 {
			return errors.New("unexpected ALPN or chain length")
		}
		cert := s.PeerCertificates[0]
		if len(cert.DNSNames) != 1 || cert.DNSNames[0] != testHost || cert.CheckSignature(cert.SignatureAlgorithm, cert.RawTBSCertificate, cert.Signature) != nil {
			return errors.New("invalid challenge identity")
		}
		for _, e := range cert.Extensions {
			if e.Id.Equal(asn1.ObjectIdentifier{1, 3, 6, 1, 5, 5, 7, 1, 31}) && e.Critical {
				var value []byte
				if rest, err := asn1.Unmarshal(e.Value, &value); err == nil && len(rest) == 0 && len(value) == 32 {
					return nil
				}
			}
		}
		return errors.New("missing critical ACME challenge extension")
	}
	cfg := &tls.Config{ServerName: testHost, MinVersion: tls.VersionTLS12, NextProtos: []string{acme.ALPNProto}, InsecureSkipVerify: true, VerifyConnection: verify}
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", address, cfg)
	if err != nil {
		return err
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(2 * time.Second))
	// Even a successful challenge must have no route to the HTTP handler.
	fmt.Fprint(conn, "GET /private HTTP/1.1\r\nHost: "+testHost+"\r\nConnection: close\r\n\r\n")
	var b [1]byte
	if n, _ := conn.Read(b[:]); n != 0 {
		return errors.New("served application bytes on validation-only connection")
	}
	return nil
}

func (a *testAuthority) serve(t *testing.T, cfg *tls.Config) (string, *atomic.Int32, func()) {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	require(t, err)
	a.mu.Lock()
	a.listener = l.Addr().String()
	a.mu.Unlock()
	var hits atomic.Int32
	srv := &http.Server{TLSConfig: cfg, ErrorLog: log.New(io.Discard, "", 0), ReadHeaderTimeout: 8 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits.Add(1); w.WriteHeader(204) })}
	done := make(chan error, 1)
	go func() { done <- srv.ServeTLS(l, "", "") }()
	stop := sync.OnceFunc(func() {
		srv.Close()
		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			t.Error(err)
		}
	})
	t.Cleanup(stop)
	return l.Addr().String(), &hits, stop
}

func request(address string, cfg *tls.Config) (int64, error) {
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 6 * time.Second}, "tcp", address, cfg)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(4 * time.Second))
	if _, err := fmt.Fprint(conn, "GET /private HTTP/1.1\r\nHost: "+testHost+"\r\nConnection: close\r\n\r\n"); err != nil {
		return 0, err
	}
	reply, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		return 0, err
	}
	defer reply.Body.Close()
	if reply.StatusCode != 204 {
		return 0, errors.New("application request denied")
	}
	return conn.ConnectionState().PeerCertificates[0].SerialNumber.Int64(), nil
}
