package collector

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/metrics"
)

func testCA(t *testing.T, s *httptest.Server) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "local-ca.pem")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func oauthReference(t *testing.T, tokenURL string) OAuth2Config {
	t.Helper()
	t.Setenv("OVA_TEST_ID", rand.Text())
	t.Setenv("OVA_TEST_SECRET", rand.Text())
	return OAuth2Config{
		ClientID: Secret{Env: "OVA_TEST_ID"}, ClientSecret: Secret{Env: "OVA_TEST_SECRET"},
		TokenURL: tokenURL, Scopes: "logs.write; service", PublicParams: `{"audience":"receiver"}`,
	}
}

func sendToken(w http.ResponseWriter, token string) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"access_token": token, "token_type": "Bearer", "expires_in": 3600})
}

func TestOAuthRetriesCacheRotationAndPrivacy(t *testing.T) {
	var exchanges, received atomic.Int32
	first, second, third := rand.Text(), rand.Text(), rand.Text()
	endpoint := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, secret, ok := r.BasicAuth()
		if !ok || id != os.Getenv("OVA_TEST_ID") || secret != os.Getenv("OVA_TEST_SECRET") || r.Method != "POST" || r.URL.Path != "/token" || r.FormValue("grant_type") != "client_credentials" || r.FormValue("scope") != "logs.write service" || r.FormValue("audience") != "receiver" || r.Header.Get("X-Receiver") != "" || r.Header.Get("AccountID") != "" || r.Header.Get("Proxy-Authorization") != "" {
			t.Error("incorrectly scoped token request")
			w.WriteHeader(403)
			return
		}
		switch exchanges.Add(1) {
		case 1:
			// An error page can contain reflected secrets. A token endpoint
			// error is never a receiver's permanent HTTP 400 rejection.
			http.Error(w, secret, 400)
		case 2:
			sendToken(w, first)
		case 3:
			sendToken(w, second)
		case 4:
			sendToken(w, third)
		default:
			t.Error("unexpected token exchange")
			w.WriteHeader(400)
		}
	}))
	t.Cleanup(endpoint.Close)
	dst := newReceiver(t)
	receiver := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Receiver") != "test" || r.Header.Get("AccountID") != "91" {
			t.Error("missing receiver headers")
		}
		var expected string
		switch received.Add(1) {
		case 1:
			expected = first
		case 2, 3:
			expected = second
		case 4:
			expected = third
		default:
			t.Error("unexpected receiver attempt")
		}
		if r.Header.Get("Authorization") != "Bearer "+expected {
			t.Error("incorrect OAuth2 access token")
		}
		if expected == first {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		dst.server.Config.Handler.ServeHTTP(w, r)
	}))
	t.Cleanup(receiver.Close)
	c := dst.destination()
	c.URL, c.CAFile = receiver.URL, testCA(t, receiver)
	c.OAuth2 = oauthReference(t, endpoint.URL+"/token")
	c.OAuth2.CAFile = testCA(t, endpoint)
	c.DropInvalid = true
	c.Headers = http.Header{"X-Receiver": {"test"}}
	dir := t.TempDir()
	q := openQueue(t, Config{Dir: dir, Destinations: []Destination{c}})
	for i := range 3 {
		if i == 2 {
			t.Setenv("OVA_TEST_SECRET", rand.Text())
		}
		if err := q.Write(t.Context(), logdata.Tenant{Account: 91}, []logdata.Row{testRow("event", "warehouse")}); err != nil {
			t.Fatal(err)
		}
		drain(t, q)
	}
	if received.Load() != 4 || exchanges.Load() != 4 || len(dst.read()) != 3 {
		t.Fatalf("receiver=%d exchanges=%d rows=%d", received.Load(), exchanges.Load(), len(dst.read()))
	}
	report := metrics.New(false, nil)
	q.appendMetrics(report, false)
	b := string(report.Bytes())
	for _, s := range []string{first, second, third, endpoint.URL, receiver.URL, os.Getenv("OVA_TEST_ID"), os.Getenv("OVA_TEST_SECRET")} {
		if strings.Contains(b, s) {
			t.Fatal("disclosed remote configuration or token")
		}
	}
	for _, metric := range []string{`ovagent_remote_oauth2_failures_total{url="1:secret-url"} 1`, `ovagent_remote_oauth2_requests_total{url="1:secret-url"} 4`, `vlagent_remotewrite_retries_total{url="1:secret-url"} 2`} {
		if !strings.Contains(b, metric) {
			t.Errorf("missing %s", metric)
		}
	}
}

func TestOAuthSharedAcrossWorkers(t *testing.T) {
	var exchanges, received atomic.Int32
	token := rand.Text()
	t.Setenv("OVA_TEST_PARAMS", `{"account":"local"}`)
	auth := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.FormValue("client_id") != os.Getenv("OVA_TEST_ID") || r.FormValue("client_secret") != os.Getenv("OVA_TEST_SECRET") || r.FormValue("account") != "local" || r.Header.Get("Authorization") != "" {
			t.Error("unexpected token parameters")
		}
		exchanges.Add(1)
		sendToken(w, token)
	}))
	defer auth.Close()
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token {
			t.Error("missing bearer token")
		}
		received.Add(1)
	}))
	defer receiver.Close()
	cfg := oauthReference(t, auth.URL)
	cfg.AuthStyle = "params"
	cfg.PublicParams = ""
	cfg.EndpointParams = Secret{Env: "OVA_TEST_PARAMS"}
	d, err := newRemote(Destination{URL: receiver.URL, OAuth2: cfg})
	if err != nil {
		t.Fatal(err)
	}
	defer d.close()
	var group sync.WaitGroup
	for range 16 {
		group.Go(func() {
			if r := d.send(t.Context(), logdata.Tenant{}, nil); r.status != 200 {
				t.Error("send failed")
			}
		})
	}
	group.Wait()
	if exchanges.Load() != 1 || received.Load() != 16 {
		t.Fatal(exchanges.Load(), received.Load())
	}
	old := d.oauth.token
	old.Expiry = time.Now().Add(-time.Second)
	newer, err := d.oauth.access(t.Context())
	if err != nil || newer == old || exchanges.Load() != 2 {
		t.Fatal("expired access token was reused")
	}
	d.oauth.invalidate(t.Context(), old)
	if d.oauth.token != newer {
		t.Fatal("stale rejection invalidated a newer token")
	}
}

func TestOAuthNoRedirectOrSecretDisclosure(t *testing.T) {
	var hits atomic.Int32
	trap := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits.Add(1) }))
	defer trap.Close()
	issuer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", trap.URL)
		w.WriteHeader(http.StatusTemporaryRedirect)
		io.WriteString(w, os.Getenv("OVA_TEST_SECRET"))
	}))
	defer issuer.Close()
	cfg := oauthReference(t, issuer.URL)
	d, err := newRemote(Destination{URL: trap.URL, OAuth2: cfg})
	if err != nil {
		t.Fatal(err)
	}
	defer d.close()
	if _, err := d.oauth.access(t.Context()); err == nil || strings.Contains(err.Error(), os.Getenv("OVA_TEST_SECRET")) {
		t.Fatal("unsafe failed token response")
	}
	if result := d.send(t.Context(), logdata.Tenant{}, nil); result.status != 0 || hits.Load() != 0 {
		t.Fatal("followed redirect or sent without authorization")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := d.oauth.access(ctx); err == nil {
		t.Fatal("ignored cancellation")
	}
}

func TestOAuthInvalidConfiguration(t *testing.T) {
	base := oauthReference(t, "https://issuer.invalid/token")
	for _, change := range []func(*Destination){
		func(c *Destination) { c.OAuth2.ClientID = Secret{} },
		func(c *Destination) { c.OAuth2.TokenURL = "http://issuer.invalid/token" },
		func(c *Destination) { c.OAuth2.TokenURL = "https://issuer.invalid/token?x=y" },
		func(c *Destination) { c.OAuth2.TokenURL = "https://user@issuer.invalid/token" },
		func(c *Destination) { c.URL = "http://receiver.invalid" },
		func(c *Destination) { c.OAuth2.ClientSecret.File = "incompatible" },
		func(c *Destination) { c.Bearer = Secret{Env: "OVA_TEST_SECRET"} },
		func(c *Destination) { c.OAuth2.ClientSecret = Secret{Env: "OVA_TEST_MISSING"} },
		func(c *Destination) { c.OAuth2.AuthStyle = "unknown" },
		func(c *Destination) { c.OAuth2.Scopes = "read;;write" },
		func(c *Destination) { c.OAuth2.Scopes = "read write" },
		func(c *Destination) { c.OAuth2.EndpointParams = Secret{Env: "OVA_TEST_PARAMS"} },
		func(c *Destination) { c.OAuth2.PublicParams = `{"client_secret":"x"}` },
		func(c *Destination) { c.OAuth2.PublicParams = `{"scope":"read"}` },
		func(c *Destination) { c.OAuth2.PublicParams = `{"audience":"a","audience":"b"}` },
		func(c *Destination) { c.OAuth2.PublicParams = `{"audience":1}` },
		func(c *Destination) { c.OAuth2.PublicParams = `{}{}` },
		func(c *Destination) { c.OAuth2.PublicParams = `{"extra":"x"}` },
	} {
		c := Destination{URL: "https://receiver.invalid", OAuth2: base}
		change(&c)
		if _, err := newRemote(c); err == nil {
			t.Error("unsafe OAuth2 configuration accepted")
		}
	}
}
