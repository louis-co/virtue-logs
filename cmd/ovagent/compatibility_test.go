package main

import (
	"bytes"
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

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

func TestOAuthFlagsAndCustomJSONReceiver(t *testing.T) {
	var tokens, authorized, other atomic.Int32
	id, secret, token := rand.Text(), rand.Text(), rand.Text()
	t.Setenv("OVA_CLI_CLIENT", id)
	t.Setenv("OVA_CLI_SECRET", secret)
	issuer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, pw, ok := r.BasicAuth()
		if !ok || user != id || pw != secret || r.FormValue("grant_type") != "client_credentials" || r.FormValue("scope") != "read send" || r.FormValue("audience") != "local" || r.FormValue("resource") != "logs" {
			t.Error("unexpected OAuth request")
		}
		tokens.Add(1)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"access_token": token, "expires_in": 300})
	}))
	defer issuer.Close()
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token || r.URL.Path != "/insert/jsonline" {
			t.Error("missing receiver credentials")
		}
		authorized.Add(1)
		w.WriteHeader(204)
	}))
	defer a.Close()
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" || r.URL.Path != "/" || r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Content-Encoding") != "zstd" {
			t.Error("unexpected custom destination request")
		}
		other.Add(1)
		w.WriteHeader(204)
	}))
	defer b.Close()
	o := parse(t, "-httpListenAddr=127.0.0.1:0", "-tmpDataPath="+t.TempDir(), "-remoteWrite.url="+a.URL+","+b.URL,
		"-remoteWrite.oauth2.clientIDEnv=OVA_CLI_CLIENT", "-remoteWrite.oauth2.clientSecretEnv=OVA_CLI_SECRET",
		"-remoteWrite.oauth2.scopes=read;send", "-remoteWrite.oauth2.tokenUrl="+issuer.URL,
		`-remoteWrite.oauth2.endpointParams={"audience":"local","resource":"logs"}`,
		"-remoteWrite.keepPath=,true", "-remoteWrite.headers=,Content-Type: application/json",
		"-remoteWrite.queues=2", "-remoteWrite.flushInterval=1m", "-remoteWrite.tlsHandshakeTimeout=3s,5s")
	addr, stop := start(t, o)
	for range 3 {
		request(t, addr, "/insert/jsonline", "", "", `{"_msg":"synthetic"}`, 200)
	}
	stop()
	if authorized.Load() != 1 || other.Load() != 1 || tokens.Load() != 1 {
		t.Fatal(authorized.Load(), other.Load(), tokens.Load())
	}
}

func TestSourceDefaultsAndScopedCredentials(t *testing.T) {
	messages := map[string]logdata.Row{}
	tenants := map[string]string{}
	var mu sync.Mutex
	s := ingest.Server{Write: func(ctx context.Context, id logdata.Tenant, rows []logdata.Row) error {
		mu.Lock()
		defer mu.Unlock()
		for _, row := range rows {
			messages[row.Fields["_msg"]] = row
			tenants[row.Fields["_msg"]] = id.String()
		}
		return nil
	}}
	mux := http.NewServeMux()
	s.RegisterJSON(mux)
	dst := httptest.NewServer(mux)
	defer dst.Close()
	auth := rand.Text()
	t.Setenv("OVA_CLI_WRITE", auth)
	o := parse(t, "-httpListenAddr=127.0.0.1:0", "-tmpDataPath="+t.TempDir(), "-remoteWrite.url="+dst.URL,
		"-http.pathPrefix=/logs/", "-http.header.frameOptions=DENY", "-http.disableKeepAlive",
		"-httpAuth.bearerTokenEnv=OVA_CLI_WRITE", "-maxConcurrentInserts=3", "-insert.maxQueueDuration=3s",
		"-datadog.streamFields=service", "-datadog.ignoreFields=private*", "-datadog.maxRequestSize=256",
		"-splunk.tenantID=13:9", "-splunk.streamFields=zone", "-splunk.ignoreFields=private*", "-splunk.preserveJSONKeys=event.raw",
		"-splunk.timeField=at", "-splunk.msgField=event.details", "-splunk.maxRequestSize=1KiB",
		"-opentelemetry.maxRequestSize=1KiB", "-loki.maxRequestSize=1KiB")
	addr, stop := start(t, o)
	probe := parse(t, "-healthcheck", "-httpListenAddr="+addr.HTTP, "-http.pathPrefix=/logs")
	if err := probe.run(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	request(t, addr, "/ready", "", "", "", 404)
	call := func(path, body, scheme string, status int) {
		t.Helper()
		method := "POST"
		if body == "" {
			method = "GET"
		}
		req, err := http.NewRequest(method, "http://"+addr.HTTP+"/logs"+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		switch scheme {
		case "dd", "ambiguous", "duplicate":
			req.Header.Add("DD-API-KEY", auth)
			if scheme == "ambiguous" {
				req.Header.Add("Authorization", "Bearer "+auth)
			}
			if scheme == "duplicate" {
				req.Header.Add("DD-API-KEY", auth)
			}
		case "hec":
			req.Header.Set("Authorization", "Splunk "+auth)
		}
		resp, err := (&http.Client{Timeout: 3 * time.Second}).Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		io.Copy(io.Discard, resp.Body)
		if resp.StatusCode != status || resp.Header.Get("X-Frame-Options") != "DENY" {
			t.Errorf("%s got %d want %d", path, resp.StatusCode, status)
		}
	}
	call("/api/v1/validate", "", "dd", 200)
	call("/api/v1/validate", "", "duplicate", 401)
	call("/api/v1/validate", "", "ambiguous", 401)
	call("/metrics", "", "dd", 401)
	call("/metrics", "", "hec", 401)
	call("/insert/jsonline", "{}", "hec", 401)
	call("/services/collector/event", "{}", "dd", 401)
	call("/insert/datadog/api/v2/logs", `[{"service":"edge","message":"dog","private.user":"ignore"}]`, "dd", 202)
	call("/api/v2/logs", `[{"message":"`+strings.Repeat("x", 512)+`"}]`, "dd", 400)
	call("/insert/splunk/services/collector/event", `{"event":{"details":"splunk","raw":{"id":"z"}},"zone":"north","at":1798200001,"private.user":"ignore"}`, "hec", 200)
	stats := request(t, addr, "/logs/metrics", auth, "", "", 200)
	if !strings.Contains(stats, "ovagent_insert_capacity 3\n") {
		t.Error("insert admission metrics unavailable")
	}
	stop()
	mu.Lock()
	defer mu.Unlock()
	dd, hec := messages["dog"].Fields, messages["splunk"].Fields
	if len(messages) != 2 || dd["_stream"] != `{service="edge"}` || dd["private.user"] != "" || hec["_stream"] != `{zone="north"}` || hec["event.raw"] != `{"id":"z"}` || hec["private.user"] != "" || tenants["splunk"] != "13:9" || messages["splunk"].Time != 1798200001e9 {
		t.Fatal(messages, tenants)
	}
}

func TestDisableInsertKeepsFilesAndProbes(t *testing.T) {
	dir := t.TempDir()
	f := filepath.Join(dir, "example.log")
	if err := os.WriteFile(f, []byte("synthetic\n"), 0600); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-done:
			t.Error("unexpected extra packet")
		default:
			close(done)
		}
		w.WriteHeader(204)
	}))
	defer s.Close()
	o := parse(t, "-httpListenAddr=127.0.0.1:0", "-tmpDataPath="+dir, "-remoteWrite.url="+s.URL, "-insert.disable", "-fileCollector.glob="+f, "-syslog.listenAddr.udp=127.0.0.1:0")
	addr, stop := start(t, o)
	if len(addr.Syslog) > 0 || addr.GRPC != "" {
		t.Fatal("opened disabled listeners")
	}
	request(t, addr, "/ready", "", "", "", 200)
	for _, path := range []string{"/insert/jsonline", "/insert/native", "/api/v2/logs", "/insert/opentelemetry/v1/logs", "/insert/journald/upload"} {
		request(t, addr, path, "", "", "{}", 404)
	}
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("no file delivery")
	}
	stop()
}

func TestSecureHealthPrefix(t *testing.T) {
	s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/logs/ready" {
			w.WriteHeader(404)
		}
	}))
	defer s.Close()
	ca := filepath.Join(t.TempDir(), "local-ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	o := parse(t, "-healthcheck", "-tls", "-healthcheck.caFile="+ca, "-http.pathPrefix=/logs/", "-httpListenAddr="+s.Listener.Addr().String())
	if err := o.run(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"-mtls", "-http.header.hsts=value", "-http.pathPrefix=bad", "-http.pathPrefix=/../bad", "-http.idleConnTimeout=-1m", "-maxConcurrentInserts=-1", "-remoteWrite.queues=0", "-remoteWrite.keepPath=invalid", "-insert.maxQueueDuration=-1m"} {
		if _, _, err := parse(t, "-remoteWrite.url=http://127.0.0.1", bad).configuration(); err == nil {
			t.Error("accepted", bad)
		}
	}
}

func TestVictoriaInsertDisabledAndBounded(t *testing.T) {
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected forwarding") }))
	defer receiver.Close()
	for opt, want := range map[string]int{"-insert.disable": 404, "-internalinsert.disable": 404, "-internalinsert.maxRequestSize=16": 400} {
		token := rand.Text()
		t.Setenv("OV_TEST_INTERNAL", token)
		o := parse(t, "-httpListenAddr=127.0.0.1:0", "-tmpDataPath="+t.TempDir(), "-remoteWrite.url="+receiver.URL,
			"-httpAuth.bearerTokenEnv=OV_TEST_INTERNAL", opt)
		addr, stop := start(t, o)
		for _, endpoint := range []string{"/internal/insert", "/internal/rpc/insert"} {
			uri := "http://" + addr.HTTP + endpoint + "?version=v1"
			body, err := ingest.AppendNativeV1(nil, logdata.Tenant{Account: 55}, logdata.Row{Time: 1, Fields: map[string]string{"_msg": "test", "_stream": "{}"}})
			if err != nil {
				t.Fatal(err)
			}
			for credential, code := range map[string]int{"": 401, token: want} {
				r, err := http.NewRequestWithContext(t.Context(), "POST", uri, bytes.NewReader(body))
				if err != nil {
					t.Fatal(err)
				}
				r.Header.Set("Content-Type", "application/octet-stream")
				if credential != "" {
					r.Header.Set("Authorization", "Bearer "+credential)
				}
				res, err := http.DefaultClient.Do(r)
				if err != nil {
					t.Fatal(err)
				}
				// Finish each error response before the next request. Otherwise
				// the transport can race a new dial against connection reuse,
				// leaving an unused connection pending at server shutdown.
				_, err = io.Copy(io.Discard, res.Body)
				res.Body.Close()
				if err != nil {
					t.Fatal(err)
				}
				if res.StatusCode != code {
					t.Errorf("%s %s returned %d expected %d", opt, endpoint, res.StatusCode, code)
				}
			}
		}
		stop()
	}
}
