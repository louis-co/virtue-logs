package main

import (
	"bytes"
	"compress/gzip"
	"crypto/rand"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func parseFailure(t *testing.T, args ...string) error {
	t.Helper()
	var o options
	fs := flag.NewFlagSet("ovagent", flag.ContinueOnError)
	var output bytes.Buffer
	fs.SetOutput(&output)
	o.flags(fs)
	err := o.parse(fs, args)
	if err == nil {
		t.Fatal("invalid options accepted")
	}
	if output.Len() != 0 {
		t.Fatal("unexpected diagnostic from flag parser")
	}
	return err
}

func TestEnvironmentAndSecretReferences(t *testing.T) {
	t.Setenv("OVA_ENV_remoteWrite_url", "http://127.0.0.1:1,http://127.0.0.1:2")
	t.Setenv("OVA_ENV_httpListenAddr", "127.0.0.1:3")
	t.Setenv("OVA_ENV_http_pathPrefix", "/from-env")
	t.Setenv("OVA_ENV_fileCollector_glob", "/synthetic/%{OV_AGENT_NODE}/data.log")
	t.Setenv("OV_AGENT_NODE", "node-a")
	t.Setenv("OVA_ENV_remoteWrite_basicAuth_username", rand.Text())
	t.Setenv("OVA_ENV_remoteWrite_basicAuth_password", rand.Text())
	t.Setenv("OVA_ENV_loggerFormat", "json")
	o := parse(t, "-http.pathPrefix", "/from-cli", "-remoteWrite.url=env:OV_AGENT_URL", "-envflag.enable", "-envflag.prefix=OVA_ENV_", "-secret.flags=http.pathPrefix")
	t.Setenv("OV_AGENT_URL", "http://127.0.0.1:4")
	cfg, inputs, err := o.configuration()
	if err != nil {
		t.Fatal(err)
	}
	if o.http.pathPrefix != "/from-cli" || !slices.Equal(o.http.listeners(), []string{"127.0.0.1:3"}) || len(cfg.Destinations) != 1 || cfg.Destinations[0].URL != "http://127.0.0.1:4" || o.service.logger.Format != "json" {
		t.Fatal("environment precedence")
	}
	if len(inputs) != 1 || inputs[0].Rules[0].Glob != "/synthetic/node-a/data.log" || cfg.Destinations[0].Username.Env != "OVA_ENV_remoteWrite_basicAuth_username" || cfg.Destinations[0].Password.Env != "OVA_ENV_remoteWrite_basicAuth_password" {
		t.Fatal("credential or placeholder expansion failed")
	}
	for _, key := range []string{"http.pathPrefix", "remoteWrite.url", "fileCollector.glob", "remoteWrite.basicAuth.password"} {
		if o.service.flags[key] != "<redacted>" {
			t.Errorf("missing redaction for %s", key)
		}
	}
	if plain := parse(t, "-envflag.prefix=OVA_ENV_"); len(plain.remote) != 0 || plain.http.pathPrefix != "" {
		t.Fatal("inherited settings without opt-in")
	}
	for _, args := range [][]string{
		{"-httpAuth.password=" + rand.Text()},
		{"-httpAuth.username=env:SHARED", "-httpAuth.basicAuth.usernameEnv=OTHER"},
		{"-httpAuth.basicAuth.passwordFile=/missing", "-httpAuth.password=env:OTHER"},
		{"-flagsAuthKey=env:"},
		{"-metricsAuthKey=https://secrets.example.invalid/"},
		{"-httpListenAddr=%{MISSING_OV_AGENT_TEST}", "-envflag.enable"},
		{"-pushmetrics.extraLabel=url=\"reserved\""},
		{"-pushmetrics.extraLabel=source=\"reserved\""},
		{"-pushmetrics.extraLabel=status_code=\"reserved\""},
		{"-httpListenAddr.useProxyProtocol=other"},
		{"-remoteWrite.queues"},
		{"-unknown=" + rand.Text()},
		{"positional"},
	} {
		_ = parseFailure(t, args...)
	}
	value := rand.Text()
	if err := parseFailure(t, "-remoteWrite.queues="+value); strings.Contains(err.Error(), value) {
		t.Fatal("printed invalid flag value")
	}
	for _, args := range [][]string{
		{"-remoteWrite.bearerToken=env:X", "-remoteWrite.bearerTokenFile=/mounted/secret"},
		{"-remoteWrite.oauth2.clientID=env:X", "-remoteWrite.oauth2.clientIDEnv=OTHER"},
		{"-remoteWrite.oauth2.clientSecret=" + rand.Text()},
		{"-remoteWrite.basicAuth.password=https://secrets.example.invalid/"},
	} {
		o := parse(t, append(args, "-remoteWrite.url=http://127.0.0.1:1")...)
		if _, _, err := o.configuration(); err == nil {
			t.Fatal("insecure credential source accepted")
		}
	}
}

func TestBasicEndpointKeysAndDiagnostics(t *testing.T) {
	values := map[string]string{}
	for _, name := range []string{"OVA_TEST_httpAuth_username", "OVA_TEST_httpAuth_password", "OVA_TEST_METRICS", "OVA_TEST_FLAGS", "OVA_TEST_PROFILE", "OVA_TEST_OUT"} {
		values[name] = rand.Text()
		t.Setenv(name, values[name])
	}
	var received atomic.Int32
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+values["OVA_TEST_OUT"] {
			t.Error("missing sender identity")
			w.WriteHeader(401)
			return
		}
		received.Add(1)
		w.WriteHeader(204)
	}))
	defer remote.Close()
	private := t.TempDir()
	o := parse(t, "-httpListenAddr=127.0.0.1:0", "-tmpDataPath="+private, "-envflag.enable", "-envflag.prefix=OVA_TEST_",
		"-remoteWrite.url="+remote.URL, "-remoteWrite.bearerToken=env:OVA_TEST_OUT", "-remoteWrite.showURL",
		"-metricsAuthKey=env:OVA_TEST_METRICS", "-flagsAuthKey=env:OVA_TEST_FLAGS", "-pprofAuthKey=env:OVA_TEST_PROFILE", "-metrics.exposeMetadata",
		"-secret.flags=tmpDataPath,remoteWrite.url", "-http.connTimeout=1ns", "-http.header.disableServerHostname=false")
	a, stop := start(t, o)
	client := &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{DisableCompression: true}}
	defer client.CloseIdleConnections()
	call := func(path, body, key string, auth bool, code int) string {
		t.Helper()
		method := "GET"
		if body != "" {
			method = "POST"
		}
		req, err := http.NewRequest(method, "http://"+a.HTTP+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if auth {
			req.SetBasicAuth(values["OVA_TEST_httpAuth_username"], values["OVA_TEST_httpAuth_password"])
		}
		if key != "" {
			req.Header.Set("X-Auth-Key", values[key])
		}
		req.Header.Set("Accept-Encoding", "gzip")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal("loopback HTTP request failed")
		}
		defer resp.Body.Close()
		if resp.StatusCode != code || !resp.Close || resp.Header.Get("X-Server-Hostname") == "" {
			t.Fatalf("unexpected HTTP response %d, expected %d", resp.StatusCode, code)
		}
		if code == 401 && !strings.HasPrefix(resp.Header.Get("WWW-Authenticate"), "Basic ") {
			t.Fatal("missing Basic challenge")
		}
		var reader io.Reader = resp.Body
		if (path == "/flags" || path == "/metrics") && code == 200 {
			if resp.Header.Get("Content-Encoding") != "gzip" {
				t.Fatal("missing compression")
			}
			gz, err := gzip.NewReader(resp.Body)
			if err != nil {
				t.Fatal(err)
			}
			defer gz.Close()
			reader = gz
		}
		result, err := io.ReadAll(reader)
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range values {
			if bytes.Contains(result, []byte(v)) {
				t.Fatal("credential disclosed")
			}
		}
		return string(result)
	}
	for _, p := range []string{"/health", "/ready", "/-/ready"} {
		call(p, "", "", false, 200)
	}
	call("/ping", "", "", false, 204)
	call("/insert/ready", "", "", false, 401)
	if got := call("/insert/ready", "", "", true, 200); got != `{"status":"ok"}` {
		t.Fatal(got)
	}
	call("/insert/jsonline", `{"_msg":"ingest"}`, "", false, 401)
	call("/insert/jsonline", `{"_msg":"ingest"}`, "", true, 200)
	call("/metrics", "", "", true, 403)
	call("/metrics", "", "OVA_TEST_FLAGS", false, 403)
	call("/metrics?authKey=another", "", "OVA_TEST_METRICS", false, 403)
	call("/debug/pprof/", "", "", true, 403)
	call("/debug/pprof/", "", "OVA_TEST_PROFILE", false, 200)
	call("/debug/pprof/cmdline", "", "OVA_TEST_PROFILE", false, 404)
	call("/debug/pprof/profile?seconds=121", "", "OVA_TEST_PROFILE", false, 400)
	call("/flags", "", "", true, 403)
	flags := call("/flags", "", "OVA_TEST_FLAGS", false, 200)
	if strings.Contains(flags, private) || strings.Contains(flags, remote.URL) || !strings.Contains(flags, `-tmpDataPath="<redacted>"`) {
		t.Fatal("unmasked flags")
	}
	call("/flags?authKey="+values["OVA_TEST_FLAGS"], "", "", false, 200)
	stats := call("/metrics", "", "OVA_TEST_METRICS", false, 200)
	for _, want := range []string{"# TYPE ovagent_insert_active gauge", "# HELP ovagent_ingested_rows_total", `url="1:secret-url"`, "vl_http_requests_total"} {
		if !strings.Contains(stats, want) {
			t.Error("missing", want)
		}
	}
	if strings.Contains(stats, remote.URL) || strings.Contains(stats, private) {
		t.Fatal("private data in metrics")
	}
	t.Setenv("OVA_TEST_METRICS", "")
	call("/metrics", "", "OVA_TEST_METRICS", false, 403)
	stop()
	if received.Load() != 1 {
		t.Fatal("wrong delivery count", received.Load())
	}
}

func TestPushMetricsAndHeadlessCollection(t *testing.T) {
	for _, compressed := range []bool{false, true} {
		t.Run(fmt.Sprint(compressed), func(t *testing.T) {
			auth := "Bearer " + rand.Text()
			t.Setenv("OVA_METRICS_HEADER", auth)
			pushed := make(chan string, 8)
			push := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "POST" || r.Header.Get("Authorization") != auth || !strings.HasPrefix(r.Header.Get("Content-Type"), "text/plain") || (r.Header.Get("Content-Encoding") == "gzip") != compressed {
					t.Error("incorrect push request")
					w.WriteHeader(400)
					return
				}
				var body io.Reader = r.Body
				if compressed {
					gz, err := gzip.NewReader(body)
					if err != nil {
						t.Error("bad gzip")
						return
					}
					defer gz.Close()
					body = gz
				}
				data, err := io.ReadAll(body)
				if err != nil {
					return
				}
				select {
				case pushed <- string(data):
				default:
				}
				w.WriteHeader(204)
			}))
			defer push.Close()
			t.Setenv("OVA_PUSH_URL", push.URL)
			var receiverCalls atomic.Int32
			receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { receiverCalls.Add(1); w.WriteHeader(204) }))
			defer receiver.Close()
			dir := t.TempDir()
			file := dir + "/input.log"
			if err := os.WriteFile(file, []byte("synthetic message\n"), 0600); err != nil {
				t.Fatal(err)
			}
			args := []string{"-httpListenAddr=", "-tmpDataPath=" + dir, "-remoteWrite.url=" + receiver.URL + "/private?test=redact",
				"-remoteWrite.showURL", "-fileCollector.glob=" + file, "-fileCollector.pollInterval=10ms", "-metrics.exposeMetadata",
				"-pushmetrics.url=env:OVA_PUSH_URL", "-pushmetrics.interval=30ms", "-pushmetrics.header=Authorization:env:OVA_METRICS_HEADER",
				`-pushmetrics.extraLabel=instance="lab",zone="loopback"`}
			if !compressed {
				args = append(args, "-pushmetrics.disableCompression")
			}
			a, stop := start(t, parse(t, args...))
			if a.HTTP != "" || len(a.Listeners) != 0 {
				t.Fatal("HTTP listener should be disabled")
			}
			if parse(t, "-healthcheck", "-httpListenAddr=").run(t.Context(), nil) == nil {
				t.Fatal("disabled health listener reported success")
			}
			deadline := time.After(4 * time.Second)
			for {
				select {
				case report := <-pushed:
					if strings.Contains(report, auth) || strings.Contains(report, "/private") || strings.Contains(report, "test=redact") || strings.Contains(report, push.URL) {
						t.Fatal("sensitive URL or header in report")
					}
					if strings.Contains(report, `open_vlogs_push_requests_total{node="0",instance="lab",zone="loopback"} 0`) || receiverCalls.Load() == 0 {
						continue
					}
					for _, want := range []string{`url="1:` + receiver.URL + `"`, `instance="lab",zone="loopback"`, "# TYPE vlagent_remotewrite_rows_sent_total counter", "ovagent_collector_rows_total", "open_vlogs_push_requests_total"} {
						if !strings.Contains(report, want) {
							t.Error("missing metric", want)
						}
					}
					stop()
					return
				case <-deadline:
					t.Fatal("push or file forwarding timed out")
				}
			}
		})
	}
}
