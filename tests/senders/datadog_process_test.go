package senders

import (
	"bytes"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Run only on an isolated test host without pre-existing agent configuration.
// A temporary home and a single synthetic file are used. No hosted account.
func TestReleasedDatadogAgent(t *testing.T) {
	agent, bin := os.Getenv("OPEN_VLOGS_TEST_DATADOG_AGENT"), os.Getenv("OPEN_VLOGS_TEST_SERVER")
	if agent == "" || bin == "" {
		t.Skip("set OPEN_VLOGS_TEST_DATADOG_AGENT and OPEN_VLOGS_TEST_SERVER on an isolated test host")
	}
	origin, _ := server(t, bin)
	relayBin := os.Getenv("OPEN_VLOGS_TEST_OVAGENT")
	cases := []string{"server", "server-retry"}
	if relayBin != "" {
		cases = append(cases, "relay", "relay-retry")
	}
	for i, name := range cases {
		t.Run(name, func(t *testing.T) {
			retry := strings.HasSuffix(name, "-retry")
			project := strconv.Itoa(51 + i)
			marker := strings.Repeat("0", 32)
			obs := &relay{target: origin, path: "/api/v2/logs", pin: project, retry: retry}
			if strings.HasPrefix(name, "relay") {
				obs.target = relayAgent(t, relayBin, origin, []string{"-datadog.streamFields=service", "-httpAuth.bearerTokenEnv=OV_TEST_DD"}, "OV_TEST_DD="+marker)
			}
			gateway := httptest.NewServer(obs)
			defer gateway.Close()
			dir := t.TempDir()
			conf := filepath.Join(dir, "conf.d", "synthetic.d")
			for _, p := range []string{conf, filepath.Join(dir, "run")} {
				if err := os.MkdirAll(p, 0700); err != nil {
					t.Fatal(err)
				}
			}
			port := func() string { return strings.TrimPrefix(freeLoopback(t), "127.0.0.1:") }
			values := strings.NewReplacer("@DIR@", dir, "@ENDPOINT@", strings.TrimPrefix(gateway.URL, "http://"), "@CMD_PORT@", port(), "@EXPVAR_PORT@", port())
			write(t, dir, "datadog.yaml", values.Replace(read(t, "datadog.yaml")))
			messages := []string{"checkout order-1", "checkout order-2 ✓", "checkout order-3", "checkout order-4"}
			file := write(t, dir, "checkout.log", strings.Join(messages, "\n")+"\n")
			write(t, conf, "conf.yaml", strings.ReplaceAll(read(t, "datadog-logs.yaml"), "@LOG@", file))
			client := start(t, dir, agent, []string{"run", "-n", "-c", dir, "--sysprobecfgpath", dir},
				"DD_API_KEY="+marker, "DD_HOSTNAME=synthetic-checkout")
			t.Cleanup(func() {
				if t.Failed() {
					t.Log(client.log(), obs.summary())
				}
			})
			for until := time.Now().Add(33 * time.Second); time.Now().Before(until); {
				client.check(t)
				if len(rows(t, origin, project)) >= len(messages) {
					break
				}
				time.Sleep(200 * time.Millisecond)
			}
			client.stop()
			t.Log(obs.summary())
			logs := rows(t, origin, project)
			if len(logs) != len(messages) || len(rows(t, origin, "")) != 0 {
				t.Fatalf("expected 4 isolated events, got %d", len(logs))
			}
			var got []string
			for _, r := range logs {
				ts, err := time.Parse(time.RFC3339Nano, r["_time"])
				if err != nil || time.Since(ts).Abs() > time.Minute || r["_stream"] != `{service="checkout"}` || r["ddsource"] != "synthetic" || r["hostname"] != "synthetic-checkout" || r["env"] != "isolated" || r["release"] != "7" {
					t.Fatalf("unexpected Datadog mapping %v", r)
				}
				got = append(got, r["_msg"])
			}
			slices.Sort(got)
			if !slices.Equal(got, messages) {
				t.Fatal(got)
			}
			obs.mu.Lock()
			defer obs.mu.Unlock()
			var rejected []byte
			count, probes := 0, 0
			for _, x := range obs.history {
				if x.path != obs.path {
					t.Errorf("unexpected agent path %s", x.path)
					continue
				}
				if x.status == 503 {
					if string(x.data) == "{}" || len(x.data) == 0 {
						t.Fatal("rejected connectivity probe instead of data")
					}
					rejected = x.data
					continue
				}
				if x.status != 202 || x.method != "POST" || x.headers.Get("DD-API-KEY") != marker {
					t.Errorf("unexpected response to %s %s: %d", x.method, x.path, x.status)
				}
				if string(x.data) == "{}" {
					if x.accepted != 0 {
						t.Error("probe persisted a row")
					}
					probes++
					continue
				}
				if x.encoding != "zstd" || x.media != "application/json" || x.accepted < 1 {
					t.Error("unexpected payload", x.encoding, x.media, x.accepted)
				}
				if rejected != nil && bytes.Equal(x.data, rejected) {
					rejected = nil
				}
				count += x.accepted
			}
			if probes == 0 || count != len(messages) || obs.rejected != retry || rejected != nil {
				t.Fatalf("probes=%d accepted=%d retry=%v pending=%v", probes, count, obs.rejected, rejected != nil)
			}
		})
	}
}
