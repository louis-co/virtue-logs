package senders

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
)

const (
	lambdaID         = "00000000-0000-4000-8000-000000000001"
	lambdaRequest    = "00000000-0000-4000-8000-000000000002"
	lambdaARN        = "arn:aws:lambda:us-east-1:000000000000:function:checkout"
	lambdaRuntimeARN = "arn:aws:lambda:us-east-1::runtime:synthetic"
)

// Run one on-demand invocation. Reject unrecognized subscriptions instead of
// resolving or forwarding to an extension-supplied callback URL.
func lambdaRuntime(t *testing.T, invoked, shutdown chan struct{}) string {
	t.Helper()
	const id = "Lambda-Extension-Identifier"
	var mu sync.Mutex
	step := 0
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		fail := func() {
			t.Errorf("unexpected Lambda request at step %d: %s %s", step, r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
		if step > 0 && r.Header.Get(id) != lambdaID {
			fail()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.Method + " " + r.URL.Path {
		case "POST /2020-01-01/extension/register":
			var reg struct{ Events []string }
			if step != 0 || r.Header.Get("Lambda-Extension-Name") != "datadog-agent" ||
				r.Header.Get("Lambda-Extension-Accept-Feature") != "accountId" ||
				json.NewDecoder(r.Body).Decode(&reg) != nil ||
				!slices.Contains(reg.Events, "INVOKE") || !slices.Contains(reg.Events, "SHUTDOWN") {
				fail()
				return
			}
			w.Header().Set(id, lambdaID)
			fmt.Fprint(w, `{"functionName":"checkout","functionVersion":"$LATEST","handler":"index.handler","accountId":"000000000000"}`)
		case "PUT /2022-07-01/telemetry":
			var sub struct {
				SchemaVersion string
				Types         []string
				Destination   struct{ Protocol, URI string }
			}
			if step != 1 || json.NewDecoder(r.Body).Decode(&sub) != nil ||
				sub.SchemaVersion != "2022-12-13" || sub.Destination.Protocol != "HTTP" ||
				sub.Destination.URI != "http://sandbox:8999/" ||
				!slices.Contains(sub.Types, "function") || !slices.Contains(sub.Types, "platform") {
				t.Logf("subscription: %+v", sub)
				fail()
				return
			}
			fmt.Fprint(w, "{}")
		case "GET /2020-01-01/extension/event/next":
			switch step {
			case 2:
				fmt.Fprintf(w, `{"eventType":"INVOKE","deadlineMs":%d,"requestId":%q,"invokedFunctionArn":%q,"tracing":{"type":"X-Amzn-Trace-Id","value":"Root=1-0;Parent=0;Sampled=0"}}`,
					time.Now().Add(15*time.Second).UnixMilli(), lambdaRequest, lambdaARN)
				defer close(invoked)
			case 3:
				select {
				case <-shutdown:
					fmt.Fprintf(w, `{"eventType":"SHUTDOWN","shutdownReason":"spindown","deadlineMs":%d}`, time.Now().Add(2*time.Second).UnixMilli())
				case <-r.Context().Done():
					return
				case <-t.Context().Done():
					return
				}
			default:
				fail()
				return
			}
		default:
			fail()
			return
		}
		step++
	}))
	t.Cleanup(func() {
		api.Close()
		if step != 4 {
			t.Errorf("incomplete Lambda lifecycle: %d/4 requests", step)
		}
	})
	return api.Listener.Addr().String()
}

func lambdaTelemetry(t *testing.T, at time.Time) {
	t.Helper()
	event := func(ms int, kind string, record any) map[string]any {
		return map[string]any{"time": at.Add(time.Duration(ms) * time.Millisecond), "type": kind, "record": record}
	}
	batch, err := json.Marshal([]any{
		event(0, "platform.initStart", map[string]string{"initializationType": "on-demand", "phase": "init", "runtimeVersion": "python:3.13", "runtimeVersionArn": lambdaRuntimeARN}),
		event(10, "platform.start", map[string]string{"requestId": lambdaRequest, "version": "$LATEST"}),
		event(20, "function", "checkout ✓"),
		event(30, "function", map[string]string{"level": "WARN", "message": "low inventory", "ddtags": "aisle:7"}),
		event(40, "platform.runtimeDone", map[string]any{"requestId": lambdaRequest, "status": "success", "metrics": map[string]int{"durationMs": 30, "producedBytes": 16}}),
	})
	if err != nil {
		t.Fatal(err)
	}
	// A successful registration can slightly precede the telemetry listener.
	// Only retry a failed dial, never a potentially accepted POST.
	for until := time.Now().Add(3 * time.Second); ; {
		resp, err := local.Post("http://127.0.0.1:8999/", "application/json", bytes.NewReader(batch))
		if err != nil {
			if errors.Is(err, syscall.ECONNREFUSED) && time.Now().Before(until) {
				time.Sleep(30 * time.Millisecond)
				continue
			}
			t.Fatal(err)
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, 512))
		resp.Body.Close()
		if err != nil || resp.StatusCode != 200 || string(body) != "OK" {
			t.Fatalf("telemetry rejected: %s %q %v", resp.Status, body, err)
		}
		return
	}
}

func TestReleasedDatadogLambda(t *testing.T) {
	ext, bin := os.Getenv("OPEN_VLOGS_TEST_DATADOG_LAMBDA"), os.Getenv("OPEN_VLOGS_TEST_SERVER")
	if ext == "" || bin == "" {
		t.Skip("set OPEN_VLOGS_TEST_DATADOG_LAMBDA and OPEN_VLOGS_TEST_SERVER in a loopback-only Linux guest")
	}
	if runtime.GOOS != "linux" {
		t.Fatal("run only in a disposable Linux guest")
	}
	// The released extension binds wildcard listeners on fixed ports.
	ifaces, err := net.Interfaces()
	if err != nil {
		t.Fatal(err)
	}
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp != 0 && iface.Flags&net.FlagLoopback == 0 {
			t.Fatalf("requires loopback isolation, found active interface %s", iface.Name)
		}
	}

	origin, _ := server(t, bin)
	relayBin := os.Getenv("OPEN_VLOGS_TEST_OVAGENT")
	cases := []string{"server", "server-retry"}
	if relayBin != "" {
		cases = append(cases, "relay", "relay-retry")
	}
	for i, name := range cases {
		t.Run(name, func(t *testing.T) {
			// The extension's config parser coerces digits-only values to numbers.
			dir, marker := t.TempDir(), strings.Repeat("a", 32)
			project := strconv.Itoa(55 + i)
			obs := &relay{target: origin, path: "/api/v2/logs", pin: project, retry: strings.HasSuffix(name, "-retry")}
			if strings.HasPrefix(name, "relay") {
				obs.target = relayAgent(t, relayBin, origin, []string{"-datadog.streamFields=service", "-httpAuth.bearerTokenEnv=OV_TEST_DD"}, "OV_TEST_DD="+marker)
				probe, err := local.Post(obs.target+obs.path, "application/json", strings.NewReader("{}"))
				if err != nil {
					t.Fatal(err)
				}
				probe.Body.Close()
				if probe.StatusCode != http.StatusUnauthorized {
					t.Fatalf("unauthenticated relay probe returned %s", probe.Status)
				}
			}
			gateway := httptest.NewServer(obs)
			t.Cleanup(gateway.Close)
			// Discard non-log signals locally. Never send them to the receiver.
			sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusAccepted)
			}))
			t.Cleanup(sink.Close)
			invoked, shutdown := make(chan struct{}), make(chan struct{})
			api := lambdaRuntime(t, invoked, shutdown)
			client := start(t, dir, ext, nil,
				"AWS_LAMBDA_RUNTIME_API="+api, "LAMBDA_TASK_ROOT="+dir,
				"AWS_REGION=us-east-1", "AWS_DEFAULT_REGION=us-east-1",
				"AWS_LAMBDA_FUNCTION_NAME=checkout", "AWS_LAMBDA_FUNCTION_VERSION=$LATEST",
				"AWS_LAMBDA_FUNCTION_MEMORY_SIZE=512", "DD_API_KEY="+marker,
				"DD_SERVICE=checkout", "DD_ENV=isolated", "DD_HTTP_PROTOCOL=http1",
				"DD_SERVERLESS_FLUSH_STRATEGY=end", "DD_SERVERLESS_LOGS_ENABLED=true",
				"DD_LOGS_CONFIG_LOGS_DD_URL="+gateway.URL, "DD_LOGS_CONFIG_USE_COMPRESSION=true",
				"DD_PROXY_HTTPS=http://127.0.0.1:1", "DD_SITE=localhost",
				"DD_DD_URL="+sink.URL, "DD_URL="+sink.URL, "DD_APM_DD_URL="+sink.URL,
				"DD_OTLP_CONFIG_METRICS_DD_URL="+sink.URL)
			t.Cleanup(func() {
				t.Log(obs.summary())
				if t.Failed() {
					t.Log(client.log())
				}
			})
			select {
			case <-invoked:
			case <-client.done:
				t.Fatal("extension exited before invocation")
			case <-time.After(12 * time.Second):
				t.Fatal("extension did not register, subscribe and poll")
			}
			at := time.Now().UTC().Add(-5 * time.Second).Truncate(time.Millisecond)
			lambdaTelemetry(t, at)
			// Require end-of-invocation delivery before allowing final shutdown flush.
			for until := time.Now().Add(10 * time.Second); len(rows(t, origin, project)) < 5; {
				client.check(t)
				if time.Now().After(until) {
					t.Fatal("missing Lambda logs before SHUTDOWN")
				}
				time.Sleep(50 * time.Millisecond)
			}
			close(shutdown)
			select {
			case <-client.done:
				if !client.cmd.ProcessState.Success() {
					t.Fatal(client.cmd.ProcessState)
				}
			case <-time.After(8 * time.Second):
				t.Fatal("extension did not exit on SHUTDOWN")
			}
			checkLambda(t, obs, marker, at, rows(t, origin, project))
			if len(rows(t, origin, "")) != 0 {
				t.Fatal("rows escaped to the default tenant")
			}
		})
	}
}

func checkLambda(t *testing.T, obs *relay, marker string, at time.Time, stored []map[string]string) {
	t.Helper()
	z, err := zstd.NewReader(nil, zstd.WithDecoderMaxMemory(8<<20))
	if err != nil {
		t.Fatal(err)
	}
	defer z.Close()
	obs.mu.Lock()
	defer obs.mu.Unlock()
	var pending []byte
	wire := map[string]int64{}
	for _, x := range obs.history {
		if x.path != obs.path || x.method != "POST" || x.media != "application/json" || x.encoding != "zstd" ||
			x.headers.Get("DD-API-KEY") != marker || x.headers.Get("DD-Protocol") != "agent-json" {
			t.Fatal("unexpected Lambda log request")
		}
		if x.status == 503 {
			pending = x.data
			continue
		}
		if bytes.Equal(pending, x.data) {
			pending = nil
		}
		body, err := z.DecodeAll(x.data, nil)
		if err != nil {
			t.Fatal(err)
		}
		var records []struct {
			Message struct {
				Message   string
				Timestamp int64
				Lambda    struct {
					RequestID string `json:"request_id"`
				}
			}
		}
		if x.status != 202 || json.Unmarshal(body, &records) != nil || len(records) != x.accepted || x.accepted == 0 {
			t.Fatalf("unexpected Lambda acknowledgment or batch: %d accepted=%d", x.status, x.accepted)
		}
		for _, record := range records {
			m := record.Message
			if m.Lambda.RequestID != lambdaRequest || m.Timestamp == 0 || wire[m.Message] != 0 {
				t.Fatalf("duplicate or malformed Lambda log: %+v", m)
			}
			wire[m.Message] = m.Timestamp
		}
	}
	if obs.rejected != obs.retry || pending != nil || len(wire) != 5 || len(stored) != 5 {
		t.Fatalf("retry=%v pending=%v wire=%d stored=%d", obs.rejected, pending != nil, len(wire), len(stored))
	}
	expected := []string{
		"INIT_START Runtime Version: python:3.13 Runtime Version ARN: " + lambdaRuntimeARN,
		"START RequestId: " + lambdaRequest + " Version: $LATEST",
		"checkout ✓", "low inventory", "END RequestId: " + lambdaRequest,
	}
	for _, row := range stored {
		msg := row["_msg"]
		ts, err := time.Parse(time.RFC3339Nano, row["_time"])
		if err != nil || ts.UnixMilli() != wire[msg] || row["request_id"] != lambdaRequest ||
			row["arn"] != lambdaARN || row["hostname"] != lambdaARN || row["ddsource"] != "lambda" ||
			row["env"] != "isolated" || row["_stream"] != `{service="checkout"}` {
			t.Fatalf("unexpected Lambda mapping: %v", row)
		}
		delete(wire, msg)
		status := "info"
		if row["aisle"] == "7" {
			var record struct{ Message, Level string }
			if json.Unmarshal([]byte(msg), &record) != nil || record.Level != "WARN" || record.Message != "low inventory" {
				t.Fatalf("unexpected structured function log: %v", row)
			}
			msg, status = record.Message, "warn"
		}
		i := slices.Index(expected, msg)
		if i < 0 || row["status"] != status || !ts.Equal(at.Add(time.Duration(i)*10*time.Millisecond)) {
			t.Fatalf("incorrect Lambda event, status or timestamp: %v", row)
		}
	}
}
