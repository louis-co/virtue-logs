package main

import (
	"context"
	"crypto/rand"
	"flag"
	"fmt"
	"io"
	"maps"
	"net"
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
	logsgrpc "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	logs "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func parse(t *testing.T, args ...string) *options {
	t.Helper()
	o := &options{}
	fs := flag.NewFlagSet("ovagent", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	o.flags(fs)
	if err := o.parse(fs, args); err != nil {
		t.Fatal(err)
	}
	return o
}
func start(t *testing.T, o *options) (addresses, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	ready := make(chan addresses, 1)
	go func() { done <- o.run(ctx, func(a addresses) { ready <- a }) }()
	stop := sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("agent: %v", err)
			}
		case <-time.After(6 * time.Second):
			t.Error("shutdown timed out")
		}
	})
	select {
	case addr := <-ready:
		t.Cleanup(stop)
		return addr, stop
	case err := <-done:
		cancel()
		t.Fatal(err)
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("agent not ready")
	}
	return addresses{}, nil
}

func request(t *testing.T, a addresses, path, token, ct, body string, expected int) string {
	t.Helper()
	method := "POST"
	if body == "" {
		method = "GET"
	}
	req, err := http.NewRequest(method, "http://"+a.HTTP+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	req.Header.Set("Content-Type", ct)
	req.Header.Set("AccountID", "81")
	req.Header.Set("ProjectID", "2")
	res, err := (&http.Client{Timeout: 3 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != expected {
		t.Fatalf("%s: HTTP %d, want %d, body %s", path, res.StatusCode, expected, data)
	}
	return string(data)
}

func TestRelayInputsAndGracefulShutdown(t *testing.T) {
	var mu sync.Mutex
	received := map[string]string{}
	receiver := ingest.Server{Write: func(_ context.Context, tenant logdata.Tenant, rows []logdata.Row) error {
		mu.Lock()
		defer mu.Unlock()
		for _, row := range rows {
			received[row.Fields["_msg"]] = tenant.String()
		}
		return nil
	}}
	mux := http.NewServeMux()
	receiver.RegisterJSON(mux)
	input, output := rand.Text(), rand.Text()
	t.Setenv("OVAGENT_TEST_IN", input)
	t.Setenv("OVAGENT_TEST_OUT", output)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+output {
			t.Error("wrong outgoing authorization")
		}
		if r.Header.Get("Content-Encoding") != "zstd" {
			t.Error("expected zstd")
		}
		mux.ServeHTTP(w, r)
	}))
	defer target.Close()
	dir := t.TempDir()
	logPath := filepath.Join(dir, "app.log")
	if err := os.WriteFile(logPath, []byte("from file\n"), 0600); err != nil {
		t.Fatal(err)
	}
	o := parse(t, "-httpListenAddr=127.0.0.1:0", "-otlp.grpcListenAddr=127.0.0.1:0", "-syslog.listenAddr.tcp=127.0.0.1:0",
		"-syslog.tenantID.tcp=3:4", "-tmpDataPath="+dir, "-remoteWrite.url="+target.URL,
		"-remoteWrite.format=jsonline", "-fileCollector.glob="+logPath, "-fileCollector.tenantID=5:6",
		"-httpAuth.bearerTokenEnv=OVAGENT_TEST_IN", "-remoteWrite.bearerTokenEnv=OVAGENT_TEST_OUT")
	a, stop := start(t, o)
	request(t, a, "/health", "", "", "", 200)
	request(t, a, "/ready", "", "", "", 200)
	request(t, a, "/metrics", "", "", "", 401)
	request(t, a, "/insert/jsonline", "", "", "{}", 401)
	request(t, a, "/insert/jsonline", input, "application/x-ndjson", "{\"_msg\":\"from HTTP\"}\n", 200)
	request(t, a, "/insert/journald/upload", input, "application/vnd.fdo.journal", "MESSAGE=from journal\n_HOSTNAME=test\n\n", 200)
	for _, route := range []string{"native", "multitenant/native"} {
		row := logdata.Row{Time: time.Now().UnixNano(), Fields: map[string]string{"_msg": "from " + route}}
		body, err := ingest.AppendNativeV1(nil, logdata.Tenant{Account: 12, Project: 34}, row)
		if err != nil {
			t.Fatal(err)
		}
		request(t, a, "/insert/"+route+"?version=v1", input, "application/octet-stream", string(body), 200)
	}
	if len(a.Syslog) != 1 {
		t.Fatal(a)
	}
	conn, err := net.DialTimeout("tcp", a.Syslog[0].String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = fmt.Fprintln(conn, "<13>1 - edge app 42 E - from syslog"); err != nil {
		t.Fatal(err)
	}
	conn.Close()
	rpc, err := grpc.NewClient(a.GRPC, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer rpc.Close()
	client := logsgrpc.NewLogsServiceClient(rpc)
	req := &logsgrpc.ExportLogsServiceRequest{ResourceLogs: []*logs.ResourceLogs{{ScopeLogs: []*logs.ScopeLogs{{LogRecords: []*logs.LogRecord{{Body: &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: "from grpc"}}}}}}}}}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	if _, err = client.Export(ctx, req); status.Code(err) != codes.Unauthenticated {
		t.Errorf("unauthenticated RPC: %v", err)
	}
	if _, err = client.Export(metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+input, "accountid", "7", "projectid", "8"), req); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"from HTTP": "81:2", "from journal": "81:2", "from syslog": "3:4", "from grpc": "7:8", "from file": "5:6"}
	want["from native"] = "81:2"
	want["from multitenant/native"] = "12:34"
	for {
		mu.Lock()
		got := maps.Clone(received)
		mu.Unlock()
		if maps.Equal(got, want) {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("got %v want %v", got, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
	metrics := request(t, a, "/metrics", input, "", "", 200)
	for _, key := range []string{"vlagent_remotewrite_pending_data_bytes", "ovagent_collector_files_open", "ovagent_ingested_rows_total", "vlagent_remotewrite_rows_sent_total"} {
		if !strings.Contains(metrics, key) {
			t.Error("missing metric", key)
		}
	}
	for _, value := range []string{input, output, target.URL} {
		if strings.Contains(metrics, value) {
			t.Error("credentials or destination disclosed")
		}
	}
	request(t, a, "/insert/jsonline", input, "application/x-ndjson", "{\"_msg\":\"last\"}\n", 200)
	stop()
	mu.Lock()
	defer mu.Unlock()
	if received["last"] != "81:2" {
		t.Error("shutdown did not drain")
	}
}

func TestFullRelayRecoversAfterRestart(t *testing.T) {
	var down atomic.Bool
	down.Store(true)
	var delivered atomic.Uint64
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if down.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		delivered.Add(1)
		w.WriteHeader(204)
	}))
	defer target.Close()
	dir := t.TempDir()
	flags := []string{"-tmpDataPath=" + dir, "-shutdownTimeout=150ms", "-httpListenAddr=127.0.0.1:0", "-remoteWrite.url=" + target.URL, "-remoteWrite.maxDiskUsagePerURL=300", "-remoteWrite.retryMinInterval=10ms"}
	a, stop := start(t, parse(t, flags...))
	request(t, a, "/insert/jsonline", "", "", "{\"_msg\":\"one\"}", 200)
	request(t, a, "/insert/jsonline", "", "", "{\"_msg\":\""+rand.Text()+rand.Text()+rand.Text()+rand.Text()+rand.Text()+"\"}", 503)
	request(t, a, "/ready", "", "", "", 503)
	request(t, a, "/health", "", "", "", 200)
	stop()
	down.Store(false)
	a, stop = start(t, parse(t, flags...))
	deadline := time.Now().Add(3 * time.Second)
	for delivered.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	request(t, a, "/ready", "", "", "", 200)
	stop()
	if delivered.Load() != 1 {
		t.Fatal(delivered.Load())
	}
}

func TestFlags(t *testing.T) {
	o := parse(t, "-remoteWrite.url=http://127.0.0.1:9001,http://127.0.0.1:9002", "-remoteWrite.headers=AccountID:7^^ProjectID:2,",
		"-remoteWrite.maxDiskUsagePerURL=1MiB,2MiB", "-remoteWrite.shardByURL", "-fileCollector.glob=/tmp/{one,two}.log", "-fileCollector.glob=/tmp/app.log",
		"-fileCollector.excludeGlob=", "-fileCollector.excludeGlob=/tmp/x.log", "-fileCollector.extraFields={\"a\":\"1\",\"b\":2}", "-fileCollector.tenantID=7:8",
		"-fileCollector.streamFields=hostname,app", "-kubernetesCollector", "-kubernetesCollector.logsPath=/tmp/pods")
	cfg, inputs, err := o.configuration()
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Destinations) != 2 || !cfg.Shard || cfg.Destinations[1].MaxDiskBytes != 2<<20 || cfg.Destinations[0].Headers.Get("ProjectID") != "2" {
		t.Fatal("bad destinations")
	}
	if len(inputs) != 2 || len(inputs[0].Rules) != 2 || inputs[0].Rules[0].ExtraFields["b"] != "2" || inputs[0].Rules[1].ExcludeGlob != "/tmp/x.log" || inputs[1].Pod.Root != "/tmp/pods" {
		t.Fatal(inputs)
	}
	for _, arg := range []string{"-remoteWrite.format=unknown", "-remoteWrite.headers=Authorization:missing", "-remoteWrite.sendTimeout=-1s", "-fileCollector.tenantID=1:2", "-tls", "-remoteWrite.maxDiskUsagePerURL=-1"} {
		if _, _, err := parse(t, "-remoteWrite.url=http://127.0.0.1", arg).configuration(); err == nil {
			t.Errorf("accepted %s", arg)
		}
	}
}
