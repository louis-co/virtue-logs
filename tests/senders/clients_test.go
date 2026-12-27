// Package senders tests ingestion via local wire fixtures and optional
// released collectors. Tests never fetch or install software.
package senders

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

const events = 4

type sender struct {
	name, env, file, path, encoding string
}

var cases = []sender{
	{"fluent-bit", "FLUENT_BIT", "fluent-bit.conf", "/insert/jsonline", ""},
	{"vector-http", "VECTOR", "vector-http.yaml", "/insert/jsonline", ""},
	{"vector-elastic", "VECTOR", "vector-elastic.yaml", "/insert/elasticsearch/_bulk", ""},
	{"vector-loki", "VECTOR", "vector-loki.yaml", "/insert/loki/api/v1/push", ""},
	{"filebeat", "FILEBEAT", "filebeat.yaml", "/insert/elasticsearch/_bulk", ""},
	{"filebeat8", "FILEBEAT8", "filebeat.yaml", "/insert/elasticsearch/_bulk", ""},
	{"otelcol-proto", "OTELCOL", "otelcol.yaml", "/insert/opentelemetry/v1/logs", "proto"},
	{"otelcol-json", "OTELCOL", "otelcol.yaml", "/insert/opentelemetry/v1/logs", "json"},
	{"otelcol-grpc", "OTELCOL", "otelcol-grpc.yaml", "LogsService/Export", "grpc"},
	{"vector-splunk", "VECTOR", "vector-splunk.yaml", "/services/collector/event", ""},
	{"vector-datadog", "VECTOR", "vector-datadog.yaml", "/api/v2/logs", ""},
	{"promtail", "PROMTAIL", "promtail.yaml", "/insert/loki/api/v1/push", ""},
	{"alloy", "ALLOY", "alloy.alloy", "/insert/loki/api/v1/push", ""},
	{"otelcol-elastic", "OTELCOL", "otelcol-elastic.yaml", "/insert/elasticsearch/_bulk", "elastic"},
	{"telegraf-http", "TELEGRAF", "telegraf-http.toml", "/insert/jsonline", ""},
	{"telegraf-elastic", "TELEGRAF", "telegraf-elastic.toml", "/insert/elasticsearch/_bulk", ""},
	{"fluentd", "FLUENTD", "fluentd.conf", "/insert/jsonline", ""},
	{"logstash-http", "LOGSTASH", "logstash-http.conf", "/insert/jsonline", ""},
	{"logstash-elastic", "LOGSTASH", "logstash-elastic.conf", "/insert/elasticsearch/_bulk", ""},
	{"grafana-agent", "GRAFANA_AGENT", "grafana-agent.yaml", "/insert/loki/api/v1/push", ""},
	{"bindplane-proto", "BINDPLANE", "otelcol.yaml", "/insert/opentelemetry/v1/logs", "proto"},
	{"bindplane-json", "BINDPLANE", "otelcol.yaml", "/insert/opentelemetry/v1/logs", "json"},
	{"bindplane-grpc", "BINDPLANE", "otelcol-grpc.yaml", "LogsService/Export", "grpc"},
}

func path(t *testing.T, name string) string {
	t.Helper()
	p, err := filepath.Abs(name)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func freeLoopback(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err = ln.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}
func read(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("config", name))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
func write(t *testing.T, dir, name, body string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	return p
}

// Each subprocess has a new home and no inherited collector configuration,
// cloud metadata, auth token, endpoint or proxy environment.
func environment(dir string) []string {
	return []string{
		"HOME=" + dir, "TMPDIR=" + dir, "PATH=/usr/bin:/bin", "TZ=UTC", "LANG=C", "GOMAXPROCS=2",
		"HTTP_PROXY=http://127.0.0.1:1", "HTTPS_PROXY=http://127.0.0.1:1", "NO_PROXY=127.0.0.1,localhost",
		"AWS_EC2_METADATA_DISABLED=true", "DO_NOT_TRACK=1", "VECTOR_LOG=warn", "VECTOR_THREADS=1",
	}
}

type process struct {
	cmd    *exec.Cmd
	done   chan struct{}
	once   sync.Once
	output string
}

func start(t *testing.T, dir, bin string, args []string, env ...string) *process {
	t.Helper()
	logFile := filepath.Join(dir, "console.log")
	logs, err := os.OpenFile(logFile, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer logs.Close()
	cmd := exec.Command(path(t, bin), args...)
	cmd.Dir = dir
	cmd.Env = append(environment(dir), env...)
	cmd.Stderr = logs
	cmd.Stdout = logs
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p := &process{cmd: cmd, done: make(chan struct{}), output: logFile}
	go func() { _ = cmd.Wait(); close(p.done) }()
	t.Cleanup(p.stop)
	return p
}
func (p *process) stop() {
	p.once.Do(func() {
		_ = p.cmd.Process.Signal(os.Interrupt)
		select {
		case <-p.done:
		case <-time.After(5 * time.Second):
			_ = p.cmd.Process.Kill()
			<-p.done
		}
	})
}
func (p *process) log() string {
	b, _ := os.ReadFile(p.output)
	return string(b[max(len(b)-2200, 0):])
}
func (p *process) check(t *testing.T) {
	t.Helper()
	select {
	case <-p.done:
		t.Fatalf("process exited before the stored events arrived: %v\n%s", p.cmd.ProcessState, p.log())
	default:
	}
}
func server(t *testing.T, bin string, extra ...string) (string, string) {
	origin, grpcAddr, _ := startReceiver(t, t.TempDir(), bin, extra...)
	return origin, grpcAddr
}
func startReceiver(t *testing.T, dir, bin string, extra ...string) (string, string, *process) {
	t.Helper()
	args := []string{"-storageDataPath=" + filepath.Join(dir, "db"), "-demo.disable", "-httpListenAddr=127.0.0.1:0", "-otlp.grpcListenAddr=127.0.0.1:0", "-datadog.streamFields=service", "-splunk.streamFields=event.service"}
	p := start(t, dir, bin, append(args, extra...))
	origin := regexp.MustCompile(`http://127\.0\.0\.1:\d+`)
	grpc := regexp.MustCompile(`OTLP gRPC at (127\.0\.0\.1:\d+)`)
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); {
		p.check(t)
		log := p.log()
		if u, addr := origin.FindString(log), grpc.FindStringSubmatch(log); u != "" && len(addr) == 2 {
			return u, addr[1], p
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatalf("server did not become ready: %s", p.log())
	return "", "", nil
}

func (s sender) input(t *testing.T, dir string) string {
	t.Helper()
	// The sample intentionally exceeds Filebeat 9's default fingerprint length.
	var b strings.Builder
	for i := 1; i <= events; i++ {
		row := map[string]any{
			"message": fmt.Sprintf("checkout request %d", i), "event_id": fmt.Sprintf("order-%d", i),
			"service": "checkout", "level": "error", "http": map[string]any{"status": 503},
			"details": strings.Repeat("synthetic ", 20),
		}
		if s.env == "FLUENTD" {
			// Keep event time as an ordinary JSON field through the tail parser.
			row["timestamp"] = time.Now().UTC().Add(-time.Second).Format(time.RFC3339Nano)
		}
		if err := json.NewEncoder(&b).Encode(row); err != nil {
			t.Fatal(err)
		}
	}
	return write(t, dir, "orders.log", b.String())
}

func (s sender) launch(t *testing.T, bin, base, project string) *process {
	t.Helper()
	dir := t.TempDir()
	data := filepath.Join(dir, "state")
	if err := os.Mkdir(data, 0700); err != nil {
		t.Fatal(err)
	}
	cfg := read(t, s.file)
	if s.env == "LOGSTASH" {
		cfg = strings.Replace(read(t, "logstash.conf"), "@SINK@", cfg, 1)
	}
	if s.env == "TELEGRAF" {
		cfg = strings.Replace(read(t, "telegraf.toml"), "@SINK@", cfg, 1)
	}
	if s.env == "VECTOR" {
		cfg = strings.Replace(read(t, "vector.yaml"), "@SINK@", cfg, 1)
		normalize := ""
		if s.name == "vector-datadog" {
			normalize = "      .\"http.status\" = to_string!(.http.status)\n      del(.http)"
		}
		cfg = strings.Replace(cfg, "@NORMALIZE@", normalize, 1)
	}
	cfg = strings.NewReplacer("@LOG@", s.input(t, dir), "@DATA@", data, "@BASE@", base,
		"@PORT@", strings.TrimPrefix(base, "http://127.0.0.1:"), "@PROJECT@", project,
		"@PARSER@", path(t, "config/parsers.conf"), "@ENCODING@", s.encoding).Replace(cfg)
	name := write(t, dir, s.file, cfg)
	args := []string{"-c", name}
	var env []string
	switch s.env {
	case "LOGSTASH":
		write(t, dir, "logstash.yml", read(t, "logstash.yml"))
		write(t, dir, "jvm.options", "-Xms128m\n-Xmx384m\n-XX:ActiveProcessorCount=2\n")
		args = []string{"--path.settings", dir, "--path.data", data, "--path.logs", dir, "-f", name}
		env = append(env, "LS_JAVA_OPTS=-Djava.net.preferIPv4Stack=true -Djava.io.tmpdir="+dir)
	case "FLUENTD":
		args = []string{"--no-supervisor", "-c", name}
		// The Ruby HTTP output consults HTTP_PROXY directly, even for
		// NO_PROXY hosts. Keep that route pinned to the same loopback relay.
		env = append(env, "HTTP_PROXY="+base, "http_proxy="+base)
		if gems := os.Getenv("OPEN_VLOGS_TEST_FLUENTD_GEMS"); gems != "" {
			dir := path(t, gems)
			env = append(env, "GEM_HOME="+dir, "GEM_PATH="+dir)
		}
	case "TELEGRAF":
		args = []string{"--config", name}
	case "VECTOR":
		// These two sink types require a nonempty field even for a local
		// mock. Use a synthetic marker with no actual account or authority.
		env = append(env, "LOCAL_MARKER=synthetic-loopback-test")
	case "FILEBEAT", "FILEBEAT8":
		args = []string{"run", "-e", "-c", filepath.Base(name), "--path.home", dir, "--path.data", data, "--path.config", dir, "--path.logs", dir}
	case "BINDPLANE":
		logging := write(t, dir, "logging.yaml", "output: stdout\nlevel: warn\n")
		args = []string{"--config=" + name, "--logging=" + logging}
		env = append(env, "OIQ_OTEL_COLLECTOR_HOME="+dir)
	case "OTELCOL":
		args = []string{"--config=file:" + name}
	case "GRAFANA_AGENT":
		args = []string{"-config.file=" + name, "-disable-reporting", "-server.http.address=127.0.0.1:0", "-server.grpc.address=127.0.0.1:0"}
	case "PROMTAIL":
		args = []string{"-config.file=" + name, "-tracing.enabled=false", "-tracing.profiling-enabled=false", "-server.disable=true"}
	case "ALLOY":
		args = []string{"run", "--disable-reporting", "--server.http.listen-addr=" + freeLoopback(t), "--storage.path=" + data, name}
	case "FLUENT_BIT":
		if lib := os.Getenv("OPEN_VLOGS_TEST_LIBYAML_DIR"); lib != "" {
			env = append(env, "DYLD_LIBRARY_PATH="+path(t, lib))
		}
	}
	return start(t, dir, bin, args, env...)
}

var local = &http.Client{Transport: &http.Transport{DisableCompression: true}, Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

func rows(t *testing.T, base, project string) []map[string]string {
	t.Helper()
	req, _ := http.NewRequest("POST", base+"/select/logsql/query", strings.NewReader(url.Values{"query": {"*"}}.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if project != "" {
		req.Header.Set("AccountID", "71")
		req.Header.Set("ProjectID", project)
	}
	resp, err := local.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatal(resp.Status)
	}
	var out []map[string]string
	d := json.NewDecoder(resp.Body)
	for {
		var row map[string]string
		if err := d.Decode(&row); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		out = append(out, row)
	}
	return out
}

func (s sender) validate(t *testing.T, logs []map[string]string) {
	t.Helper()
	if len(logs) != events {
		t.Fatalf("got %d stored rows, expected %d", len(logs), events)
	}
	stream := `{service="checkout"}`
	if s.env == "OTELCOL" || s.env == "BINDPLANE" {
		stream = `{service.name="checkout"}`
	}
	prefix, status := "", "503"
	if s.name == "otelcol-elastic" {
		stream = `{resource.attributes.service.name="checkout"}`
		prefix = "attributes."
		status = "503.0"
	}
	if s.name == "vector-splunk" {
		stream = `{event.service="checkout"}`
		prefix = "event."
	}
	got := []string{}
	for _, row := range logs {
		id := s.eventID(t, row)
		got = append(got, id)
		if s.env == "TELEGRAF" {
			tags := "tags"
			if s.name == "telegraf-elastic" {
				tags = "tag"
			}
			if row["_stream"] != fmt.Sprintf(`{%s.log_source="checkout",%s.metric_type="logs"}`, tags, tags) || row[tags+".log_source"] != "checkout" || row[tags+".metric_type"] != "logs" {
				t.Fatalf("invalid tail stream: %s", row["_stream"])
			}
		} else if row["_msg"] != "checkout request "+strings.TrimPrefix(id, "order-") || row["_stream"] != stream || row[prefix+"level"] != "error" || row[prefix+"http.status"] != status {
			t.Fatalf("unexpected mapping for %q: _msg=%q _stream=%q level=%q http.status=%q", id, row["_msg"], row["_stream"], row[prefix+"level"], row[prefix+"http.status"])
		}
		stamp, err := time.Parse(time.RFC3339Nano, row["_time"])
		if err != nil || time.Since(stamp).Abs() > time.Minute {
			t.Fatalf("invalid event time %q", row["_time"])
		}
	}
	slices.Sort(got)
	if !slices.Equal(got, []string{"order-1", "order-2", "order-3", "order-4"}) {
		t.Fatalf("event IDs %v", got)
	}
}

func (s sender) eventID(t *testing.T, row map[string]string) string {
	t.Helper()
	switch s.name {
	case "vector-splunk":
		return row["event.event_id"]
	case "otelcol-elastic":
		return row["attributes.event_id"]
	case "telegraf-http", "telegraf-elastic":
		return tailEventID(t, row["_msg"])
	default:
		return row["event_id"]
	}
}

func TestReleasedSenders(t *testing.T) {
	bin := os.Getenv("OPEN_VLOGS_TEST_SERVER")
	if bin == "" {
		t.Skip("set OPEN_VLOGS_TEST_SERVER and at least one sender binary path")
	}
	origin, grpcAddress := server(t, bin)
	selected := 0
	for i, s := range cases {
		exe := os.Getenv("OPEN_VLOGS_TEST_" + s.env)
		if exe == "" {
			continue
		}
		selected++
		t.Run(s.name, func(t *testing.T) {
			t.Parallel()
			project := strconv.Itoa(i + 1)
			observer := &relay{target: origin, path: s.path, retry: os.Getenv("OPEN_VLOGS_TEST_RETRY") == "1"}
			if s.name == "vector-splunk" || s.name == "vector-datadog" {
				observer.pin = project
			}
			var destination string
			if s.encoding == "grpc" {
				destination = observer.grpc(t, grpcAddress)
			} else {
				gateway := httptest.NewServer(observer)
				t.Cleanup(gateway.Close)
				destination = gateway.URL
			}
			client := s.launch(t, exe, destination, project)
			t.Cleanup(func() {
				if t.Failed() {
					t.Logf("collector output:\n%s\n%s", client.log(), observer.summary())
				}
			})
			timeout := 28 * time.Second
			if s.env == "LOGSTASH" {
				timeout = 75 * time.Second
			}
			for deadline := time.Now().Add(timeout); time.Now().Before(deadline); {
				client.check(t)
				if len(rows(t, origin, project)) >= events {
					// Give a client that rejected the acknowledgement time to retry.
					time.Sleep(1200 * time.Millisecond)
					client.stop()
					stored := rows(t, origin, project)
					s.validate(t, stored)
					if len(rows(t, origin, "")) != 0 {
						t.Fatal("rows escaped to the default tenant")
					}
					observer.validate(t, s, project, stored)
					t.Log(observer.summary())
					return
				}
				time.Sleep(150 * time.Millisecond)
			}
			t.Fatalf("timed out with %d/%d events", len(rows(t, origin, project)), events)
		})
	}
	if selected == 0 {
		t.Fatal("no configured sender binary")
	}
}

type exchange struct {
	method, path, media, encoding, tenant string
	query                                 url.Values
	headers                               http.Header
	data, reply                           []byte
	status, accepted                      int
}
type relay struct {
	target, path string
	pin          string
	retry        bool
	mu           sync.Mutex
	rejected     bool
	history      []exchange
}

func (g *relay) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	x := exchange{method: r.Method, path: r.URL.Path, encoding: r.Header.Get("Content-Encoding"), media: r.Header.Get("Content-Type"), tenant: r.Header.Get("AccountID") + ":" + r.Header.Get("ProjectID")}
	x.headers, x.query = r.Header.Clone(), r.URL.Query()
	if org := r.Header.Get("X-Scope-OrgID"); org != "" {
		x.tenant = org
	}
	// These native sinks don't carry VictoriaLogs routing metadata. Model
	// a trusted gateway pinning the tenant without touching the payload.
	if g.pin != "" {
		if x.tenant != ":" {
			http.Error(w, "unexpected client-supplied tenant", 400)
			return
		}
		r.Header.Set("AccountID", "71")
		r.Header.Set("ProjectID", g.pin)
		x.tenant = "71:" + g.pin
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4<<20))
	if err != nil {
		http.Error(w, err.Error(), 413)
		return
	}
	x.data = data
	g.mu.Lock()
	// Fail an event delivery, never the Datadog connectivity probe.
	probe := x.path == "/api/v2/logs" && string(data) == "{}"
	reject := g.retry && !g.rejected && x.path == g.path && len(data) > 0 && !probe
	if reject {
		g.rejected = true
	}
	g.mu.Unlock()
	if reject {
		x.status = 503
		w.Header().Set("Retry-After", "1")
		http.Error(w, "synthetic transient failure before commit", x.status)
	} else {
		dest := g.target + r.URL.RequestURI()
		req, err := http.NewRequestWithContext(r.Context(), r.Method, dest, bytes.NewReader(data))
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		req.Header = r.Header.Clone()
		resp, err := local.Do(req)
		if err != nil {
			http.Error(w, err.Error(), 502)
			return
		}
		defer resp.Body.Close()
		for k, v := range resp.Header {
			w.Header()[k] = v
		}
		x.status = resp.StatusCode
		x.accepted, _ = strconv.Atoi(resp.Header.Get("X-Open-VLogs-Ingested"))
		x.reply, _ = io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		w.WriteHeader(x.status)
		_, _ = w.Write(x.reply)
	}
	g.mu.Lock()
	g.history = append(g.history, x)
	g.mu.Unlock()
}
func (g *relay) summary() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	var b strings.Builder
	if g.pin != "" {
		fmt.Fprintf(&b, "tenant pinned by test gateway 71:%s\n", g.pin)
	}
	for _, x := range g.history {
		if x.method == "gRPC" {
			code := map[int]string{200: "OK", 503: "Unavailable", 500: "error"}[x.status]
			fmt.Fprintf(&b, "%s %s -> %s tenant=%s accepted=%d\n", x.method, x.path, code, x.tenant, x.accepted)
			continue
		}
		fmt.Fprintf(&b, "%s %s -> %d tenant=%s media=%s encoding=%s bytes=%d accepted=%d\n", x.method, x.path, x.status, x.tenant, x.media, x.encoding, len(x.data), x.accepted)
		if x.status >= 400 && x.status != 503 {
			fmt.Fprintf(&b, "%s\n", x.reply[:min(len(x.reply), 180)])
		}
	}
	return b.String()
}
func (g *relay) validate(t *testing.T, s sender, project string, stored []map[string]string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	accepted := 0
	var probes []string
	times := map[string]time.Time{}
	for _, row := range stored {
		id := s.eventID(t, row)
		times[id], _ = time.Parse(time.RFC3339Nano, row["_time"])
	}
	for _, x := range g.history {
		if x.path != g.path || len(x.data) == 0 {
			if x.status/100 != 2 {
				t.Errorf("unsuccessful probe %s %s: %d", x.method, x.path, x.status)
			}
			probes = append(probes, x.path)
			continue
		}
		if x.status == 503 {
			continue
		}
		if x.tenant != "71:"+project || x.status/100 != 2 {
			t.Errorf("unexpected write: %d tenant=%s", x.status, x.tenant)
		}
		accepted += x.accepted
		x.checkWire(t, s, times)
	}
	if len(times) > 0 {
		t.Errorf("%d stored timestamps had no matching input", len(times))
	}
	switch s.name {
	case "filebeat", "filebeat8", "logstash-elastic":
		for _, path := range []string{"/insert/elasticsearch/", "/insert/elasticsearch/_license"} {
			if !slices.Contains(probes, path) {
				t.Errorf("missing %s probe %s", s.name, path)
			}
		}
	case "otelcol-elastic", "telegraf-elastic":
		if !slices.Contains(probes, "/insert/elasticsearch/") {
			t.Errorf("missing %s version probe", s.name)
		}
	case "vector-elastic":
		if !slices.Contains(probes, "/insert/elasticsearch/_cluster/health") {
			t.Error("missing Vector cluster health check")
		}
	case "vector-splunk":
		if !slices.Contains(probes, "/services/collector/health/1.0") {
			t.Error("missing Splunk HEC health check")
		}
	}
	if accepted != events || g.retry != g.rejected {
		t.Errorf("expected %d acknowledgements and retry=%v, got %d and retry=%v", events, g.retry, accepted, g.rejected)
	}
}
