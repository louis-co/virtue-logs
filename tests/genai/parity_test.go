package genai

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
)

type tenantID struct{ account, project string }
type row map[string]string

type receiver struct {
	httpURL, grpcAddr string
	client            *http.Client
}

// Read the actual port assigned by the kernel instead of releasing a
// reserved port and racing another process for it.
func start(t *testing.T, binary string, grpc bool) receiver {
	t.Helper()
	dir := t.TempDir()
	args := []string{"-httpListenAddr=127.0.0.1:0", "-storageDataPath=" + filepath.Join(dir, "data")}
	if grpc {
		args = append(args, "-otlp.grpcListenAddr=127.0.0.1:0")
	}
	logPath := filepath.Join(dir, "server.log")
	f, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	cmd := exec.CommandContext(t.Context(), binary, args...)
	cmd.Dir, cmd.Stdout, cmd.Stderr = dir, f, f
	cmd.Env = []string{"GOMAXPROCS=2", "HOME=" + dir, "TZ=UTC"}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		if t.Failed() {
			data, _ := os.ReadFile(logPath)
			t.Logf("%s: %s", binary, data)
		}
	})
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	t.Cleanup(client.CloseIdleConnections)
	httpAddr := regexp.MustCompile(`http://127\.0\.0\.1:[1-9][0-9]*/`)
	grpcAddr := regexp.MustCompile(`OTLP gRPC at (127\.0\.0\.1:[1-9][0-9]*)`)
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(25 * time.Millisecond) {
		data, err := os.ReadFile(logPath)
		if err != nil {
			t.Fatal(err)
		}
		base := strings.TrimSuffix(string(httpAddr.Find(data)), "/")
		if base == "" {
			continue
		}
		s := receiver{httpURL: base, client: client}
		if grpc {
			m := grpcAddr.FindSubmatch(data)
			if m == nil {
				continue
			}
			s.grpcAddr = string(m[1])
		}
		return s
	}
	t.Fatal("missing loopback listener in server log")
	return receiver{}
}

func (s receiver) query(t *testing.T, tenant tenantID, q string) map[string]row {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, s.httpURL+"/select/logsql/query?query="+url.QueryEscape(q), nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("AccountID", tenant.account)
	req.Header.Set("ProjectID", tenant.project)
	res, err := s.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		body, _ := io.ReadAll(res.Body)
		t.Fatalf("%s: %s %s", q, res.Status, body)
	}
	rows := map[string]row{}
	sc := bufio.NewScanner(res.Body)
	for sc.Scan() {
		// Unmarshalling into a map would silently discard repeated names.
		r := row{}
		d := json.NewDecoder(bytes.NewReader(sc.Bytes()))
		if tok, err := d.Token(); err != nil || tok != json.Delim('{') {
			t.Fatalf("%s: expected object, got %q", q, sc.Text())
		}
		for d.More() {
			key, err := d.Token()
			if err != nil {
				t.Fatal(err)
			}
			k, ok := key.(string)
			if _, seen := r[k]; !ok || seen {
				t.Fatalf("%s: invalid or duplicate key %v", q, key)
			}
			value, err := d.Token()
			v, ok := value.(string)
			if err != nil || !ok {
				t.Fatalf("%s: expected string field %s, got %v (%v)", q, k, value, err)
			}
			r[k] = v
		}
		if tok, err := d.Token(); err != nil || tok != json.Delim('}') || !json.Valid(sc.Bytes()) {
			t.Fatalf("%s: malformed row %q", q, sc.Text())
		}
		name := r["event_name"]
		if name == "" || rows[name] != nil || r["_stream_id"] == "" {
			t.Fatalf("%s: incomplete or duplicate row: %v", q, r)
		}
		delete(r, "_stream_id") // Opaque and database-specific.
		rows[name] = r
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return rows
}

func exercise(t *testing.T, s receiver, at time.Time) map[tenantID]map[string]row {
	t.Helper()
	tenants := []tenantID{{"7", "9"}, {"7", "10"}}
	batch := events(at)
	for _, tenant := range tenants {
		s.send(t, tenant, at, batch)
	}
	resp, err := s.client.Post(s.httpURL+"/internal/force_flush", "text/plain", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		t.Fatal(resp.Status)
	}
	out := map[tenantID]map[string]row{}
	for _, tenant := range tenants {
		rows := s.query(t, tenant, "*")
		if len(rows) != len(batch) {
			t.Fatalf("%v: got %d events, want %d: %v", tenant, len(rows), len(batch), rows)
		}
		for i, e := range batch {
			r := rows[e.name]
			want := row{
				"_stream": fmt.Sprintf(`{deployment.environment.name="test",event_name="%s",service.name="synthetic-assistant"}`, e.name),
				"_msg":    e.body, "_time": at.Add(time.Duration(i)).Format(time.RFC3339Nano),
				"service.name": "synthetic-assistant", "deployment.environment.name": "test",
				"scope.name": "fixture.genai", "scope.version": "1.0.0", "scope.attributes.language": "go",
				"trace_id": "abcd0000000000000000000000000012", "span_id": fmt.Sprintf("ef%014x", i+1),
				"severity_number": fmt.Sprint(int(e.severity)), "severity_text": e.severity.String(),
				"fixture.tenant": tenant.account + "/" + tenant.project,
			}
			switch e.name {
			case "gen_ai.client.inference.operation.details":
				want["gen_ai.response.finish_reasons"] = `["stop"]`
				want["gen_ai.input.messages"] = `[{"parts":[{"content":"Résumé 冬","type":"text"}],"role":"user"}]`
				want["gen_ai.usage.output_tokens"] = "42"
			case "gen_ai.client.inference.exception":
				want["retry.delay_ms"] = `[100,200]`
				want["exception.message"] = "Synthetic deadline exceeded"
			case "claude_code.api_request":
				want["cost_usd"] = "0.0125"
				want["output_tokens"] = "31"
				want["event.timestamp"] = want["_time"]
			case "codex.api_request":
				want["error.message"] = "Synthetic rate limit"
			case "gemini_cli.tool_call":
				want["decision"] = "accept"
			}
			for k, v := range want {
				if r[k] != v {
					t.Fatalf("%s %s: got %q, want %q, row %v", e.name, k, r[k], v, r)
				}
			}
			filtered := s.query(t, tenant, e.filter)
			if len(filtered) != 1 || !maps.Equal(filtered[e.name], r) {
				t.Fatalf("%s: expected only %s, got %v", e.filter, e.name, filtered)
			}
		}
		out[tenant] = rows
	}
	for _, tenant := range []tenantID{{"8", "9"}, {"0", "0"}} {
		if leaked := s.query(t, tenant, "*"); len(leaked) != 0 {
			t.Fatalf("unexpected rows in %v: %v", tenant, leaked)
		}
	}
	t.Logf("verified %d records in %d projects, %d field filters and two empty tenants", len(batch)*len(tenants), len(tenants), len(batch)*len(tenants))
	return out
}

func TestGenAI(t *testing.T) {
	ref, local := os.Getenv("OPEN_VLOGS_TEST_REFERENCE_BINARY"), os.Getenv("OPEN_VLOGS_BINARY")
	if !filepath.IsAbs(ref) || !filepath.IsAbs(local) {
		t.Fatal("use tests/genai/run.sh to supply the server binaries")
	}
	version, err := exec.CommandContext(t.Context(), ref, "-version").CombinedOutput()
	if err != nil || !bytes.Contains(version, []byte("-tags-v1.57.0-0-")) {
		t.Fatalf("require VictoriaLogs v1.57.0, got %q (%v)", version, err)
	}
	t.Log(strings.TrimSpace(string(version)))
	// Batch processors can report failed or partially accepted exports only
	// through the process error handler, even when Shutdown returns nil.
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) { t.Errorf("OTLP: %v", err) }))

	at := time.Now().UTC().Truncate(time.Second).Add(-time.Minute + 123456781*time.Nanosecond)
	reference := exercise(t, start(t, ref, false), at)
	for _, protocol := range []string{"http", "grpc"} {
		t.Run(protocol, func(t *testing.T) {
			actual := exercise(t, start(t, local, protocol == "grpc"), at)
			for tenant, rows := range reference {
				for name, want := range rows {
					if got := actual[tenant][name]; !maps.Equal(got, want) {
						t.Errorf("%v %s\nVictoriaLogs: %v\nOpen VLogs: %v", tenant, name, want, got)
					}
				}
			}
		})
	}
}
