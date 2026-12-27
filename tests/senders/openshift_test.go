package senders

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"text/template"
	"time"

	"go.yaml.in/yaml/v3"
)

const openShiftMarker = "synthetic-loopback-test"

type openShiftOutput struct {
	URL, Format, Method, Index string
	Version                    int
	Headers                    map[string]string
	Tuning                     struct{ Compression string }
	Authentication             struct {
		Token struct {
			From   string
			Secret struct{ Name, Key string }
		}
	}
}

// Check the example settings the test sink models, independently of the
// optional full CRD check. Only the path and routing headers go to loopback.
func openShiftSink(t *testing.T, kind string) openShiftOutput {
	t.Helper()
	data, err := os.ReadFile("../../examples/openshift/" + kind + ".yaml")
	if err != nil {
		t.Fatal(err)
	}
	var cr struct {
		APIVersion string `yaml:"apiVersion"`
		Kind       string
		Spec       struct {
			ServiceAccount struct{ Name string } `yaml:"serviceAccount"`
			Pipelines      []struct {
				Inputs  []string `yaml:"inputRefs"`
				Outputs []string `yaml:"outputRefs"`
			}
			Outputs []struct {
				Name                string
				Type                string
				HTTP, Elasticsearch openShiftOutput
				TLS                 struct {
					CA struct {
						ConfigMapName string `yaml:"configMapName"`
						Key           string
					}
					Insecure bool `yaml:"insecureSkipVerify"`
				}
			}
		}
	}
	if err := yaml.Unmarshal(data, &cr); err != nil {
		t.Fatal(err)
	}
	if cr.APIVersion != "observability.openshift.io/v1" || cr.Kind != "ClusterLogForwarder" || len(cr.Spec.Outputs) != 1 {
		t.Fatal("expected one v1 ClusterLogForwarder output")
	}
	out := cr.Spec.Outputs[0]
	if cr.Spec.ServiceAccount.Name != "open-vlogs-collector" || len(cr.Spec.Pipelines) != 1 ||
		!slices.Equal(cr.Spec.Pipelines[0].Inputs, []string{"application"}) ||
		!slices.Equal(cr.Spec.Pipelines[0].Outputs, []string{out.Name}) {
		t.Fatal("expected application-only pipeline from open-vlogs-collector")
	}
	if out.Type != kind || out.TLS.Insecure || out.TLS.CA.ConfigMapName != "open-vlogs-ca" || out.TLS.CA.Key != "ca.crt" {
		t.Fatal("unexpected output type or TLS settings")
	}
	s := out.HTTP
	if kind == "elasticsearch" {
		s = out.Elasticsearch
		if s.URL != "https://logs.example.com/insert/elasticsearch" || s.Version != 8 || s.Index != "app-write" {
			t.Fatal("unexpected bulk settings")
		}
	} else if s.URL != "https://logs.example.com/insert/jsonline" || s.Method != "POST" || s.Format != "ndjson" {
		t.Fatal("unexpected HTTP settings")
	}
	token := s.Authentication.Token
	if token.From != "secret" || token.Secret.Name != "open-vlogs-auth" || token.Secret.Key != "token" || s.Tuning.Compression != "gzip" {
		t.Fatal("expected token Secret reference and gzip")
	}
	return s
}

func TestOpenShiftExamples(t *testing.T) {
	for kind, project := range map[string]string{"http": "41", "elasticsearch": "42"} {
		want := map[string]string{
			"AccountID": "71", "ProjectID": project,
			"VL-Msg-Field":     "msg,_msg,message",
			"VL-Time-Field":    "@timestamp",
			"VL-Stream-Fields": "kubernetes.namespace_name,kubernetes.container_name",
		}
		if !maps.Equal(openShiftSink(t, kind).Headers, want) {
			t.Errorf("unexpected %s headers", kind)
		}
	}
}

func TestReleasedVectorOpenShift(t *testing.T) {
	bin, vector := os.Getenv("OPEN_VLOGS_TEST_SERVER"), os.Getenv("OPEN_VLOGS_TEST_VECTOR")
	if bin == "" || vector == "" {
		t.Skip("set OPEN_VLOGS_TEST_SERVER and OPEN_VLOGS_TEST_VECTOR")
	}
	origin, _ := server(t, bin)
	for _, kind := range []string{"http", "elasticsearch"} {
		t.Run(kind, func(t *testing.T) {
			s := openShiftSink(t, kind)
			project := s.Headers["ProjectID"]
			endpoint := strings.TrimPrefix(s.URL, "https://logs.example.com")
			observer := &relay{target: origin, path: endpoint, retry: os.Getenv("OPEN_VLOGS_TEST_RETRY") == "1"}
			headers := maps.Clone(s.Headers)
			if kind == "elasticsearch" {
				observer.path += "/_bulk"
				headers["Authorization"] = "Bearer " + openShiftMarker
			}
			gateway := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer "+openShiftMarker {
					t.Error("missing synthetic gateway marker")
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				r.Header.Del("Authorization")
				observer.ServeHTTP(w, r)
			}))
			t.Cleanup(gateway.Close)
			dir := t.TempDir()
			write(t, dir, "gateway.pem", string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: gateway.Certificate().Raw})))
			at := time.Now().UTC().Add(-time.Minute).Truncate(time.Second).Add(123456789 * time.Nanosecond)
			first, second := at.Format(time.RFC3339Nano), at.Add(time.Second).Format(time.RFC3339Nano)
			write(t, dir, "application.log", fmt.Sprintf("%s stdout F café ready\n%s stdout F {\"msg\":\"order accepted\",\"message\":\"fallback\"}\n", first, second))
			h, err := json.Marshal(headers)
			if err != nil {
				t.Fatal(err)
			}
			var cfg strings.Builder
			tmpl, err := template.New("vector").Option("missingkey=error").Parse(read(t, "openshift-vector.yaml"))
			if err != nil {
				t.Fatal(err)
			}
			if err := tmpl.Execute(&cfg, map[string]string{
				"Type": kind, "Endpoint": gateway.URL + endpoint,
				"Headers": string(h), "Marker": openShiftMarker,
			}); err != nil {
				t.Fatal(err)
			}
			file := write(t, dir, "vector.yaml", cfg.String())
			client := start(t, dir, vector, []string{"-c", file})
			t.Cleanup(func() {
				t.Log(observer.summary())
				if t.Failed() {
					t.Log(client.log())
				}
			})
			for deadline := time.Now().Add(20 * time.Second); len(rows(t, origin, project)) < 2; {
				client.check(t)
				if time.Now().After(deadline) {
					t.Fatal("timed out waiting for OpenShift events")
				}
				time.Sleep(100 * time.Millisecond)
			}
			client.stop()
			stored := rows(t, origin, project)
			want := map[string]string{first: "café ready", second: "order accepted"}
			for _, row := range stored {
				if msg, ok := want[row["_time"]]; !ok || row["_msg"] != msg ||
					row["_stream"] != `{kubernetes.container_name="api",kubernetes.namespace_name="shop"}` ||
					row["log_type"] != "application" || row["log_source"] != "container" || row["hostname"] != "worker-1" ||
					row["kubernetes.pod_name"] != "api-7c98" || row["kubernetes.labels.app"] != "checkout" {
					t.Fatalf("unexpected stored event: %v", row)
				}
				delete(want, row["_time"])
			}
			if len(want) != 0 || len(rows(t, origin, "")) != 0 {
				t.Fatal("missing events or default tenant leak")
			}
			checkOpenShiftWire(t, observer, s)
		})
	}
}

func checkOpenShiftWire(t *testing.T, g *relay, s openShiftOutput) {
	t.Helper()
	g.mu.Lock()
	defer g.mu.Unlock()
	accepted := 0
	var rejected []byte
	for _, x := range g.history {
		if x.path != g.path {
			if x.status != 200 || x.path != "/insert/elasticsearch/_cluster/health" {
				t.Fatalf("unexpected probe %q: %d", x.path, x.status)
			}
			continue
		}
		for k, v := range s.Headers {
			if x.headers.Get(k) != v {
				t.Errorf("wrong %s on wire", k)
			}
		}
		if x.method != "POST" || x.encoding != "gzip" || x.media != "application/x-ndjson" {
			t.Fatal("expected gzipped NDJSON POST")
		}
		if x.status == 503 && g.retry {
			rejected = x.data
			continue
		}
		if bytes.Equal(x.data, rejected) {
			rejected = nil
		}
		if x.status != 200 || x.accepted == 0 {
			t.Fatalf("unsuccessful write: %d", x.status)
		}
		accepted += x.accepted
		r, err := gzip.NewReader(bytes.NewReader(x.data))
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(io.LimitReader(r, 4<<20))
		r.Close()
		if err != nil {
			t.Fatal(err)
		}
		lines := bytes.Split(bytes.TrimSpace(body), []byte("\n"))
		stride := 1
		if s.Index != "" {
			stride = 2
			x.checkBulkReply(t)
		}
		if len(lines) != stride*x.accepted {
			t.Fatal("wrong number of NDJSON lines")
		}
		for i := 0; i < len(lines); i += stride {
			if stride == 2 {
				var action map[string]map[string]string
				if json.Unmarshal(lines[i], &action) != nil || action["create"]["_index"] != s.Index {
					t.Fatal("expected bulk create for app-write")
				}
			}
			if !json.Valid(lines[i+stride-1]) {
				t.Fatal("invalid JSON Lines record")
			}
		}
	}
	if accepted != 2 || g.retry != g.rejected || rejected != nil {
		t.Fatalf("accepted=%d injected=%v missing retry=%v", accepted, g.rejected, rejected != nil)
	}
}
