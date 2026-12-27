package collector

import (
	"crypto/rand"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func TestPodDiscoveryConfiguration(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
	t.Setenv("KUBERNETES_SERVICE_PORT_HTTPS", "")
	t.Setenv("NODE_NAME", "")
	root := t.TempDir()
	pathOnly := PodConfig{Root: root, IncludePodLabels: true, ExcludeFilter: `kubernetes.pod_name:="kubernetes.namespace_labels.team" or kubernetes.pod_namespace:=test`}
	checkLocal := func(cfg PodConfig) {
		t.Helper()
		p, err := newPodCatalog(cfg)
		if err != nil || p.client != nil || p.cfg.Watch || p.cfg.Bearer.configured() {
			t.Fatalf("expected no API access, got %v", err)
		}
	}
	reject := func(cfg PodConfig) {
		t.Helper()
		if _, err := newPodCatalog(cfg); err == nil {
			t.Fatal("accepted unsafe configuration")
		}
	}
	checkLocal(pathOnly)
	for _, filter := range []string{
		`kubernetes.pod_namespace:=test or kubernetes.pod_annotations.logging.vlagent.io/exclude:=true`,
		`not "kubernetes.pod_labels.private":=true`,
		`kubernetes.namespace_labels.team:=red`, `kubernetes.node_annotations.secret:=yes`,
		`kubernetes.pod_ip:=192.0.2.1`, `kubernetes.container_id:=abc`, `kubernetes.pod_node_name:=a`,
		`kubernetes.*:secret`, `kubernetes.unknown:=true`, `kubernetes.pod_name:=a | limit 1`,
	} {
		for _, offline := range []bool{true, false} {
			if _, err := newPodCatalog(PodConfig{Root: root, Offline: offline, ExcludeFilter: filter}); err == nil {
				t.Errorf("accepted filter %q without discovery", filter)
			}
		}
	}
	reject(PodConfig{ServiceAccountDir: root})
	reject(PodConfig{Offline: true, Watch: true})
	reject(PodConfig{Offline: true, APIServer: "https://127.0.0.1"})
	reject(PodConfig{IncludeNamespaceAnnotations: true})
	t.Setenv("KUBERNETES_SERVICE_HOST", "::1")
	pathOnly.Offline = true
	checkLocal(pathOnly)
	cfg := PodConfig{Root: root, ServiceAccountDir: root}
	reject(cfg) // host without port
	t.Setenv("KUBERNETES_SERVICE_PORT_HTTPS", "6443")
	t.Setenv("NODE_NAME", "worker")
	checkLocal(pathOnly)
	reject(cfg) // missing token
	appendFile(t, filepath.Join(root, "token"), rand.Text())
	reject(cfg) // missing trust bundle
	api := httptest.NewTLSServer(http.NotFoundHandler())
	defer api.Close()
	cfg.CAFile = testCA(t, api)
	cfg.WatchSet = true
	p, err := newPodCatalog(cfg)
	if err != nil || p.cfg.APIServer != "https://[::1]:6443" || p.cfg.NodeName != "worker" || p.cfg.Watch {
		t.Fatal("IPv6 in-cluster settings or explicit polling", err)
	}
	cfg.NodeName = "explicit"
	p, err = newPodCatalog(cfg)
	if err != nil || p.cfg.NodeName != "explicit" {
		t.Fatal("nodeName should override NODE_NAME", err)
	}
	reject(PodConfig{APIServer: api.URL, NodeName: "worker"}) // never attach the ambient token
	t.Setenv("KUBERNETES_SERVICE_HOST", "127.0.0.1/path")
	reject(cfg)
	t.Setenv("KUBERNETES_SERVICE_HOST", "127.0.0.1")
	t.Setenv("KUBERNETES_SERVICE_PORT_HTTPS", "65536")
	reject(cfg)
}

func TestPodNamespaceListExclusionAndRecovery(t *testing.T) {
	const (
		allowed = iota
		denied
		missing
		malformed
		inconsistent
		excluded
	)
	var mode atomic.Int32
	var token atomic.Value
	token.Store(rand.Text())
	api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token.Load().(string) {
			w.WriteHeader(401)
			return
		}
		q := r.URL.Query()
		if r.Method != "GET" || q.Get("limit") != "250" {
			t.Error("expected a bounded list request")
		}
		switch r.URL.Path {
		case "/api/v1/pods":
			fmt.Fprint(w, `{"items":[
				{"metadata":{"name":"web","namespace":"public","uid":"abc"},"spec":{"nodeName":"worker"}},
				{"metadata":{"name":"db","namespace":"private","uid":"def"},"spec":{"nodeName":"worker"}}
			]}`)
		case "/api/v1/namespaces":
			if q.Get("continue") == "" {
				fmt.Fprint(w, `{"metadata":{"resourceVersion":"9","continue":"next/+?"},"items":[{"metadata":{"name":"private","labels":{"team":"restricted"}}}]}`)
				return
			}
			if q.Get("continue") != "next/+?" {
				t.Error("bad namespace continuation token")
			}
			switch mode.Load() {
			case denied:
				http.Error(w, "denied", 403)
			case missing:
				fmt.Fprint(w, `{"metadata":{"resourceVersion":"9"},"items":[]}`)
			case malformed:
				fmt.Fprint(w, `{"metadata":{"resourceVersion":"9"}}`)
			case inconsistent:
				fmt.Fprint(w, `{"metadata":{"resourceVersion":"10"},"items":[{"metadata":{"name":"public"}}]}`)
			default:
				fmt.Fprintf(w, `{"metadata":{"resourceVersion":"9"},"items":[{"metadata":{"name":"public","annotations":{"skip":"%t"}}}]}`, mode.Load() == excluded)
			}
		default:
			t.Error("unexpected named resource GET", r.URL.Path)
			w.WriteHeader(403)
		}
	}))
	defer api.Close()
	root, sa := t.TempDir(), t.TempDir()
	tokenPath := filepath.Join(sa, "token")
	appendFile(t, tokenPath, token.Load().(string))
	cfg := fileConfig(t, "")
	cfg.Pod = &PodConfig{Root: root, APIServer: api.URL, NodeName: "worker", CAFile: testCA(t, api), Bearer: Secret{File: tokenPath},
		ExcludeFilter: `"kubernetes.namespace_labels.team":=restricted or kubernetes.namespace_annotations.skip:=true`}
	path := filepath.Join(root, "public_web_abc/api/0.log")
	appendFile(t, path, "2026-12-20T12:00:00Z stdout F first\n")
	appendFile(t, filepath.Join(root, "private_db_def/api/0.log"), "2026-12-20T12:00:00Z stdout F restricted\n")
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	poll(t, f)
	sink.messages(t, "first")
	if f.stats.Open.Load() != 1 || sink.received[0].row.Fields["kubernetes.namespace_annotations.skip"] != "" {
		t.Fatal("excluded file opened or hidden annotation leaked")
	}
	appendFile(t, path, "2026-12-20T12:00:01Z stdout F recovered\n")
	for _, failure := range []int32{denied, missing, malformed, inconsistent} {
		mode.Store(failure)
		if err := f.Poll(t.Context()); err != podDiscovery {
			t.Fatalf("failure %d did not pause reads: %v", failure, err)
		}
		if _, ok := f.catalog.fields(path); ok {
			t.Fatal("catalog still authorized an old snapshot")
		}
		if _, err := f.scan(t.Context(), false, false); err != podDiscovery {
			t.Fatal("read resumed on stale data", err)
		}
		sink.messages(t, "first")
	}
	token.Store(rand.Text())
	mode.Store(allowed)
	if err := f.Poll(t.Context()); err != podDiscovery {
		t.Fatal("revoked token did not pause collection")
	}
	if err := os.WriteFile(tokenPath, []byte(token.Load().(string)), 0600); err != nil {
		t.Fatal(err)
	}
	poll(t, f)
	sink.messages(t, "first", "recovered")
	mode.Store(excluded)
	appendFile(t, path, "2026-12-20T12:00:02Z stdout F forbidden\n")
	poll(t, f)
	if f.stats.Open.Load() != 0 {
		t.Fatal("newly excluded file remained open")
	}
	sink.messages(t, "first", "recovered")
}

func TestPodMissingStatusAndLongAnnotation(t *testing.T) {
	const tokenEnv = "OVAGENT_TEST_METADATA"
	t.Setenv(tokenEnv, rand.Text())
	root := t.TempDir()
	key := strings.Repeat("a", 60) + "." + strings.Repeat("b", 55) + ".example/skip"
	cfg := PodConfig{Root: root, APIServer: "https://127.0.0.1", NodeName: "worker", Bearer: Secret{Env: tokenEnv},
		ExcludeFilter: "kubernetes.pod_ip:=192.0.2.3 or kubernetes.container_id:=other or kubernetes.pod_annotations." + key + ":=yes"}
	p, err := newPodCatalog(cfg)
	if err != nil {
		t.Fatal(err)
	}
	pod := podMetadata{Metadata: objectMeta{Name: "web", Namespace: "apps", UID: "a"}}
	p.index = map[string]podMetadata{}
	check := func(want bool) {
		t.Helper()
		p.index["a"] = pod
		_, ok := p.fields(filepath.Join(root, "apps_web_a/api/0.log"))
		if ok != want {
			t.Fatalf("allowed=%v want %v", ok, want)
		}
	}
	check(false)
	pod.Status.PodIP = "192.0.2.2"
	check(false)
	pod.Status.ContainerStatuses = []containerStatus{{Name: "api", ContainerID: "containerd://current"}}
	check(true)
	pod.Status.ContainerStatuses[0].RestartCount = 1
	check(false)
	pod.Status.ContainerStatuses[0].RestartCount = 0
	pod.Metadata.Annotations = map[string]string{key: "yes"}
	check(false)
}
