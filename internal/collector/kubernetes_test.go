package collector

import (
	"crypto/rand"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

func TestPodPaths(t *testing.T) {
	root := t.TempDir()
	cfg := fileConfig(t, "")
	cfg.Pod = &PodConfig{Root: root, Offline: true, NodeName: "worker-1", ExcludeFilter: "kubernetes.pod_namespace:=internal"}
	for _, path := range []string{"apps_cart-42_abc/web/0.log", "internal_auth-0_bcd/daemon/0.log", "apps_wrong/web/0.log", "apps_cart-42_abc/web/invalid.log"} {
		appendFile(t, filepath.Join(root, path), "2026-08-20T12:00:00Z stdout F ready\n")
	}
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	poll(t, f)
	sink.messages(t, "ready")
	row := sink.received[0].row.Fields
	if row["kubernetes.pod_uid"] != "abc" || row["kubernetes.pod_node_name"] != "worker-1" || row["output_stream"] != "stdout" || row["_stream"] != "{kubernetes.container_name=\"web\",kubernetes.pod_name=\"cart-42\",kubernetes.pod_namespace=\"apps\"}" {
		t.Fatal(row)
	}
	if f.stats.Open.Load() != 1 {
		t.Fatal("excluded files were opened")
	}
}

func TestAuthorizedDiscovery(t *testing.T) {
	root := t.TempDir()
	token := rand.Text()
	const key = "OVAGENT_TEST_POD_TOKEN"
	t.Setenv(key, token)
	var fail atomic.Bool
	var pages atomic.Uint64
	api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.Header.Get("Authorization") != "Bearer "+token {
			t.Error("expected authenticated Kubernetes GET")
			w.WriteHeader(401)
			return
		}
		if fail.Load() {
			w.WriteHeader(403)
			return
		}
		switch r.URL.Path {
		case "/api/v1/nodes/node-a":
			fmt.Fprint(w, "{\"metadata\":{\"name\":\"node-a\",\"labels\":{\"arch\":\"arm64\"}}}")
		case "/api/v1/namespaces":
			fmt.Fprint(w, "{\"items\":[{\"metadata\":{\"name\":\"apps\",\"labels\":{\"team\":\"checkout\"}}}]}")
		case "/api/v1/pods":
			params := r.URL.Query()
			if params.Get("fieldSelector") != "spec.nodeName=node-a" || params.Get("limit") == "" {
				t.Error("unscoped pod discovery")
			}
			pages.Add(1)
			if params.Get("continue") == "more" {
				fmt.Fprint(w, "{\"items\":[{\"metadata\":{\"uid\":\"def\",\"namespace\":\"apps\",\"name\":\"ignored\",\"annotations\":{\"sensitive\":\"true\"}},\"spec\":{\"nodeName\":\"node-a\"}}]}")
			} else {
				fmt.Fprint(w, "{\"metadata\":{\"continue\":\"more\"},\"items\":[{\"metadata\":{\"uid\":\"abc\",\"namespace\":\"apps\",\"name\":\"cart\",\"labels\":{\"app\":\"shop\"},\"annotations\":{\"hidden\":\"yes\"}},\"spec\":{\"nodeName\":\"node-a\"},\"status\":{\"podIP\":\"192.0.2.3\",\"containerStatuses\":[{\"name\":\"api\",\"containerID\":\"containerd://id123\"}]}}]}")
			}
		default:
			t.Errorf("unexpected Kubernetes request %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer api.Close()
	ca := filepath.Join(root, "ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: api.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	cfg := fileConfig(t, "")
	cfg.Pod = &PodConfig{
		Root: root, APIServer: api.URL, CAFile: ca, NodeName: "node-a", Bearer: Secret{Env: key},
		IncludePodLabels: true, IncludeNodeLabels: true, IncludeNamespaceLabels: true,
		ExcludeFilter: "kubernetes.pod_annotations.sensitive:=true",
	}
	for _, file := range []string{"apps_cart_abc/api/0.log", "apps_ignored_def/api/0.log", "apps_unknown_ghi/api/0.log"} {
		appendFile(t, filepath.Join(root, file), "2026-08-20T12:00:00Z stderr F ready\n")
	}
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	poll(t, f)
	sink.messages(t, "ready")
	if pages.Load() != 2 || f.stats.Open.Load() != 1 {
		t.Fatal(pages.Load(), f.stats.Open.Load())
	}
	fields := sink.received[0].row.Fields
	for key, want := range map[string]string{"kubernetes.pod_ip": "192.0.2.3", "kubernetes.pod_labels.app": "shop", "kubernetes.node_labels.arch": "arm64", "kubernetes.namespace_labels.team": "checkout", "kubernetes.container_id": "id123", "kubernetes.pod_annotations.hidden": ""} {
		if fields[key] != want {
			t.Errorf("%s = %q want %q", key, fields[key], want)
		}
	}
	appendFile(t, filepath.Join(root, "apps_cart_abc/api/0.log"), "2026-08-20T12:00:01Z stdout F next\n")
	fail.Store(true)
	if err := f.Poll(t.Context()); err == nil {
		t.Fatal("authorization failure did not pause reads")
	}
	sink.messages(t, "ready")
	fail.Store(false)
	poll(t, f)
	sink.messages(t, "ready", "next")
}
