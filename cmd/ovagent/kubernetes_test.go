package main

import (
	"context"
	"crypto/rand"
	"encoding/pem"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

// Exercise agent startup, automatic discovery, pre-read filtering and both
// durable remote write replicas. No API origin, node, CA or token flags.
func TestKubernetesInClusterReplicas(t *testing.T) {
	token := rand.Text()
	var self, lists, watches atomic.Int32
	api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.Method != "GET" || r.Header.Get("Authorization") != "Bearer "+token {
			t.Error("expected projected service account token")
			w.WriteHeader(401)
			return
		}
		switch r.URL.Path {
		case "/api/v1/namespaces/logging/pods":
			if q.Get("fieldSelector") != "metadata.name=agent-pod" {
				t.Error("expected collector identity selector")
			}
			self.Add(1)
			fmt.Fprint(w, `{"items":[{"metadata":{"namespace":"logging","name":"agent-pod"},"spec":{"nodeName":"worker"}}]}`)
		case "/api/v1/pods":
			if q.Get("fieldSelector") != "spec.nodeName=worker" {
				t.Error("missing node selector")
			}
			if q.Get("watch") == "1" {
				if q.Get("resourceVersion") != "42" {
					t.Error("incorrect watch version")
				}
				watches.Add(1)
				w.WriteHeader(200)
				w.(http.Flusher).Flush()
				<-r.Context().Done()
				return
			}
			lists.Add(1)
			fmt.Fprint(w, `{"metadata":{"resourceVersion":"42"},"items":[
				{"metadata":{"name":"one","namespace":"apps","uid":"a","labels":{"app":"cart"},"annotations":{"private":"yes"}},"spec":{"nodeName":"worker"}},
				{"metadata":{"name":"two","namespace":"apps","uid":"b","annotations":{"logging.vlagent.io/exclude":"true"}},"spec":{"nodeName":"worker"}}
			]}`)
		default:
			t.Error("unexpected API request", r.URL.Path)
			w.WriteHeader(403)
		}
	}))
	t.Cleanup(api.Close)
	host, port, err := net.SplitHostPort(api.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("KUBERNETES_SERVICE_HOST", host)
	t.Setenv("KUBERNETES_SERVICE_PORT_HTTPS", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", port)
	t.Setenv("NODE_NAME", "")
	t.Setenv("HOSTNAME", "agent-pod")
	sa, root := t.TempDir(), t.TempDir()
	write := func(path, data string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(sa, "token"), token+"\n")
	write(filepath.Join(sa, "namespace"), "logging\n")
	write(filepath.Join(sa, "ca.crt"), string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: api.Certificate().Raw})))
	write(filepath.Join(root, "apps_one_a/api/0.log"), "2026-12-20T12:00:00Z stdout F keep\n")
	write(filepath.Join(root, "apps_two_b/api/0.log"), "2026-12-20T12:00:00Z stdout F exclude\n")
	var counts [2]atomic.Int32
	var urls [2]string
	for i := range urls {
		sink := ingest.Server{Write: func(_ context.Context, tenant logdata.Tenant, rows []logdata.Row) error {
			for _, row := range rows {
				f := row.Fields
				if tenant.String() != "7:4" || f["_msg"] != "keep" || f["kubernetes.pod_uid"] != "a" || f["kubernetes.pod_node_name"] != "worker" || f["kubernetes.pod_labels.app"] != "cart" || f["kubernetes.pod_annotations.private"] != "" {
					t.Errorf("unexpected metadata or excluded row on replica %d", i)
				}
				counts[i].Add(1)
			}
			return nil
		}}
		mux := http.NewServeMux()
		sink.RegisterJSON(mux)
		dst := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "" {
				t.Error("Kubernetes credentials sent to replica")
			}
			mux.ServeHTTP(w, r)
		}))
		t.Cleanup(dst.Close)
		urls[i] = dst.URL
	}
	o := parse(t, "-httpListenAddr=127.0.0.1:0", "-tmpDataPath="+t.TempDir(),
		"-remoteWrite.url="+urls[0]+","+urls[1], "-remoteWrite.format=jsonline,jsonline",
		"-kubernetesCollector", "-kubernetesCollector.logsPath="+root, "-kubernetesCollector.serviceAccountDir="+sa,
		"-kubernetesCollector.tenantID=7:4", "-kubernetesCollector.excludeFilter=kubernetes.pod_annotations.logging.vlagent.io/exclude:=true or kubernetes.pod_namespace:in(test, logging)")
	_, stop := start(t, o)
	until := time.Now().Add(5 * time.Second)
	for (counts[0].Load() == 0 || counts[1].Load() == 0 || watches.Load() == 0) && time.Now().Before(until) {
		time.Sleep(10 * time.Millisecond)
	}
	stop()
	if self.Load() != 1 || lists.Load() != 1 || watches.Load() != 1 || counts[0].Load() != 1 || counts[1].Load() != 1 {
		t.Fatal("self/list/watch/replica counts", self.Load(), lists.Load(), watches.Load(), counts[0].Load(), counts[1].Load())
	}
}

func TestKubernetesFlags(t *testing.T) {
	o := parse(t, "-remoteWrite.url=http://127.0.0.1:9000", "-kubernetesCollector", "-kubernetesCollector.offline", "-kubernetesCollector.watch=false", "-kubernetesCollector.nodeName=worker")
	_, inputs, err := o.configuration()
	if err != nil || len(inputs) != 1 {
		t.Fatal(err)
	}
	p := inputs[0].Pod
	if !p.Offline || p.NodeName != "worker" || !p.WatchSet || p.Watch || !p.IncludePodLabels {
		t.Fatal("unexpected Kubernetes settings")
	}
	if parseFailure(t, "-kubernetesCollector.watch=maybe") == nil {
		t.Fatal("invalid watch flag accepted")
	}
}
