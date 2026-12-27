package collector

import (
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

func runPodReader(t *testing.T, cfg FileConfig) (*Files, <-chan logdata.Row, func()) {
	t.Helper()
	rows := make(chan logdata.Row, 16)
	s := &ingest.Server{Write: func(ctx context.Context, _ logdata.Tenant, items []logdata.Row) error {
		for _, r := range items {
			select {
			case rows <- r:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}}
	f := openFiles(t, cfg, s)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); f.Run(ctx) }()
	stop := sync.OnceFunc(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("pod watch did not exit")
		}
	})
	t.Cleanup(stop)
	return f, rows, stop
}

func TestPodWatchRelistAndRevoke(t *testing.T) {
	t.Setenv("OVA_TEST_POD", rand.Text())
	root := t.TempDir()
	path := filepath.Join(root, "apps_cart_uid/api/0.log")
	appendFile(t, path, "2026-08-20T12:00:00Z stdout F authorized event\n")
	var lists, watches atomic.Int32
	edit := make(chan struct{})
	canceled := make(chan struct{})
	auth := Secret{Env: "OVA_TEST_POD"}
	token, _ := auth.read()
	api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.URL.Path != "/api/v1/pods" || r.Header.Get("Authorization") != "Bearer "+token || q.Get("fieldSelector") != "spec.nodeName=worker-a" {
			t.Error("unexpected pod request")
			w.WriteHeader(403)
			return
		}
		if q.Get("watch") == "1" {
			n := watches.Add(1)
			if q.Get("resourceVersion") != strconv.Itoa(int(n)) || q.Get("allowWatchBookmarks") != "true" || q.Get("limit") != "" || q.Get("timeoutSeconds") != "25" {
				t.Error("incorrect watch options")
			}
			switch n {
			case 1:
				io.WriteString(w, `{"type":"BOOKMARK","object":{"metadata":{"resourceVersion":"2"}}}`+"\n")
				io.WriteString(w, `{"type":"ADDED","object":{"metadata":{"labels":{"origin":"untrusted"}}}}`)
			case 2:
				select {
				case <-edit:
				case <-r.Context().Done():
					return
				}
				io.WriteString(w, `{"type":"MODIFIED","object":{}}`)
			case 3:
				w.WriteHeader(410)
			case 4:
				w.WriteHeader(200)
				w.(http.Flusher).Flush()
				<-r.Context().Done()
				close(canceled)
			default:
				t.Error("unexpected watch retry")
				w.WriteHeader(403)
			}
			return
		}
		n := lists.Add(1)
		items := ""
		if n > 1 {
			items = fmt.Sprintf(`{"metadata":{"name":"cart","namespace":"apps","uid":"uid","labels":{"origin":"authorized-list"},"annotations":{"exclude":"%t"}},"spec":{"nodeName":"worker-a"}}`, n >= 3)
		}
		fmt.Fprintf(w, `{"metadata":{"resourceVersion":"%d"},"items":[%s]}`, n, items)
	}))
	t.Cleanup(api.Close)
	cfg := fileConfig(t, "")
	cfg.PollInterval = 2 * time.Second
	cfg.RefreshInterval = time.Hour
	cfg.Pod = &PodConfig{Root: root, APIServer: api.URL, CAFile: testCA(t, api), NodeName: "worker-a", Bearer: auth, Watch: true, IncludePodLabels: true, ExcludeFilter: `kubernetes.pod_annotations.exclude:="true"`}
	f, rows, stop := runPodReader(t, cfg)
	select {
	case r := <-rows:
		if r.Fields["kubernetes.pod_labels.origin"] != "authorized-list" || r.Fields["kubernetes.pod_annotations.exclude"] != "" {
			t.Error("untrusted event body or hidden annotation leaked")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("change did not trigger discovery")
	}
	close(edit)
	eventually(t, func() bool { return watches.Load() == 4 && f.stats.Open.Load() == 0 })
	appendFile(t, path, "2026-08-20T12:00:01Z stdout F excluded event\n")
	stop()
	select {
	case <-canceled:
	case <-time.After(2 * time.Second):
		t.Fatal("watch request leaked")
	}
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if lists.Load() != 4 || f.stats.WatchRestarts.Load() != 3 || f.stats.WatchFailures.Load() != 0 || len(rows) != 0 {
		t.Fatal("exclusion or relist failed", lists.Load(), len(rows))
	}
}

func TestPodWatchUnavailableFallsBackToAuthorizedLists(t *testing.T) {
	t.Setenv("OVA_TEST_POD", rand.Text())
	var lists, watches atomic.Int32
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("watch") == "1" {
			watches.Add(1)
			w.WriteHeader(403)
			return
		}
		n := lists.Add(1)
		fmt.Fprintf(w, `{"metadata":{"resourceVersion":"%d"},"items":[]}`, n)
	}))
	t.Cleanup(api.Close)
	cfg := fileConfig(t, "")
	cfg.RefreshInterval = time.Hour
	cfg.Pod = &PodConfig{Root: t.TempDir(), APIServer: api.URL, NodeName: "a", Bearer: Secret{Env: "OVA_TEST_POD"}, Watch: true}
	f, _, stop := runPodReader(t, cfg)
	eventually(t, func() bool { return lists.Load() >= 2 && f.stats.WatchFailures.Load() > 0 })
	stop()
	if watches.Load() != 1 || f.stats.WatchFailures.Load() != 1 {
		t.Fatal("continuous retries on denied watch")
	}
}

func TestPodWatchVersionValidation(t *testing.T) {
	if _, err := newPodCatalog(PodConfig{Root: t.TempDir(), Watch: true}); err == nil {
		t.Fatal("watch without configured API")
	}
	t.Setenv("OVA_TEST_POD", rand.Text())
	for _, missing := range []bool{false, true} {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if missing {
				io.WriteString(w, `{"items":[]}`)
				return
			}
			if r.URL.Query().Get("continue") == "" {
				io.WriteString(w, `{"metadata":{"resourceVersion":"1","continue":"next"},"items":[]}`)
				return
			}
			io.WriteString(w, `{"metadata":{"resourceVersion":"2"},"items":[]}`)
		}))
		p, err := newPodCatalog(PodConfig{Root: t.TempDir(), APIServer: s.URL, NodeName: "a", Bearer: Secret{Env: "OVA_TEST_POD"}, Watch: true})
		if err != nil {
			t.Fatal(err)
		}
		err = p.refresh(t.Context())
		s.Close()
		if err == nil {
			t.Fatal("missing or inconsistent resource version")
		}
	}
}
