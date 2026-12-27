package migrate

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/app"
	"github.com/louis-co/open-vlogs/internal/cluster"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/store"
)

func migrationServer(t *testing.T, h http.Handler) string {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv.URL
}

func migrationFront(t *testing.T, bridge bool, nodes ...string) string {
	t.Helper()
	var cfg app.Config
	if bridge {
		b, err := cluster.NewReadBridge(cluster.BridgeConfig{OpenVLogs: nodes, Timeout: 5 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(b.Close)
		cfg.DisableInsert = true
		cfg.Search = &search.Server{Source: b}
	} else {
		c, err := cluster.New(cluster.Config{Nodes: nodes, Timeout: 5 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.Close)
		cfg.Cluster = c
	}
	a, err := app.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := a.Close(); err != nil {
			t.Error(err)
		}
	})
	return migrationServer(t, a)
}

// Ordinary search may read buffered storage. A successful migration check,
// even one with nothing left to copy, must account for every serving leaf.
func TestMigrationReadDurability(t *testing.T) {
	for _, path := range []string{"cluster", "two-frontends", "bridge", "bridge-to-cluster"} {
		for _, mode := range []string{"sync", "buffered", "legacy", "empty-buffered"} {
			t.Run(path+"/"+mode, func(t *testing.T) {
				c := testConfig(t)
				c.SourceTenant = c.DestinationTenant
				c.End = c.Start.Add(c.Window)
				c.SourceURL = database(t, nil).URL
				opts := store.Options{}
				if strings.Contains(mode, "buffered") {
					opts.Durability = "buffered"
				}
				a, _ := copyTarget(t, opts, nil)
				var h http.Handler = a
				if mode == "legacy" {
					// The older node ignores requests for read durability.
					h = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						r.Header.Del("X-Open-VLogs-Require-Durable-Read")
						a.ServeHTTP(w, r)
					})
				}
				leaf := migrationServer(t, h)
				good := database(t, nil).URL
				c.DestinationURL = good
				events(t, c, true, 0)
				events(t, c, false, 0)
				if mode != "empty-buffered" {
					c.DestinationURL = leaf
					events(t, c, true, 1)
					events(t, c, false, 1)
				}
				if path == "two-frontends" || path == "bridge-to-cluster" {
					leaf = migrationFront(t, false, leaf)
				}
				c.DestinationURL = migrationFront(t, strings.HasPrefix(path, "bridge"), good, leaf)
				// Prove that the ordinary query can see all expected events
				// before testing the stricter migration request.
				form := url.Values{"query": {"*"}, "start": {logdata.FormatTime(c.Start.UnixNano())}, "end": {logdata.FormatTime(c.End.UnixNano())}}
				req, err := http.NewRequestWithContext(t.Context(), "POST", c.DestinationURL+"/select/logsql/query", strings.NewReader(form.Encode()))
				if err != nil {
					t.Fatal(err)
				}
				c.DestinationTenant.SetHeaders(req.Header)
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				body, err := io.ReadAll(resp.Body)
				resp.Body.Close()
				if err != nil || resp.StatusCode != 200 || !strings.Contains(string(body), "request 0") || (mode != "empty-buffered") != strings.Contains(string(body), "request 1") {
					t.Fatalf("ordinary read failed: %d %s %v", resp.StatusCode, body, err)
				}
				for _, op := range []string{"preview", "recovery", "reverse", "write-when-equal"} {
					tc := c
					tc.Write = op == "write-when-equal"
					tc.Reconcile = op == "recovery"
					if op == "reverse" {
						tc.SourceURL, tc.DestinationURL = c.DestinationURL, c.SourceURL
					}
					result, err := Run(t.Context(), tc, nil, nil)
					if mode != "sync" {
						if err == nil || result.Acknowledged != 0 || result.Windows != 0 {
							t.Errorf("%s accepted %s through %s: %+v, %v", op, mode, path, result, err)
						}
					} else if err != nil || !result.Equal() || result.Windows != 1 || result.Source != 2 {
						t.Errorf("%s sync failed: %+v %v", op, result, err)
					}
				}
			})
		}
	}
}

func TestDurabilityReceiptEveryScan(t *testing.T) {
	const receipt = "X-Open-VLogs-Durability"
	for _, fault := range []string{"missing", "duplicate", "late"} {
		for _, path := range []string{"public", "bridge", "rows", "counts"} {
			t.Run(path+"/"+fault, func(t *testing.T) {
				c := testConfig(t)
				c.End = c.Start.Add(c.Window)
				c.SourceURL = database(t, nil).URL
				events(t, c, false, 1)
				var changed atomic.Bool
				leaf := database(t, func(next http.Handler) http.Handler {
					return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						rpc := r.URL.Path == "/internal/rpc/select/scan"
						count := r.Header.Get("X-Open-VLogs-Reduction") != ""
						if !rpc && r.URL.Path != "/select/logsql/query" || rpc && (path == "counts") != count {
							next.ServeHTTP(w, r)
							return
						}
						r.Header.Set("Accept-Encoding", "identity")
						sink := httptest.NewRecorder()
						next.ServeHTTP(sink, r)
						if sink.Code != 200 || sink.Header().Get(receipt) != "sync" {
							t.Errorf("missing initial sync receipt: %d %q", sink.Code, sink.Header().Get(receipt))
						}
						for k, v := range sink.Header() {
							w.Header()[k] = v
						}
						w.Header().Del("Content-Length")
						switch fault {
						case "missing":
							w.Header().Del(receipt)
						case "duplicate":
							w.Header().Add(receipt, "sync")
						case "late":
							w.Header().Add("Trailer", receipt)
						}
						changed.Store(true)
						w.WriteHeader(sink.Code)
						_, _ = w.Write(sink.Body.Bytes())
						if fault == "late" {
							w.Header().Set(receipt, "buffered")
						}
					})
				})
				c.DestinationURL = leaf.URL
				events(t, c, true, 1)
				if path != "public" {
					c.DestinationURL = migrationFront(t, path == "bridge", leaf.URL)
				}
				c.Write = true
				summary, err := Run(t.Context(), c, nil, nil)
				if !changed.Load() || err == nil || summary.Windows != 0 || summary.Acknowledged != 0 {
					t.Errorf("changed=%v result=%+v err=%v", changed.Load(), summary, err)
				}
			})
		}
	}
}
