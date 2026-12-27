package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/collector"
	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

func TestQueueOverflowFlags(t *testing.T) {
	const urls = "-remoteWrite.url=http://127.0.0.1:1,http://127.0.0.1:2"
	const budget = "-remoteWrite.maxDiskUsagePerURL=unlimited,200"
	const policy = "-remoteWrite.overflowPolicy=reject,drop-oldest"
	for _, flags := range [][]string{
		{policy}, {policy, "-remoteWrite.maxDiskUsagePerURL=0,0"}, {policy, "-remoteWrite.maxDiskUsagePerURL=0,unlimited"},
		{policy, budget, "-remoteWrite.shardByURL"}, {policy, budget, "-remoteWrite.dropInvalid"},
		{policy, budget, "-remoteWrite.flushInterval=1s"},
		{"-remoteWrite.overflowPolicy=drop-oldest,drop-oldest", "-remoteWrite.maxDiskUsagePerURL=10,10"},
		{"-remoteWrite.overflowPolicy=drop"}, {"-remoteWrite.overflowPolicy=reject,reject,reject"},
		{"-remoteWrite.maxDiskUsagePerURL=Unlimited"},
	} {
		if _, _, err := parse(t, append([]string{urls}, flags...)...).configuration(); err == nil {
			t.Fatal("accepted", flags)
		}
	}
	cfg, _, err := parse(t, urls, budget, "-remoteWrite.overflowPolicy=", "-remoteWrite.overflowPolicy=drop-oldest").configuration()
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.Destinations[0].UnlimitedDiskBytes || cfg.Destinations[1].OverflowPolicy != "drop-oldest" || cfg.Destinations[1].MaxDiskBytes != 200 {
		t.Fatal("wrong positional options")
	}
	cfg, _, err = parse(t, urls, "-remoteWrite.maxDiskUsagePerURL=0").configuration()
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range cfg.Destinations {
		if d.UnlimitedDiskBytes || d.OverflowPolicy != "" {
			t.Fatal("changed default")
		}
	}
}

func TestQueueOverflowHTTP(t *testing.T) {
	var mu sync.Mutex
	var got [2][]string
	var online atomic.Bool
	var urls []string
	for i := range 2 {
		sink := ingest.Server{Write: func(_ context.Context, id logdata.Tenant, rows []logdata.Row) error {
			mu.Lock()
			defer mu.Unlock()
			if id.Account != 81 || id.Project != 2 {
				t.Error("wrong tenant")
			}
			for _, row := range rows {
				got[i] = append(got[i], row.Fields["_msg"])
			}
			return nil
		}}
		mux := http.NewServeMux()
		sink.RegisterJSON(mux)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if i == 1 && !online.Load() {
				w.WriteHeader(503)
				return
			}
			mux.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)
		urls = append(urls, srv.URL)
	}
	o := parse(t, "-tmpDataPath="+t.TempDir(), "-httpListenAddr=127.0.0.1:0",
		"-remoteWrite.url="+strings.Join(urls, ","),
		"-remoteWrite.overflowPolicy=reject,drop-oldest", "-remoteWrite.maxDiskUsagePerURL=unlimited,155",
		"-remoteWrite.retryMinInterval=5ms,5ms", "-remoteWrite.retryMaxTime=20ms,20ms")
	addr, stop := start(t, o)
	var want []string
	for i := range 12 {
		msg := fmt.Sprintf("synthetic-%02d", i)
		want = append(want, msg)
		request(t, addr, "/insert/jsonline", "", "", fmt.Sprintf(`{"_msg":%q,"host":"test"}`, msg), 200)
	}
	request(t, addr, "/ready", "", "", "", 200)
	report := request(t, addr, "/metrics", "", "", "", 200)
	for _, line := range []string{`ovagent_remote_capacity_bytes{url="1:secret-url"} 0`, `ovagent_remote_overflow_rows_total{url="2:secret-url"} 11`, `ovagent_queue_rejected_rows_total 0`} {
		if !strings.Contains(report, line+"\n") {
			t.Fatalf("missing metric %s in %s", line, report)
		}
	}
	online.Store(true)
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		ok := len(got[0]) == len(want) && len(got[1]) == 1
		mu.Unlock()
		if ok {
			break
		}
		time.Sleep(time.Millisecond)
	}
	stop()
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(got[0], want) || !slices.Equal(got[1], want[len(want)-1:]) {
		t.Fatal(got)
	}
}

func TestQueueExplicitUnlimitedRetainsPacketSafety(t *testing.T) {
	cfg, _, err := parse(t, "-tmpDataPath="+t.TempDir(), "-remoteWrite.url=http://127.0.0.1:1", "-remoteWrite.maxDiskUsagePerURL=unlimited").configuration()
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxBlockBytes = 1
	q, err := collector.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Shutdown(t.Context())
	if err := q.Write(t.Context(), logdata.Tenant{}, []logdata.Row{{Fields: map[string]string{"_msg": "too big"}}}); err == nil {
		t.Fatal("unlimited disabled block guard")
	}
}

// A plain timeout is expected for an offline replica. If retiring an old
// packet also failed, the process must report that storage error on exit.
func TestQueueDrainReportsPersistentCleanupFailure(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{false: "offline", true: "offline_and_unlink_failed"}[fail], func(t *testing.T) {
			good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
			defer good.Close()
			down := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) }))
			defer down.Close()
			dir := t.TempDir()
			o := parse(t, "-remoteWrite.tmpDataPath="+dir, "-httpListenAddr=127.0.0.1:0",
				"-remoteWrite.url="+good.URL+","+down.URL, "-shutdownTimeout=100ms",
				"-remoteWrite.overflowPolicy=reject,drop-oldest", "-remoteWrite.maxDiskUsagePerURL=unlimited,155")
			ctx, stop := context.WithCancel(t.Context())
			done := make(chan error, 1)
			ready := make(chan addresses, 1)
			go func() { done <- o.run(ctx, func(a addresses) { ready <- a }) }()
			var addr addresses
			defer stop()
			select {
			case addr = <-ready:
			case err := <-done:
				t.Fatal(err)
			case <-time.After(5 * time.Second):
				t.Fatal("start timeout")
			}
			var runErr error
			shutdown := sync.OnceFunc(func() {
				stop()
				select {
				case runErr = <-done:
				case <-time.After(5 * time.Second):
					t.Error("shutdown timeout")
				}
			})
			defer shutdown()
			request(t, addr, "/insert/jsonline", "", "", `{"_msg":"synthetic-00","host":"test"}`, 200)
			if fail {
				// Wait for the successful endpoint to remove its own packet.
				var victim string
				for until := time.Now().Add(3 * time.Second); time.Now().Before(until); {
					files, err := filepath.Glob(filepath.Join(dir, "batch-*", "*.zst"))
					if err != nil {
						t.Fatal(err)
					}
					if len(files) == 1 && strings.HasPrefix(filepath.Base(files[0]), "optional") {
						victim = filepath.Dir(files[0])
						break
					}
					time.Sleep(time.Millisecond)
				}
				if victim == "" {
					t.Fatal("unavailable replica did not retain a packet")
				}
				if err := os.Chmod(victim, 0500); err != nil {
					t.Fatal(err)
				}
				defer os.Chmod(victim, 0700)
				if f, err := os.CreateTemp(victim, "check-"); err == nil {
					f.Close()
					os.Remove(f.Name())
					t.Skip("current user can write read-only directories")
				}
				request(t, addr, "/insert/jsonline", "", "", `{"_msg":"synthetic-01","host":"test"}`, 503)
			}
			shutdown()
			if fail && (!errors.Is(runErr, os.ErrPermission) || !errors.Is(runErr, context.DeadlineExceeded)) || !fail && runErr != nil {
				t.Fatalf("shutdown result: %v", runErr)
			}
		})
	}
}

func TestJSONLineSizeFlag(t *testing.T) {
	const remote = "-remoteWrite.url=http://127.0.0.1:1"
	cfg, _, err := parse(t, remote, "-remoteWrite.maxJSONLineSize=512KiB").configuration()
	if err != nil || cfg.MaxJSONLineBytes != 512<<10 {
		t.Fatalf("size=%d err=%v", cfg.MaxJSONLineBytes, err)
	}
	if _, _, err = parse(t, remote, "-remoteWrite.maxJSONLineSize=17MiB").configuration(); err == nil {
		t.Fatal("accepted unrepresentable limit")
	}
}

func TestFileQuarantineFlags(t *testing.T) {
	const dest = "-remoteWrite.url=http://127.0.0.1:1"
	const flag = "-remoteWrite.fileQuarantineMaxBytes=8MiB"
	cfg, _, err := parse(t, dest, flag).configuration()
	if err != nil || cfg.FileQuarantineBytes != 8<<20 {
		t.Fatal(cfg.FileQuarantineBytes, err)
	}
	for _, raw := range []string{"", "-remoteWrite.fileQuarantineMaxBytes=0"} {
		args := []string{dest}
		if raw != "" {
			args = append(args, raw)
		}
		cfg, _, err := parse(t, args...).configuration()
		if err != nil || cfg.FileQuarantineBytes != 0 {
			t.Fatal("quarantine enabled by default")
		}
	}
	o := parse(t, dest, flag)
	o.service.mirrorKey.Env = "STATIC_TEST_NAME"
	if _, _, err := o.configuration(); err == nil {
		t.Fatal("allowed partial delivery with mirror verification")
	}
}
