package collector

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/mirror"
)

func mirrorFixture(t *testing.T, right http.HandlerFunc) (RelayOptions, Config, mirror.Request) {
	t.Helper()
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
	}))
	t.Cleanup(a.Close)
	b := httptest.NewServer(right)
	t.Cleanup(b.Close)
	t.Setenv("OV_CTL_TEST", rand.Text())
	o := RelayOptions{MirrorKey: Secret{Env: "OV_CTL_TEST"}}
	cfg := Config{Dir: t.TempDir()}
	for _, url := range []string{a.URL, b.URL} {
		cfg.Destinations = append(cfg.Destinations, Destination{URL: url + "/insert/native", Timeout: 250 * time.Millisecond, RetryMin: 5 * time.Millisecond, RetryMax: 10 * time.Millisecond})
	}
	pair, err := mirror.Targets(a.URL, b.URL)
	if err != nil {
		t.Fatal(err)
	}
	return o, cfg, mirror.Request{Version: mirror.Version, Targets: pair, Action: "begin", HoldMillis: 15000}
}

func openMirrorQueue(t *testing.T, o RelayOptions, c Config) *Queue {
	t.Helper()
	q, err := o.Open(c, Auth{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { stopQueue(q) })
	return q
}

// The first POST can still commit even though the retry succeeded and
// the pending packet count is zero. A restart must not hide this hazard.
func TestMirrorLateCommit(t *testing.T) {
	var started, commits atomic.Int32
	unblock := make(chan struct{})
	release := sync.OnceFunc(func() { close(unblock) })
	o, cfg, req := mirrorFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			t.Error(err)
			return
		}
		if started.Add(1) == 1 {
			<-unblock
		}
		commits.Add(1)
	})
	defer release()
	q := openMirrorQueue(t, o, cfg)
	if err := q.Write(t.Context(), logdata.Tenant{}, []logdata.Row{testRow("late", "a")}); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return started.Load() == 1 })
	state, err := q.mirrorStep(req, req.Targets)
	if err != nil || state.Pending == 0 {
		t.Fatal("hold did not include in-flight packet", err)
	}
	drain(t, q)
	if started.Load() != 2 || commits.Load() != 1 {
		t.Fatalf("attempts %d, committed %d", started.Load(), commits.Load())
	}
	old := req
	old.Action, old.ID, old.HoldMillis = "release", state.ID, 0
	if _, err := q.mirrorStep(old, old.Targets); err == nil {
		t.Fatal("ambiguous delivery did not abort active hold")
	}
	check := func(q *Queue) {
		if !q.Ready() {
			t.Fatal("ordinary delivery must remain available")
		}
		if _, err := q.mirrorStep(req, req.Targets); err == nil || !strings.Contains(err.Error(), "unresolved") {
			t.Fatal("accepted uncertain outcome", err)
		}
		if !bytes.Contains(o.Report(q, &ingest.Server{}, nil), []byte("ovagent_mirror_uncertain 1\n")) {
			t.Fatal("unreported ambiguity")
		}
	}
	check(q)
	if err := stopQueue(q); err != nil {
		t.Fatal(err)
	}
	q = openMirrorQueue(t, o, cfg)
	check(q)
	release()
	eventually(t, func() bool { return commits.Load() == 2 })
	if err := q.Write(t.Context(), logdata.Tenant{}, []logdata.Row{testRow("still delivering", "a")}); err != nil {
		t.Fatal(err)
	}
	drain(t, q)
	if commits.Load() != 3 {
		t.Fatal("stopped delivery after late response")
	}
	check(q)
}

func TestMirrorAdmissionFailureResumesImmediately(t *testing.T) {
	for _, failure := range []string{"capacity", "persistence"} {
		t.Run(failure, func(t *testing.T) {
			q, a, b, req := mirrorQueue(t, 2, time.Minute)
			state, err := q.mirrorStep(req, req.Targets)
			if err != nil {
				t.Fatal(err)
			}
			write := func() error { return q.Write(t.Context(), logdata.Tenant{}, []logdata.Row{testRow("held", "a")}) }
			if err := write(); err != nil {
				t.Fatal(err)
			}
			if failure == "capacity" {
				q.mu.Lock()
				d := q.targets[1]
				d.cfg.MaxDiskBytes = d.pendingBytes + 1
				q.mu.Unlock()
				if err := write(); !errors.Is(err, ErrFull) {
					t.Fatal("expected queue refusal", err)
				}
			} else {
				// Force staging to fail before publication without modifying
				// the directory which holds the first, accepted batch.
				original := q.dir
				q.dir = original + "/absent"
				err := write()
				q.dir = original
				if err == nil {
					t.Fatal("expected staging error")
				}
			}
			// Simulate a stalled checker. No status or release request.
			eventually(t, func() bool { return len(a.read()) == 1 && len(b.read()) == 1 })
			req.ID, req.Action, req.HoldMillis = state.ID, "release", 0
			if _, err := q.mirrorStep(req, req.Targets); err == nil {
				t.Fatal("failed comparison signed off")
			}
		})
	}
}

func TestMirrorStartupPrecedesRecovery(t *testing.T) {
	var attempts atomic.Int32
	o, cfg, _ := mirrorFixture(t, func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	})
	q := openMirrorQueue(t, o, cfg)
	// Leave two real, synced packets on disk, prior to in-memory publication.
	blocks, err := q.encode(t.Context(), logdata.Tenant{}, []logdata.Row{testRow("preserve", "a")})
	if err != nil {
		t.Fatal(err)
	}
	packets, err := q.persist(logdata.Tenant{}, blocks)
	if err != nil {
		t.Fatal(err)
	}
	if err := stopQueue(q); err != nil {
		t.Fatal(err)
	}
	if len(packets) != 2 {
		t.Fatal("expected two deliveries")
	}
	contents := func() []byte {
		t.Helper()
		var b []byte
		for _, p := range packets {
			data, err := os.ReadFile(p.name)
			if err != nil {
				t.Fatal(err)
			}
			b = append(b, data...)
		}
		return b
	}
	before := contents()
	for _, failure := range []string{"drop", "ship", "shard", "metrics", "receiver", "alias", "headers", "version", "format", "control"} {
		t.Run(failure, func(t *testing.T) {
			original := cfg.Destinations
			c := cfg
			c.Destinations = append([]Destination(nil), original...)
			opt, auth := o, Auth{}
			switch failure {
			case "drop":
				c.Destinations[1].DropInvalid = true
			case "ship":
				auth.Bearer = opt.MirrorKey
			case "metrics":
				opt.MetricsKey = opt.MirrorKey
			case "receiver":
				c.Destinations[0].Bearer = opt.MirrorKey
			case "shard":
				c.Shard = true
			case "alias":
				c.Destinations[1].URL = strings.Replace(original[0].URL, "/insert/native", "/insert/multitenant/native", 1)
			case "headers":
				c.Destinations[0].Headers = http.Header{"Accountid": []string{"1"}}
			case "version":
				c.Destinations[0].URL += "?debug=1"
			case "format":
				c.Destinations[1].URL = strings.TrimSuffix(original[1].URL, "/insert/native")
			case "control":
				opt.MirrorKey = Secret{Env: "OV_CTL_MISSING"}
			}
			bad, err := opt.Open(c, auth)
			if err == nil {
				stopQueue(bad)
				t.Fatal("started with invalid settings")
			}
			if strings.Contains(err.Error(), "queued data belongs") {
				t.Fatal("read spool before rejecting invalid config")
			}
			if !bytes.Equal(before, contents()) || attempts.Load() != 0 {
				t.Fatal("touched existing packets")
			}
		})
	}
}

func TestMirrorUnexpectedAcknowledgement(t *testing.T) {
	for _, mode := range []string{"gateway", "skipped", "async", "retry", "malformed"} {
		t.Run(mode, func(t *testing.T) {
			var attempts atomic.Int32
			o, cfg, req := mirrorFixture(t, func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				if attempts.Add(1) != 1 {
					return
				}
				switch mode {
				case "gateway":
					_, _ = io.WriteString(w, "<html>accepted</html>")
				case "skipped":
					w.Header().Set("X-Open-VLogs-Skipped", "1")
				case "malformed":
					w.Header().Set("X-Open-VLogs-Skipped", "?")
				case "async":
					w.WriteHeader(http.StatusAccepted)
				case "retry":
					w.WriteHeader(http.StatusServiceUnavailable)
				}
			})
			q := openMirrorQueue(t, o, cfg)
			if err := q.Write(context.Background(), logdata.Tenant{}, []logdata.Row{testRow("uncertain", "a")}); err != nil {
				t.Fatal(err)
			}
			drain(t, q)
			if _, err := q.mirrorStep(req, req.Targets); err == nil {
				t.Fatal("accepted ambiguous success")
			}
			if mode == "retry" && attempts.Load() != 2 {
				t.Fatal("retry was lost")
			}
		})
	}
}

func TestMirrorCannotAdoptUntrackedDeliveries(t *testing.T) {
	var attempts, commits atomic.Int32
	unblock := make(chan struct{})
	release := sync.OnceFunc(func() { close(unblock) })
	o, cfg, _ := mirrorFixture(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if attempts.Add(1) == 1 {
			<-unblock
		}
		commits.Add(1)
	})
	defer release()
	// This relay has no prior tracking and may still have a POST executing.
	ordinary := openQueue(t, cfg)
	if err := ordinary.Write(t.Context(), logdata.Tenant{}, []logdata.Row{testRow("before activation", "a")}); err != nil {
		t.Fatal(err)
	}
	drain(t, ordinary)
	if err := stopQueue(ordinary); err != nil {
		t.Fatal(err)
	}
	if attempts.Load() != 2 || commits.Load() != 1 {
		t.Fatal("untracked attempt did not outlive retry")
	}
	for range 2 {
		q, err := o.Open(cfg, Auth{})
		if err == nil {
			stopQueue(q)
			t.Fatal("adopted an apparently drained spool with an outstanding request")
		}
		if !strings.Contains(err.Error(), "fresh queue") {
			t.Fatal(err)
		}
	}
	release()
	eventually(t, func() bool { return commits.Load() == 2 })
	// A fresh spool after quiescence is tracked from the first request.
	cfg.Dir = t.TempDir()
	q := openMirrorQueue(t, o, cfg)
	if err := stopQueue(q); err != nil {
		t.Fatal(err)
	}
	if u, err := Open(cfg); err == nil {
		stopQueue(u)
		t.Fatal("silently disabled tracking")
	}
	cfg.Destinations[1].URL = "http://127.0.0.1:1/insert/native"
	if changed, err := o.Open(cfg, Auth{}); err == nil {
		stopQueue(changed)
		t.Fatal("rebound tracked history to another pair")
	}
}

func TestMirrorLegacySpoolAndNewDirectory(t *testing.T) {
	o, cfg, _ := mirrorFixture(t, func(http.ResponseWriter, *http.Request) {})
	for _, name := range []string{".ovagent.lock", "other"} {
		cfg.Dir = t.TempDir()
		if err := os.WriteFile(cfg.Dir+"/"+name, nil, 0600); err != nil {
			t.Fatal(err)
		}
		q, err := o.Open(cfg, Auth{})
		if err == nil {
			stopQueue(q)
			t.Fatal("accepted non-pristine queue", name)
		}
		if !strings.Contains(err.Error(), "fresh queue") {
			t.Fatal(err)
		}
	}
	cfg.Dir = t.TempDir() + "/queue"
	q := openMirrorQueue(t, o, cfg)
	if err := stopQueue(q); err != nil {
		t.Fatal(err)
	}
	cfg.Destinations[0], cfg.Destinations[1] = cfg.Destinations[1], cfg.Destinations[0]
	openMirrorQueue(t, o, cfg)
}
