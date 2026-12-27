package collector

import (
	"crypto/rand"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestFilePauseReasons(t *testing.T) {
	private := rand.Text()
	f := &Files{protocol: "file"}
	var hints []string
	f.cfg.StatusChange = func(source, hint string) { hints = append(hints, source+" "+hint) }
	q := &Queue{}
	s := newFileSink().server()
	h, err := Handler(q, s, Auth{}, f)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		err  error
		want *pauseReason
	}{
		{nil, nil},
		{&os.PathError{Op: "open", Path: private, Err: os.ErrPermission}, logAccess},
		{errors.Join(positions, &os.PathError{Op: "open", Path: private, Err: os.ErrPermission}), positions},
		{fmt.Errorf("%s: %w", private, errFileLimit), openLimit},
		{ErrFull, queueFull},
		{podDiscovery, podDiscovery},
		{errors.New(private), fileIO},
		{nil, nil},
	} {
		before := len(hints)
		for range 2 {
			f.reportStatus(tc.err)
		}
		if tc.want != f.stats.paused.Load() {
			t.Fatalf("got %v, want %v", f.stats.paused.Load(), tc.want)
		}
		want := []string{}
		metric := "none\"} 0"
		code := 200
		if tc.want != nil {
			want = append(want, "file "+tc.want.hint)
			metric = tc.want.code + "\"} 1"
			code = 503
		} else if before != 0 {
			want = append(want, "file ")
		}
		if !slices.Equal(hints[before:], want) || strings.Contains(strings.Join(hints, ","), private) {
			t.Fatal("missing, repeated, or unredacted status transition")
		}
		report := string((RelayOptions{}).Report(q, s, nil, f))
		if strings.Contains(report, private) || !strings.Contains(report, `ovagent_collector_paused{source="file",reason="`+metric+"\n") {
			t.Fatal("missing or unredacted collector pause gauge")
		}
		for path, status := range map[string]int{"/ready": code, "/insert/ready": code, "/health": 200} {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
			if rec.Code != status || strings.Contains(rec.Body.String(), private) {
				t.Fatalf("probe %s returned %d", path, rec.Code)
			}
		}
	}
}

func TestPodDiscoveryPauseAndRecovery(t *testing.T) {
	const tokenEnv = "OV_TEST_POD_RELOAD"
	key := rand.Text()
	t.Setenv(tokenEnv, key)
	var allow atomic.Bool
	api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !allow.Load() || r.Header.Get("Authorization") != "Bearer "+key {
			http.Error(w, "untrusted body", http.StatusForbidden)
			return
		}
		fmt.Fprint(w, `{"items":[{"metadata":{"name":"cart","namespace":"apps","uid":"abc"},"spec":{"nodeName":"worker"}}]}`)
	}))
	defer api.Close()
	root := t.TempDir()
	appendFile(t, filepath.Join(root, "apps_cart_abc/api/0.log"), "2026-08-20T12:00:01Z stdout F recovered\n")
	cfg := fileConfig(t, "")
	cfg.Pod = &PodConfig{Root: root, APIServer: api.URL, CAFile: testCA(t, api), NodeName: "worker", Bearer: Secret{Env: tokenEnv}}
	cfg.PollInterval, cfg.RefreshInterval = 5*time.Millisecond, 45*time.Millisecond
	hints := make(chan string, 8)
	cfg.StatusChange = func(_ string, hint string) {
		select {
		case hints <- hint:
		default:
			t.Error("unbounded status messages")
		}
	}
	f, rows, stop := runPodReader(t, cfg)
	defer stop()
	wait := func(want string) {
		t.Helper()
		select {
		case got := <-hints:
			if got != want {
				t.Error("wrong status hint")
			}
		case <-time.After(3 * time.Second):
			t.Fatal("status transition timed out")
		}
	}
	wait(podDiscovery.hint)
	eventually(t, func() bool { return f.stats.Failures.Load() >= 4 })
	if f.stats.paused.Load() != podDiscovery || len(hints) != 0 || len(rows) != 0 {
		t.Fatal("pause was not stable between discovery passes")
	}
	allow.Store(true)
	wait("")
	select {
	case r := <-rows:
		if r.Fields["_msg"] != "recovered" {
			t.Fatal("unexpected recovered row")
		}
	case <-time.After(time.Second):
		t.Fatal("paused row was lost")
	}
	if f.stats.paused.Load() != nil {
		t.Fatal("input still paused after recovery")
	}
}
