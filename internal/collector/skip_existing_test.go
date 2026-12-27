package collector

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestSkipExistingStartModes(t *testing.T) {
	for _, mode := range []string{"default", "skipExisting", "startAtEnd"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			cfg := fileConfig(t, filepath.Join(dir, "*.log"))
			cfg.SkipExisting, cfg.StartAtEnd = mode == "skipExisting", mode == "startAtEnd"
			path := filepath.Join(dir, "app.log")
			appendFile(t, path, "history\n")
			sink := newFileSink()
			f := openFiles(t, cfg, sink.server())
			poll(t, f)
			appendFile(t, path, "append\n")
			poll(t, f)
			appendFile(t, filepath.Join(dir, "new.log"), "new\n")
			poll(t, f)
			rotateFile(t, path, "late\n")
			poll(t, f)
			if err := f.Shutdown(t.Context()); err != nil {
				t.Fatal(err)
			}
			appendFile(t, filepath.Join(dir, "offline.log"), "offline\n")
			f = openFiles(t, cfg, sink.server())
			poll(t, f)
			appendFile(t, path, "resumed\n")
			poll(t, f)
			switch mode {
			case "default":
				sink.messages(t, "history", "append", "new", "late", "replacement", "offline", "resumed")
			case "skipExisting":
				sink.messages(t, "append", "new", "late", "replacement", "offline", "resumed")
			case "startAtEnd":
				sink.messages(t, "append", "late", "resumed")
			}
		})
	}
}

func TestSkipExistingEmptyDiscovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "future.log")
	cfg := fileConfig(t, path)
	cfg.SkipExisting = true
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(cfg.CheckpointsPath); !os.IsNotExist(err) {
		t.Fatal("shutdown before discovery sealed the snapshot", err)
	}
	f = openFiles(t, cfg, sink.server())
	poll(t, f)
	if state, err := loadCheckpoints(cfg.CheckpointsPath); err != nil || state == nil || len(state) != 0 {
		t.Fatalf("empty discovery not durable: %#v, %v", state, err)
	}
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	appendFile(t, path, "first\n")
	f = openFiles(t, cfg, sink.server())
	poll(t, f)
	sink.messages(t, "first")
}

func TestSkipExistingIncompleteDiscovery(t *testing.T) {
	for _, problem := range []string{"limit", "missing", "symlink"} {
		t.Run(problem, func(t *testing.T) {
			dir := t.TempDir()
			path, root := filepath.Join(dir, "a.log"), filepath.Join(dir, "other")
			cfg := fileConfig(t, path)
			cfg.SkipExisting = true
			cfg.Rules = append(cfg.Rules, FileRule{Glob: filepath.Join(root, "*.log")})
			appendFile(t, path, "history\n")
			switch problem {
			case "limit":
				cfg.MaxFiles = 1
				appendFile(t, filepath.Join(root, "b.log"), "other\n")
			case "symlink":
				if err := os.Symlink(t.TempDir(), root); err != nil {
					t.Fatal(err)
				}
			}
			sink := newFileSink()
			f := openFiles(t, cfg, sink.server())
			err := f.Poll(t.Context())
			if err == nil || problem == "limit" && !errors.Is(err, errFileLimit) {
				t.Fatal("incomplete scan succeeded or wrong error", err)
			}
			appendFile(t, path, "before retry\n")
			if _, err := f.scan(t.Context(), false, false); err == nil {
				t.Fatal("poll between discoveries cleared pause")
			}
			if len(f.active) != 0 || len(f.state) != 0 || f.dirty {
				t.Fatal("retained partial scan")
			}
			if err := f.Shutdown(t.Context()); err == nil {
				t.Fatal("shutdown lost discovery failure")
			}
			if _, err := os.Stat(cfg.CheckpointsPath); !os.IsNotExist(err) {
				t.Fatal("saved incomplete snapshot", err)
			}
			f = openFiles(t, cfg, sink.server())
			if err := f.Poll(t.Context()); err == nil {
				t.Fatal("restart incorrectly marked initialized")
			}
			switch problem {
			case "limit":
				if err := os.Remove(filepath.Join(root, "b.log")); err != nil {
					t.Fatal(err)
				}
			case "symlink":
				if err := os.Remove(root); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.MkdirAll(root, 0700); err != nil {
				t.Fatal(err)
			}
			poll(t, f)
			appendFile(t, path, "after retry\n")
			poll(t, f)
			sink.messages(t, "after retry")
		})
	}
}

func TestSkipExistingFailedSaveKeepsBoundary(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.log")
	cfg := fileConfig(t, path)
	cfg.SkipExisting = true
	appendFile(t, path, "old\n")
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	// Fail the atomic rename after the initial discovery.
	if err := os.Mkdir(cfg.CheckpointsPath, 0700); err != nil {
		t.Fatal(err)
	}
	if err := f.Poll(t.Context()); !errors.Is(err, positions) {
		t.Fatal(err)
	}
	appendFile(t, path, "new\n")
	if _, err := f.scan(t.Context(), false, false); !errors.Is(err, positions) {
		t.Fatal(err)
	}
	sink.messages(t)
	if err := os.Remove(cfg.CheckpointsPath); err != nil {
		t.Fatal(err)
	}
	poll(t, f)
	sink.messages(t, "new")
}

func TestSkipExistingRotationAcrossRestart(t *testing.T) {
	for _, initial := range []string{"old\n", ""} {
		t.Run(fmt.Sprintf("initialBytes=%d", len(initial)), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "a.log")
			cfg := fileConfig(t, path)
			cfg.SkipExisting, cfg.MaxFiles = true, 1
			appendFile(t, path, initial)
			if initial == "" && testBirth(t, path) == 0 {
				t.Skip("empty rotation needs subsecond creation times")
			}
			sink := newFileSink()
			f := openFiles(t, cfg, sink.server())
			poll(t, f)
			if err := f.Shutdown(t.Context()); err != nil {
				t.Fatal(err)
			}
			rotateFile(t, path, "late\n")
			f = openFiles(t, cfg, sink.server())
			for range 3 {
				pollLimited(t, f)
				sink.now = sink.now.Add(cfg.RotationWait)
			}
			sink.messages(t, "late", "replacement")
		})
	}
}

func TestSkipExistingLegacyCheckpoint(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "a.log")
	cfg := fileConfig(t, filepath.Join(dir, "*.log"))
	appendFile(t, path, "prior\n")
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	poll(t, f)
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	cfg.SkipExisting = true
	appendFile(t, filepath.Join(dir, "new.log"), "new\n")
	f = openFiles(t, cfg, sink.server())
	poll(t, f)
	appendFile(t, path, "resumed\n")
	poll(t, f)
	sink.messages(t, "prior", "new", "resumed")
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "new.log")); err != nil {
		t.Fatal(err)
	}
	sink.now = sink.now.Add(8 * 24 * time.Hour)
	f = openFiles(t, cfg, sink.server())
	poll(t, f)
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	appendFile(t, path, "after expiry\n")
	f = openFiles(t, cfg, sink.server())
	poll(t, f)
	sink.messages(t, "prior", "new", "resumed", "after expiry")
}

func TestSkipExistingFailedPodList(t *testing.T) {
	const key = "OVAGENT_TEST_SKIP_PODS"
	t.Setenv(key, "synthetic")
	var allowed atomic.Bool
	api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !allowed.Load() {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		fmt.Fprint(w, `{"items":[{"metadata":{"name":"cart","namespace":"apps","uid":"abc"},"spec":{"nodeName":"worker"}}]}`)
	}))
	defer api.Close()
	cfg := fileConfig(t, "")
	cfg.SkipExisting = true
	cfg.Pod = &PodConfig{Root: t.TempDir(), APIServer: api.URL, CAFile: testCA(t, api), NodeName: "worker", Bearer: Secret{Env: key}}
	path := filepath.Join(cfg.Pod.Root, "apps_cart_abc/web/0.log")
	const frame = "2026-08-20T12:00:00Z stdout F "
	appendFile(t, path, frame+"old\n")
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	if err := f.Poll(t.Context()); !errors.Is(err, podDiscovery) {
		t.Fatal(err)
	}
	if _, err := os.Stat(cfg.CheckpointsPath); !os.IsNotExist(err) {
		t.Fatal("failed list sealed discovery", err)
	}
	allowed.Store(true)
	poll(t, f)
	appendFile(t, path, frame+"new\n")
	poll(t, f)
	sink.messages(t, "new")
}

func TestSkipExistingPodRestart(t *testing.T) {
	cfg := fileConfig(t, "")
	cfg.Pod = &PodConfig{Root: t.TempDir(), Offline: true}
	cfg.SkipExisting = true
	const frame = "2026-08-20T12:00:00Z stdout F "
	path := filepath.Join(cfg.Pod.Root, "apps_cart_abc/web/0.log")
	appendFile(t, path, frame+"history\n")
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	poll(t, f)
	appendFile(t, path, frame+"live\n")
	poll(t, f)
	appendFile(t, filepath.Join(cfg.Pod.Root, "apps_cart_abc/worker/0.log"), frame+"worker\n")
	poll(t, f)
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	// Even a new restart with the same initial bytes and device/inode
	// must be authorized and read as its own container.
	restarted := filepath.Join(filepath.Dir(path), "1.log")
	moveLog(t, path, restarted)
	f = openFiles(t, cfg, sink.server())
	poll(t, f)
	sink.messages(t, "live", "worker", "history", "live")
	if got := sink.received[2].row.Fields["kubernetes.container_restart_count"]; got != "1" {
		t.Fatalf("wrong pod restart %q", got)
	}
}

func TestSkipExistingDocker(t *testing.T) {
	cfg, link, target := dockerFixture(t)
	cfg.SkipExisting = true
	dockerLink(t, link, target)
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	poll(t, f)
	appendFile(t, target, dockerLine("live"))
	poll(t, f)
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	moveLog(t, target, target+".1")
	appendFile(t, target, dockerLine("replacement"))
	f = openFiles(t, cfg, sink.server())
	poll(t, f)
	sink.messages(t, "live", "replacement")
}

func TestSkipExistingReusedInode(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	cfg := fileConfig(t, path)
	cfg.SkipExisting = true
	appendFile(t, path, "same\n")
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	poll(t, f)
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	state, err := loadCheckpoints(cfg.CheckpointsPath)
	if err != nil {
		t.Fatal(err)
	}
	id := testLogID(t, path)
	cp := state[id]
	if testBirth(t, path) == 0 {
		t.Skip("filesystem has no subsecond creation times")
	}
	if cp.Birth != testBirth(t, path) {
		t.Fatal("missing file identity")
	}
	// Simulate the previous occupant with an identical prefix.
	cp.Birth -= int64(time.Second)
	state[id] = cp
	if err := saveCheckpoints(cfg.CheckpointsPath, state); err != nil {
		t.Fatal(err)
	}
	appendFile(t, path, "more\n")
	f = openFiles(t, cfg, sink.server())
	poll(t, f)
	sink.messages(t, "same", "more")
}

func TestSkipExistingInvalidConfigAndState(t *testing.T) {
	cfg := fileConfig(t, filepath.Join(t.TempDir(), "*.log"))
	sink := newFileSink()
	cfg.StartAtEnd, cfg.SkipExisting = true, true
	if f, err := NewFiles(cfg, sink.server()); err == nil {
		f.Shutdown(t.Context())
		t.Fatal("accepted conflicting file modes")
	}
	cfg.StartAtEnd = false
	for _, raw := range []string{"", "{", `{"version":2,"files":{}}`, `{"version":1,"files":null}`, `{"version":1,"files":{"a:b":{"path":"/a","birth_ns":-1}}}`} {
		if err := os.WriteFile(cfg.CheckpointsPath, []byte(raw), 0600); err != nil {
			t.Fatal(err)
		}
		if f, err := NewFiles(cfg, sink.server()); err == nil {
			f.Shutdown(t.Context())
			t.Fatal("accepted corrupt checkpoint", raw)
		}
	}
	if err := os.Remove(cfg.CheckpointsPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(cfg.CheckpointsPath+".absent", cfg.CheckpointsPath); err != nil {
		t.Fatal(err)
	}
	if f, err := NewFiles(cfg, sink.server()); err == nil {
		f.Shutdown(t.Context())
		t.Fatal("treated dangling checkpoint symlink as fresh")
	}
}
