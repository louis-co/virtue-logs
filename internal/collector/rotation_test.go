package collector

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func rotateFile(t *testing.T, path, pending string) string {
	t.Helper()
	old := path + ".1"
	if err := os.Rename(path, old); err != nil {
		t.Fatal(err)
	}
	appendFile(t, old, pending)
	appendFile(t, path, "replacement\n")
	return old
}

func pollLimited(t *testing.T, f *Files) {
	t.Helper()
	if err := f.Poll(t.Context()); err != nil && !errors.Is(err, errFileLimit) {
		t.Fatal(err)
	}
	if len(f.active) > f.cfg.MaxFiles || int(f.stats.Open.Load()) > f.cfg.MaxFiles {
		t.Fatalf("exceeded maxFiles with %d handles", len(f.active))
	}
}

func TestRotationIdleTail(t *testing.T) {
	for _, pattern := range []string{"app.log", "app.log*"} {
		t.Run(pattern, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "app.log")
			cfg := fileConfig(t, filepath.Join(dir, pattern))
			cfg.MaxFiles = 1
			sink := newFileSink()
			f := openFiles(t, cfg, sink.server())
			appendFile(t, path, "first\nunterminated")
			poll(t, f)
			info, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			id, err := fileID(info)
			if err != nil {
				t.Fatal(err)
			}
			cp := f.state[id]
			old := rotateFile(t, path, "")
			pollLimited(t, f)
			sink.now = sink.now.Add(cfg.RotationWait)
			appendFile(t, old, " still writing")
			pollLimited(t, f)
			sink.messages(t, "first")
			if f.active[id] == nil {
				t.Fatal("retired a growing tail")
			}
			sink.now = sink.now.Add(4 * time.Hour)
			pollLimited(t, f)
			poll(t, f)
			poll(t, f)
			sink.messages(t, "first", "replacement")
			state, err := loadCheckpoints(cfg.CheckpointsPath)
			if err != nil || state[id] != cp || cp.Offset != int64(len("first\n")) {
				t.Fatal("partial tail changed checkpoint", state[id], err)
			}
			appendFile(t, old, " done\n")
			pollLimited(t, f)
			sink.messages(t, "first", "replacement", "unterminated still writing done")
		})
	}
}

func TestRotationBacklogIsPerPath(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")
	cfg := fileConfig(t, filepath.Join(dir, "*.log"))
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	appendFile(t, path, "first\n")
	poll(t, f)
	rotateFile(t, path, strings.Repeat("old\n", 512)+"last\n")
	appendFile(t, filepath.Join(dir, "other.log"), "unrelated\n")
	poll(t, f)
	if len(sink.received) != 514 || sink.received[513].row.Fields["_msg"] != "unrelated" {
		t.Fatalf("expected one bounded batch and unrelated file, got %d rows", len(sink.received))
	}
	poll(t, f)
	sink.received = sink.received[514:]
	sink.messages(t, "last", "replacement")
}

func TestRotationRefusalAndRestart(t *testing.T) {
	for _, limit := range []int{1, 2} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "app.log")
			cfg := fileConfig(t, path)
			cfg.MaxFiles, cfg.RotationWait = limit, 0
			sink := newFileSink()
			f := openFiles(t, cfg, sink.server())
			appendFile(t, path, "first\n")
			poll(t, f)
			rotateFile(t, path, strings.Repeat("old\n", 512)+"last\n")
			pollLimited(t, f)
			if len(sink.received) != 513 {
				t.Fatalf("replacement overtook old backlog, got %d rows", len(sink.received))
			}
			sink.fail = true
			sink.now = sink.now.Add(4 * time.Hour)
			if err := f.Poll(t.Context()); !errors.Is(err, ErrFull) {
				t.Fatal(err)
			}
			if err := f.Shutdown(t.Context()); !errors.Is(err, ErrFull) {
				t.Fatal(err)
			}
			sink.fail = false
			sink.received = nil
			f = openFiles(t, cfg, sink.server())
			pollLimited(t, f)
			pollLimited(t, f)
			poll(t, f)
			sink.messages(t, "last", "replacement")
		})
	}
}

func TestRotationQueueResume(t *testing.T) {
	dst := newReceiver(t)
	dst.status.Store(429)
	target := dst.destination()
	target.MaxDiskBytes = 1024
	queue := openQueue(t, Config{Dir: t.TempDir(), Destinations: []Destination{target}})
	path := filepath.Join(t.TempDir(), "app.log")
	cfg := fileConfig(t, path)
	cfg.MaxFiles, cfg.RotationWait = 1, 0
	server := newFileSink().server()
	server.Write = queue.Write
	f := openFiles(t, cfg, server)
	const line = "pending\n"
	for i := range 32 {
		appendFile(t, path, line)
		err := f.Poll(t.Context())
		if errors.Is(err, ErrFull) {
			break
		}
		if err != nil || i == 31 {
			t.Fatalf("expected a full queue, got %v after %d lines", err, i+1)
		}
	}
	accepted := int(f.stats.Lines.Load())
	if accepted == 0 {
		t.Fatal("queue cannot hold a single line")
	}
	previous := testLogID(t, path)
	rotateFile(t, path, "")
	if err := f.Poll(t.Context()); !errors.Is(err, ErrFull) {
		t.Fatal(err)
	}
	state, err := loadCheckpoints(cfg.CheckpointsPath)
	if err != nil {
		t.Fatal(err)
	}
	if cp, ok := state[previous]; !ok || cp.Offset != int64(accepted*len(line)) {
		t.Fatal("refusal lost or advanced the old checkpoint", cp)
	}
	delete(state, previous)
	// A waiting replacement may have a creation-time identity, but a
	// failed queue write must never checkpoint any of its contents.
	if birth := testBirth(t, path); birth != 0 {
		id := testLogID(t, path)
		if cp, ok := state[id]; !ok || cp.WaitingBirth != birth || cp.Offset != 0 || cp.Anchor != "" {
			t.Fatal("unexpected waiting checkpoint", cp)
		}
		delete(state, id)
	}
	if len(state) != 0 {
		t.Fatal("unexpected extra checkpoint", state)
	}
	dst.status.Store(0)
	drain(t, queue)
	pollLimited(t, f)
	drain(t, queue)
	pollLimited(t, f)
	poll(t, f)
	drain(t, queue)
	rows := dst.read()
	if len(rows) != accepted+2 || rows[accepted].row.Fields["_msg"] != "pending" || rows[accepted+1].row.Fields["_msg"] != "replacement" {
		t.Fatalf("expected %d old rows then replacement, got %d rows", accepted+1, len(rows))
	}
}

func TestRotationWaitsForMultiline(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	cfg := fileConfig(t, path)
	cfg.MultilinePattern, cfg.RotationWait = "^[a-z]", 0
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	appendFile(t, path, "old\n  stack\n")
	poll(t, f)
	rotateFile(t, path, "")
	appendFile(t, path, "another\n")
	poll(t, f)
	sink.messages(t)
	sink.now = sink.now.Add(cfg.FlushTimeout)
	poll(t, f)
	sink.messages(t, "old\n  stack", "replacement", "another")
}

func TestRotationStaleCheckpointAtLimit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	cfg := fileConfig(t, path)
	cfg.MaxFiles = 1
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	appendFile(t, path, "old\n")
	poll(t, f)
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	old := rotateFile(t, path, "")
	if err := os.WriteFile(old, []byte("unrelated data\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg.MultilinePattern = "^[a-z]"
	f = openFiles(t, cfg, sink.server())
	poll(t, f)
	sink.now = sink.now.Add(cfg.FlushTimeout)
	poll(t, f)
	sink.messages(t, "old", "replacement")
}

func TestRotationUnreadReplacementRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	cfg := fileConfig(t, path)
	cfg.MaxFiles = 3
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	appendFile(t, path, "A\nunfinished")
	poll(t, f)
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	sink.now = sink.now.Add(time.Second)
	appendFile(t, path, "B\n")
	poll(t, f)
	sink.messages(t, "A")
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	id, err := fileID(info)
	if err != nil {
		t.Fatal(err)
	}
	state, err := loadCheckpoints(cfg.CheckpointsPath)
	if cp := state[id]; err != nil || cp.Offset != 0 || cp.PrefixBytes != 2 || cp.PrefixHash != anchorFor([]byte("B\n")) {
		t.Fatalf("unread B at discovery: %+v, %v", cp, err)
	}
	if err := os.Rename(path, path+".2"); err != nil {
		t.Fatal(err)
	}
	sink.now = sink.now.Add(time.Second)
	appendFile(t, path, "C\n")
	poll(t, f)
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	sink.messages(t, "A")
	appendFile(t, path+".2", "late B\n")
	f = openFiles(t, cfg, sink.server())
	poll(t, f)
	sink.now = sink.now.Add(cfg.RotationWait)
	poll(t, f)
	poll(t, f)
	sink.messages(t, "A", "B", "late B", "C")
	for _, r := range sink.received {
		if r.row.Fields["file"] != path {
			t.Fatal("lost rotation identity", r.row.Fields)
		}
	}
}

func TestRotationZeroOffsetRetirement(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	cfg := fileConfig(t, path+"*")
	cfg.MaxFiles = 1
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	appendFile(t, path, "unfinished")
	poll(t, f)
	old := rotateFile(t, path, "")
	pollLimited(t, f)
	sink.now = sink.now.Add(cfg.RotationWait)
	pollLimited(t, f)
	poll(t, f)
	sink.messages(t, "replacement")
	appendFile(t, old, " completed\n")
	appendFile(t, path, "live\n")
	for range 4 {
		sink.now = sink.now.Add(2 * cfg.RotationWait)
		pollLimited(t, f)
	}
	sink.messages(t, "replacement", "unfinished completed", "live")
	for _, r := range sink.received {
		if r.row.Fields["file"] != path {
			t.Fatal("old file claimed its own slot", r.row.Fields)
		}
	}
}

func TestRotationUnreadIdentityChecks(t *testing.T) {
	for _, mode := range []string{"rewritten", "empty", "excluded", "compressed", "hidden"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "app.log")
			old := path + ".1"
			cfg := fileConfig(t, path)
			switch mode {
			case "excluded":
				cfg.Rules[0].ExcludeGlob = old
			case "compressed":
				old += ".gz"
			case "hidden":
				old = filepath.Join(filepath.Dir(path), ".hidden")
			}
			cfg.MaxFiles = 1
			sink := newFileSink()
			f := openFiles(t, cfg, sink.server())
			initial := "unfinished"
			if mode == "empty" {
				initial = ""
			}
			appendFile(t, path, initial)
			poll(t, f)
			if err := f.Shutdown(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(path, old); err != nil {
				t.Fatal(err)
			}
			if mode == "rewritten" {
				if err := os.WriteFile(old, []byte("unrelated data"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			appendFile(t, old, " done\n")
			appendFile(t, path, "live\n")
			f = openFiles(t, cfg, sink.server())
			poll(t, f)
			sink.messages(t, "live")
		})
	}
}

func TestRotationInitiallyEmptyTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	cfg := fileConfig(t, path)
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	appendFile(t, path, "")
	poll(t, f)
	appendFile(t, path, "partial")
	poll(t, f)
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	rotateFile(t, path, " line\n")
	f = openFiles(t, cfg, sink.server())
	poll(t, f)
	sink.messages(t, "partial line", "replacement")
}

func TestRotationUnreadPodExclusion(t *testing.T) {
	cfg := fileConfig(t, "")
	cfg.Pod = &PodConfig{Root: t.TempDir(), Offline: true, NodeName: "worker"}
	path := filepath.Join(cfg.Pod.Root, "apps_cart_abc/web/0.log")
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	appendFile(t, path, "2026-08-03T12:00:00Z stdout F partial")
	poll(t, f)
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	appendFile(t, path+".1", " complete\n")
	cfg.Pod.ExcludeFilter = "kubernetes.pod_namespace:=apps"
	f = openFiles(t, cfg, sink.server())
	poll(t, f)
	sink.messages(t)
	if len(f.active) != 0 {
		t.Fatal("recovered an excluded pod")
	}
}
