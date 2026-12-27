package collector

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func testLogID(t *testing.T, path string) string {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	id, err := fileID(info)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func TestRotationWhileAllSlotsOccupied(t *testing.T) {
	for _, empty := range []bool{false, true} {
		for _, restart := range []bool{false, true} {
			t.Run(fmt.Sprintf("empty=%t/restart=%t", empty, restart), func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "worker.log")
				cfg := fileConfig(t, path)
				cfg.MaxFiles = 1
				sink := newFileSink()
				f := openFiles(t, cfg, sink.server())
				appendFile(t, path, "A\n")
				poll(t, f)
				moveLog(t, path, path+".2")
				content := "B\n"
				if empty {
					content = ""
				}
				appendFile(t, path, content)
				id := testLogID(t, path)
				stamp := testBirth(t, path)
				sink.now = sink.now.Add(time.Second)
				if err := f.Poll(t.Context()); !errors.Is(err, errFileLimit) {
					t.Fatalf("expected file limit, got %v", err)
				}
				if len(f.active) != 1 || f.active[id] != nil {
					t.Fatalf("replacement displaced the original")
				}
				if cp, ok := f.state[id]; stamp == 0 {
					if ok {
						t.Fatal("created a waiting owner without creation time")
					}
					t.Skip("filesystem does not provide subsecond birth times")
				} else if !ok || cp.WaitingBirth != stamp || cp.Offset != 0 {
					t.Fatalf("expected creation-time checkpoint, got %+v", cp)
				}
				if empty {
					appendFile(t, path, "B\n")
				}
				moveLog(t, path, path+".1")
				appendFile(t, path, "C\n")
				if restart {
					if err := f.Shutdown(t.Context()); err != nil && !errors.Is(err, errFileLimit) {
						t.Fatal(err)
					}
					f = openFiles(t, cfg, sink.server())
				}
				for range 6 {
					pollLimited(t, f)
					sink.now = sink.now.Add(cfg.RotationWait)
				}
				sink.messages(t, "A", "B", "C")
				if cp := f.state[id]; cp.WaitingBirth != 0 || cp.Offset != 2 || cp.Anchor == "" {
					t.Errorf("creation time not replaced with fingerprint: %+v", cp)
				}
				for _, e := range sink.received {
					if e.row.Fields["file"] != path {
						t.Error("lost original filename", e)
					}
				}
			})
		}
	}
}

func TestRotationLimitRefreshesWaitingCheckpoint(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "worker.log")
	other := filepath.Join(dir, "first.log")
	cfg := fileConfig(t, path)
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	appendFile(t, path, "A\n")
	poll(t, f)
	id := testLogID(t, path)
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	cfg.MaxFiles = 1
	cfg.Rules = append([]FileRule{{Glob: other}}, cfg.Rules...)
	appendFile(t, other, "blocker\n")
	f = openFiles(t, cfg, sink.server())
	for range 8 {
		sink.now = sink.now.Add(24 * time.Hour)
		pollLimited(t, f)
	}
	if cp := f.state[id]; cp.Offset != 2 || sink.now.Sub(time.Unix(0, cp.Updated)) >= 24*time.Hour {
		t.Errorf("live checkpoint wasn't refreshed: %+v", cp)
	}
	moveLog(t, path, path+".1")
	appendFile(t, path+".1", "late\n")
	if err := os.Remove(other); err != nil {
		t.Fatal(err)
	}
	for range 4 {
		pollLimited(t, f)
		sink.now = sink.now.Add(cfg.RotationWait)
	}
	sink.messages(t, "A", "blocker", "late")
}

func TestRotationDrainedGlobStaysRetired(t *testing.T) {
	path := filepath.Join(t.TempDir(), "worker.log")
	cfg := fileConfig(t, path+"*")
	cfg.MaxFiles = 1
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	appendFile(t, path, "A\n")
	poll(t, f)
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	old := rotateFile(t, path, "")
	id := testLogID(t, path)
	f = openFiles(t, cfg, sink.server())
	poll(t, f)
	live := f.active[id]
	for range 3 {
		poll(t, f)
	}
	if f.active[id] != live || len(f.retired) != 1 {
		t.Fatal("a drained archive kept reopening the replacement")
	}
	appendFile(t, old, "late\n")
	for range 4 {
		pollLimited(t, f)
		sink.now = sink.now.Add(cfg.RotationWait)
	}
	sink.messages(t, "A", "replacement", "late")
}

func testBirth(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	return fileBirth(path, nil, info)
}

func TestRotationYieldEmptySlot(t *testing.T) {
	path := filepath.Join(t.TempDir(), "service.log")
	cfg := fileConfig(t, path)
	cfg.MaxFiles = 1
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	appendFile(t, path, "A\npart")
	poll(t, f)
	moveLog(t, path, path+".2")
	poll(t, f)
	sink.now = sink.now.Add(cfg.RotationWait)
	poll(t, f)
	appendFile(t, path, "")
	id := testLogID(t, path)
	appendFile(t, path+".2", "done\n")
	pollLimited(t, f)
	sink.messages(t, "A", "partdone")
	if stamp := testBirth(t, path); stamp == 0 {
		t.Skip("filesystem does not provide subsecond birth times")
	} else if got := f.state[id].WaitingBirth; got != stamp {
		t.Fatalf("waiting checkpoint got %d, want %d", got, stamp)
	}
	appendFile(t, path, "B\n")
	moveLog(t, path, path+".1")
	appendFile(t, path, "C\n")
	for range 5 {
		sink.now = sink.now.Add(cfg.RotationWait)
		pollLimited(t, f)
	}
	sink.messages(t, "A", "partdone", "B", "C")
}

func TestRotationWaitingBirthMismatch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	cfg := fileConfig(t, path)
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	appendFile(t, path, "other tenant\n")
	id := testLogID(t, path)
	// Simulate an inode re-used for an unrelated file after restart.
	f.state[id] = checkpoint{Path: path, Updated: sink.now.UnixNano(), WaitingBirth: 12345678901}
	moveLog(t, path, path+".1")
	appendFile(t, path, "new\n")
	poll(t, f)
	sink.messages(t, "new")
	if f.active[id] != nil {
		t.Fatal("claimed unrelated file with stale inode")
	}
}

func TestWaitingFileBudget(t *testing.T) {
	path := filepath.Join(t.TempDir(), "worker.log")
	sink := newFileSink()
	f := openFiles(t, fileConfig(t, path), sink.server())
	appendFile(t, path, "x\n")
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	id := testLogID(t, path)
	f.waitingRoom = 0
	f.noteWaiting(id, path, info, nil, sink.now)
	if _, ok := f.state[id]; ok {
		t.Fatal("new identity past capacity")
	}
	f.waitingRoom = 1
	f.cfg.StartAtEnd = true
	f.noteWaiting(id, path, info, nil, sink.now)
	if _, ok := f.state[id]; ok {
		t.Fatal("start at end must not save offset zero")
	}
	if birthNanos(1, 0) != 0 || birthNanos(0, 123) != 0 || birthNanos(1, 1e9) != 0 || birthNanos(1, 123) != 1000000123 {
		t.Fatal("invalid creation time admitted or subsecond precision lost")
	}
	f.cfg.StartAtEnd = false
	f.noteWaiting(id, path, info, nil, sink.now)
	f.noteWaiting(id, path, info, nil, sink.now)
	if testBirth(t, path) != 0 && (len(f.state) != 1 || f.waitingRoom != 0) {
		t.Fatal(f.state, f.waitingRoom)
	}
}
