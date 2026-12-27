package collector

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func moveLog(t *testing.T, from, to string) {
	t.Helper()
	if err := os.Rename(from, to); err != nil {
		t.Fatal(err)
	}
}

func TestRotationYieldUnreadSlot(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart=%t", restart), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "app.log")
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
			if len(f.active) != 0 {
				t.Fatal("partial tail did not retire")
			}

			appendFile(t, path, "B\n")
			appendFile(t, path+".2", "done\n")
			pollLimited(t, f)
			sink.messages(t, "A", "partdone")
			state, err := loadCheckpoints(cfg.CheckpointsPath)
			if err != nil || len(state) != 2 {
				t.Fatal(state, err)
			}
			info, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			id, err := fileID(info)
			if err != nil {
				t.Fatal(err)
			}
			if cp := state[id]; cp.Offset != 0 || cp.PrefixBytes != 2 || cp.PrefixHash != anchorFor([]byte("B\n")) {
				t.Errorf("wrong unread replacement checkpoint: %+v", cp)
			}
			moveLog(t, path, path+".1")
			appendFile(t, path, "C\n")
			if restart {
				if err := f.Shutdown(t.Context()); err != nil && !errors.Is(err, errFileLimit) {
					t.Fatal(err)
				}
				f = openFiles(t, cfg, sink.server())
			}
			for range 5 {
				sink.now = sink.now.Add(cfg.RotationWait)
				pollLimited(t, f)
			}
			sink.messages(t, "A", "partdone", "B", "C")
		})
	}
}

func TestRotationOverlappingRules(t *testing.T) {
	for _, restart := range []bool{false, true} {
		for _, slots := range []int{1, 2} {
			t.Run(fmt.Sprintf("restart=%t/slots=%d", restart, slots), func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "app.log")
				cfg := fileConfig(t, path)
				cfg.MaxFiles = slots
				cfg.Rules[0].ExtraFields = map[string]string{"source": "original"}
				cfg.Rules[0].Tenant.Account = 1
				cfg.Rules = append(cfg.Rules, FileRule{Glob: path + "*", ExtraFields: map[string]string{"source": "archive"}})
				cfg.Rules[1].Tenant.Account = 2
				sink := newFileSink()
				f := openFiles(t, cfg, sink.server())
				appendFile(t, path, "A\n")
				poll(t, f)
				if restart {
					if err := f.Shutdown(t.Context()); err != nil {
						t.Fatal(err)
					}
				}
				rotateFile(t, path, "late\n")
				if restart {
					f = openFiles(t, cfg, sink.server())
				}
				for range 4 {
					pollLimited(t, f)
					sink.now = sink.now.Add(cfg.RotationWait)
				}
				sink.messages(t, "A", "late", "replacement")
				for _, event := range sink.received {
					if event.row.Fields["file"] != path || event.row.Fields["source"] != "original" || event.tenant.Account != 1 {
						t.Fatal("lost original rule", event)
					}
				}
			})
		}
	}
}

func TestRotationRuleFallback(t *testing.T) {
	for _, mode := range []string{"stale", "excluded", "separate"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "app.log")
			old := path + ".1"
			cfg := fileConfig(t, path)
			cfg.Rules = append(cfg.Rules, FileRule{Glob: path + "*", ExtraFields: map[string]string{"source": "archive"}})
			cfg.Rules[1].Tenant.Account = 2
			switch mode {
			case "excluded":
				cfg.Rules[0].ExcludeGlob = old
			case "separate":
				cfg.Rules[1].Glob = old
			}
			sink := newFileSink()
			f := openFiles(t, cfg, sink.server())
			appendFile(t, path, "A\n")
			poll(t, f)
			if err := f.Shutdown(t.Context()); err != nil {
				t.Fatal(err)
			}
			moveLog(t, path, old)
			if mode == "stale" {
				if err := os.Truncate(old, 0); err != nil {
					t.Fatal(err)
				}
			}
			appendFile(t, old, "archive\n")
			f = openFiles(t, cfg, sink.server())
			poll(t, f)
			sink.messages(t, "A", "archive")
			last := sink.received[len(sink.received)-1]
			if mode == "separate" {
				// A different glob alone cannot transfer an established
				// log to the archive tenant, even across a restart.
				if last.row.Fields["file"] != path || last.row.Fields["source"] != "" || last.tenant != cfg.Rules[0].Tenant {
					t.Fatal("separate rule took over a rotation", last)
				}
				return
			}
			if last.row.Fields["_msg"] != "archive" || last.row.Fields["file"] != old || last.row.Fields["source"] != "archive" || last.tenant.Account != 2 {
				t.Fatal("did not use matching archive rule", last)
			}
		})
	}
}

func TestRotationIdleLiveCheckpoint(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	cfg := fileConfig(t, path)
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	appendFile(t, path, "A\n")
	poll(t, f)
	for range 8 {
		sink.now = sink.now.Add(24 * time.Hour)
		poll(t, f)
	}
	state, err := loadCheckpoints(cfg.CheckpointsPath)
	if err != nil || len(state) != 1 {
		t.Fatal(state, err)
	}
	for _, cp := range state {
		if cp.Offset != 2 || sink.now.Sub(time.Unix(0, cp.Updated)) >= 24*time.Hour {
			t.Fatal("quiet file checkpoint was not refreshed", cp)
		}
	}
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	rotateFile(t, path, "offline\n")
	f = openFiles(t, cfg, sink.server())
	poll(t, f)
	sink.messages(t, "A", "offline", "replacement")
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path + ".1"); err != nil {
		t.Fatal(err)
	}
	sink.now = sink.now.Add(8 * 24 * time.Hour)
	f = openFiles(t, cfg, sink.server())
	poll(t, f)
	state, err = loadCheckpoints(cfg.CheckpointsPath)
	if err != nil || len(state) != 1 {
		t.Fatal("missing rotation did not expire", state, err)
	}
	sink.messages(t, "A", "offline", "replacement")
}

func TestRotationDiscoveryOrder(t *testing.T) {
	for _, pattern := range []string{"app.log", "app.log*"} {
		for _, slots := range []int{1, 3} {
			t.Run(fmt.Sprintf("%s/slots=%d", pattern, slots), func(t *testing.T) {
				dir := t.TempDir()
				path := filepath.Join(dir, "app.log")
				cfg := fileConfig(t, filepath.Join(dir, pattern))
				cfg.MaxFiles = 3
				sink := newFileSink()
				sink.fail = true
				f := openFiles(t, cfg, sink.server())
				// All three discovery passes share the same clock tick. Directory
				// order after restart is C, B, A.
				for _, line := range []string{"A", "B", "C"} {
					if line == "C" {
						moveLog(t, path+".1", path+".2")
					}
					if line != "A" {
						moveLog(t, path, path+".1")
					}
					appendFile(t, path, line+"\n")
					if err := f.Poll(t.Context()); !errors.Is(err, ErrFull) {
						t.Fatal(err)
					}
				}
				if err := f.Shutdown(t.Context()); !errors.Is(err, ErrFull) {
					t.Fatal(err)
				}
				sink.fail = false
				cfg.MaxFiles = slots
				f = openFiles(t, cfg, sink.server())
				if slots == 3 {
					poll(t, f)
				} else {
					for range 5 {
						pollLimited(t, f)
						sink.now = sink.now.Add(cfg.RotationWait)
					}
				}
				sink.messages(t, "A", "B", "C")
			})
		}
	}
}

func TestRotationEmptyBroadGlobRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	cfg := fileConfig(t, path+"*")
	cfg.MaxFiles = 1
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	appendFile(t, path, "")
	poll(t, f)
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	rotateFile(t, path, "")
	f = openFiles(t, cfg, sink.server())
	for range 3 {
		pollLimited(t, f)
		sink.now = sink.now.Add(cfg.RotationWait)
	}
	sink.messages(t, "replacement")
}
