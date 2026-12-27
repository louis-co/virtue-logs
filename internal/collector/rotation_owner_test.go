package collector

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// A rotation can match a sibling rule even when that rule excludes the
// live filename. The old bytes belong to the original tenant, regardless
// of rule order or when the agent restarts.
func TestRotationSiblingOwners(t *testing.T) {
	for _, mode := range []string{"exclude-live", "different-globs", "explicit-handoff"} {
		for _, reverse := range []bool{false, true} {
			for _, restart := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/reverse=%v/restart=%v", mode, reverse, restart), func(t *testing.T) {
					path := filepath.Join(t.TempDir(), "audit.log")
					old := filepath.Join(filepath.Dir(path), "audit-20261226.log")
					cfg := fileConfig(t, path)
					cfg.Rules[0].Tenant.Account = 7
					cfg.Rules[0].ExtraFields = map[string]string{"source": "audit"}
					archive := FileRule{Glob: old, ExtraFields: map[string]string{"source": "general"}}
					archive.Tenant.Account = 8
					if mode == "exclude-live" {
						archive.Glob = filepath.Join(filepath.Dir(path), "*.log")
						archive.ExcludeGlob = path
					}
					// Only an exclusion on the original rule hands off
					// unread bytes. Already accepted bytes never move.
					if mode == "explicit-handoff" {
						cfg.Rules[0].ExcludeGlob = old
					}
					cfg.Rules = append(cfg.Rules, archive)
					if reverse {
						slices.Reverse(cfg.Rules)
					}
					sink := newFileSink()
					f := openFiles(t, cfg, sink.server())
					appendFile(t, path, "prior\n")
					poll(t, f)
					if restart {
						if err := f.Shutdown(t.Context()); err != nil {
							t.Fatal(err)
						}
					}
					moveLog(t, path, old)
					appendFile(t, old, "late\n")
					if restart {
						f = openFiles(t, cfg, sink.server())
					}
					poll(t, f)
					sink.now = sink.now.Add(2 * cfg.RotationWait)
					poll(t, f)
					if mode != "explicit-handoff" && len(f.active) != 0 {
						t.Error("rotated handle never retired")
					}
					if err := f.Shutdown(t.Context()); err != nil {
						t.Fatal(err)
					}
					f = openFiles(t, cfg, sink.server())
					poll(t, f)
					appendFile(t, old, "later\n")
					poll(t, f)
					for _, e := range sink.received {
						expected := path
						source := "audit"
						account := uint32(7)
						if mode == "explicit-handoff" && e.row.Fields["_msg"] != "prior" {
							expected, source, account = old, "general", 8
						}
						if e.tenant.Account != account || e.row.Fields["file"] != expected || e.row.Fields["source"] != source {
							t.Errorf("message %q routed to %v, file %q, source %q", e.row.Fields["_msg"], e.tenant, e.row.Fields["file"], e.row.Fields["source"])
						}
					}
					sink.messages(t, "prior", "late", "later")
				})
			}
		}
	}
}

func TestRotationHardLinkKeepsLiveName(t *testing.T) {
	live := filepath.Join(t.TempDir(), "z.log")
	alias := filepath.Join(filepath.Dir(live), "a.log")
	cfg := fileConfig(t, alias)
	cfg.Rules[0].Tenant.Account = 7
	cfg.Rules = append(cfg.Rules, FileRule{Glob: live})
	cfg.Rules[1].Tenant.Account = 8
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	appendFile(t, live, "live\n")
	poll(t, f)
	if err := os.Link(live, alias); err != nil {
		t.Fatal(err)
	}
	appendFile(t, live, "new\n")
	poll(t, f)
	sink.now = sink.now.Add(2 * cfg.RotationWait)
	poll(t, f)
	sink.messages(t, "live", "new")
	if len(f.active) != 1 || f.stats.Rotations.Load() != 0 {
		t.Fatal("live file mistaken for rotation")
	}
	for _, e := range sink.received {
		if e.tenant.Account != 8 || e.row.Fields["file"] != live {
			t.Fatal("alias changed the live owner", e)
		}
	}
}
