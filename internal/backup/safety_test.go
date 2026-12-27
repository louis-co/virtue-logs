package backup

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

type member struct {
	hdr  tar.Header
	data []byte
}

func changeArchive(t *testing.T, raw []byte, change func([]member)) []byte {
	t.Helper()
	reader := tar.NewReader(bytes.NewReader(raw))
	var members []member
	for {
		h, err := reader.Next()
		if err == io.EOF {
			break
		}
		check(t, err)
		buf, err := io.ReadAll(reader)
		check(t, err)
		members = append(members, member{*h, buf})
	}
	change(members)
	members[1].data = checksum(members[0].data)
	var out bytes.Buffer
	w := tar.NewWriter(&out)
	for _, m := range members {
		m.hdr.Size = int64(len(m.data))
		check(t, w.WriteHeader(&m.hdr))
		_, err := w.Write(m.data)
		check(t, err)
	}
	check(t, w.Close())
	return out.Bytes()
}

func TestInvalidArchivesNeverPublish(t *testing.T) {
	o, _ := makeBackup(t)
	raw, err := os.ReadFile(o.Archive)
	check(t, err)
	cases := map[string][]byte{
		"empty":           nil,
		"truncated":       raw[:len(raw)-1],
		"missing trailer": raw[:len(raw)-1024],
		"trailing block":  append(slices.Clone(raw), make([]byte, 512)...),
		"header":          slices.Clone(raw),
		"metadata":        slices.Clone(raw),
		"padding":         slices.Clone(raw),
		"end marker":      slices.Clone(raw),
	}
	cases["header"][25] ^= 1
	cases["metadata"][521] ^= 1
	cases["padding"][len(raw)-1025] ^= 1
	cases["end marker"][len(raw)-1] ^= 1
	for test, change := range map[string]func([]member){
		"parent traversal": func(m []member) { m[2].hdr.Name = "../escape" },
		"absolute":         func(m []member) { m[3].hdr.Name = "/outside" },
		"duplicate":        func(m []member) { m[4].hdr.Name = m[3].hdr.Name },
		"symlink": func(m []member) {
			m[3].hdr.Typeflag = tar.TypeSymlink
			m[3].hdr.Linkname = "../../../other"
			m[3].data = nil
		},
		"hardlink": func(m []member) { m[4].hdr.Typeflag = tar.TypeLink; m[4].hdr.Linkname = m[3].hdr.Name; m[4].data = nil },
		"unexpected PAX": func(m []member) {
			m[3].hdr.Format = tar.FormatPAX
			m[3].hdr.PAXRecords = map[string]string{"example.key": "value"}
		},
		"bad embedded archive path": func(m []member) {
			m[0].data = bytes.Replace(m[0].data, []byte("manifest.json"), []byte("../escape.ovl"), 1)
		},
		"unknown version": func(m []member) {
			m[0].data = bytes.Replace(m[0].data, []byte("\"version\":1"), []byte("\"version\":2"), 1)
		},
		"bad day":               func(m []member) { m[0].data = bytes.Replace(m[0].data, []byte("20260511"), []byte("20260230"), 1) },
		"count mismatch":        func(m []member) { m[0].data = bytes.Replace(m[0].data, []byte("\"rows\":4"), []byte("\"rows\":3"), 1) },
		"unselected corruption": func(m []member) { m[3].data[0] ^= 1 },
		"forged part checksum": func(m []member) {
			m[3].data[0] ^= 1
			var table manifest
			check(t, json.Unmarshal(m[0].data, &table))
			table.Partitions[0].Files[1].Sum = sumBytes(m[3].data)
			m[0].data, err = json.Marshal(table)
			check(t, err)
		},
		"forged storage manifest": func(m []member) {
			var table manifest
			check(t, json.Unmarshal(m[0].data, &table))
			var day dayManifest
			check(t, json.Unmarshal(m[2].data, &day))
			day.Parts[0] = day.Parts[1]
			m[2].data, err = json.Marshal(day)
			check(t, err)
			table.Partitions[0].Files[0].Sum = sumBytes(m[2].data)
			table.Partitions[0].Files[0].Size = int64(len(m[2].data))
			m[0].data, err = json.Marshal(table)
			check(t, err)
		},
	} {
		cases[test] = changeArchive(t, raw, change)
	}
	for test, data := range cases {
		t.Run(test, func(t *testing.T) {
			dir := t.TempDir()
			opt := Options{Archive: filepath.Join(dir, "bad.tar"), Prefix: "20260512"}
			check(t, os.WriteFile(opt.Archive, data, 0600))
			if _, err := Verify(t.Context(), opt); err == nil {
				t.Fatal("verification succeeded")
			}
			if _, err := Restore(t.Context(), opt, filepath.Join(dir, "restored")); err == nil {
				t.Fatal("restore succeeded")
			}
			children, err := os.ReadDir(dir)
			check(t, err)
			if len(children) != 1 || children[0].Name() != "bad.tar" {
				t.Fatal("unexpected writes", children)
			}
		})
	}
}

func TestTargetAndInputProtection(t *testing.T) {
	o, _ := makeBackup(t)
	dir := t.TempDir()
	o.ExpectedSHA256 = strings.Repeat("0", 64)
	if _, err := Restore(t.Context(), o, filepath.Join(dir, "bad-sum")); err == nil {
		t.Fatal("bad external digest")
	}
	o.ExpectedSHA256 = ""
	o.MaxBytes = 1
	if _, err := Restore(t.Context(), o, filepath.Join(dir, "too-large")); err == nil {
		t.Fatal("missing quota enforcement")
	}
	o.MaxBytes = 0
	if entries, _ := os.ReadDir(dir); len(entries) > 0 {
		t.Fatal("staging debris")
	}
	existing := filepath.Join(dir, "existing")
	check(t, os.Mkdir(existing, 0700))
	link := filepath.Join(dir, "alias")
	check(t, os.Symlink(existing, link))
	for _, target := range []string{existing, link, filepath.Join(link, "new"), dir + "/other/../fresh", o.Archive} {
		if _, err := Restore(t.Context(), o, target); err == nil {
			t.Fatalf("unsafe destination %s", target)
		}
	}
	archiveLink := filepath.Join(dir, "linked.tar")
	check(t, os.Symlink(o.Archive, archiveLink))
	if _, err := Verify(t.Context(), Options{Archive: archiveLink}); err == nil {
		t.Fatal("read a symbolic link")
	}
	if _, err := List(t.Context(), Options{Archive: existing}); err == nil {
		t.Fatal("read a directory")
	}
}

func TestConcurrentDestinationNeverReplaced(t *testing.T) {
	for _, tree := range []bool{false, true} {
		dir := t.TempDir()
		dest := filepath.Join(dir, "target")
		pending, err := newTarget(dest)
		check(t, err)
		if tree {
			r, err := pending.createTree()
			check(t, err)
			check(t, r.Close())
			check(t, os.Mkdir(dest, 0700))
		} else {
			f, err := pending.createFile()
			check(t, err)
			check(t, f.Close())
			check(t, os.WriteFile(dest, []byte("competing writer"), 0600))
		}
		original, err := os.Stat(dest)
		check(t, err)
		if err := pending.publish(); err == nil {
			t.Fatal("overwrote intervening target")
		}
		pending.close()
		current, err := os.Stat(dest)
		check(t, err)
		if !os.SameFile(original, current) {
			t.Fatal("destination changed")
		}
		if entries, _ := os.ReadDir(dir); len(entries) != 1 {
			t.Fatal("staging debris")
		}
	}
}

func TestSourceValidation(t *testing.T) {
	for _, corruption := range []string{"duplicate", "unlisted", "symlink", "missing", "corrupt", "inside", "directory-link"} {
		t.Run(corruption, func(t *testing.T) {
			paths, o := fixture(t)
			part, err := filepath.Glob(filepath.Join(paths[0], "*.ovl"))
			check(t, err)
			switch corruption {
			case "duplicate":
				paths = append(paths, paths[0])
			case "unlisted":
				check(t, os.WriteFile(filepath.Join(paths[0], "unknown"), nil, 0600))
			case "missing":
				check(t, os.Remove(part[0]))
			case "symlink":
				check(t, os.Remove(part[0]))
				check(t, os.Symlink(part[1], part[0]))
			case "corrupt":
				f, err := os.OpenFile(part[0], os.O_RDWR, 0)
				check(t, err)
				_, err = f.WriteAt([]byte{255}, 0)
				check(t, err)
				check(t, f.Close())
			case "inside":
				o.Archive = filepath.Join(paths[0], "snapshot.tar")
			case "directory-link":
				alias := filepath.Join(filepath.Dir(paths[0]), "20260512030405-100")
				check(t, os.Symlink(paths[0], alias))
				paths[0] = alias
			}
			if _, err := Create(t.Context(), CreateOptions{Options: o, Snapshots: paths}); err == nil {
				t.Fatal("bad source accepted")
			}
			if _, err := os.Lstat(o.Archive); !os.IsNotExist(err) {
				t.Fatal("archive leaked")
			}
		})
	}
}

func TestDryRunAndRetention(t *testing.T) {
	paths, o := fixture(t)
	o.DryRun = true
	r, err := Create(t.Context(), CreateOptions{Options: o, Snapshots: paths})
	check(t, err)
	if !r.DryRun || r.Rows != 8 || r.ArchiveBytes <= r.Bytes {
		t.Fatal(r)
	}
	if _, err := os.Lstat(o.Archive); !os.IsNotExist(err) {
		t.Fatal("dry run left a file")
	}
	r.Warnings = nil
	r.retentionWarning(24*time.Hour, now.AddDate(0, 0, 3))
	if len(r.Warnings) != 1 || !strings.Contains(r.Warnings[0], "-retentionPeriod=5d") {
		t.Fatal(r.Warnings)
	}
	r.Warnings = nil
	r.retentionWarning(7*24*time.Hour, now)
	if len(r.Warnings) > 0 {
		t.Fatal(r.Warnings)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	o.DryRun = false
	if _, err := Create(ctx, CreateOptions{Options: o, Snapshots: paths}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestReplacedStagingPathIsNotPublishedOrRemoved(t *testing.T) {
	for _, tree := range []bool{false, true} {
		dir := t.TempDir()
		dest := filepath.Join(dir, "requested")
		staged, err := newTarget(dest)
		check(t, err)
		if tree {
			root, err := staged.createTree()
			check(t, err)
			check(t, root.Close())
		} else {
			file, err := staged.createFile()
			check(t, err)
			check(t, file.Close())
		}
		name := filepath.Join(dir, staged.stage)
		check(t, os.Rename(name, filepath.Join(dir, "moved")))
		check(t, os.Mkdir(name, 0700))
		foreign := filepath.Join(name, "preserve")
		check(t, os.WriteFile(foreign, []byte("other process"), 0600))
		if err := staged.publish(); err == nil {
			t.Fatal("published an unrelated staging path")
		}
		staged.close()
		b, err := os.ReadFile(foreign)
		check(t, err)
		if string(b) != "other process" {
			t.Fatal("unrelated data changed")
		}
		if _, err := os.Lstat(dest); !os.IsNotExist(err) {
			t.Fatal("published a target")
		}
	}
}

func TestManifestGuards(t *testing.T) {
	for _, raw := range []string{
		`{"Format":1,"Sealed":18446744073709551615,"Parts":[]}`,
		`{"Format":1,"Sealed":1,"Parts":["part-1.ovl","part-1.ovl"]}`,
		`{"Format":1,"Sealed":1,"Parts":["part-1.ovl","../part-2.ovl"]}`,
		`{"Format":1,"Sealed":1,"Parts":null}`,
		`{"Format":1,"Sealed":1,"Parts":[],"Parts":[]}`,
	} {
		if _, err := parseDay([]byte(raw)); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
}
