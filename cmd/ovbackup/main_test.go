package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/backup"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
)

func cli(t *testing.T, args ...string) (string, string, error) {
	t.Helper()
	var out, diag bytes.Buffer
	err := run(t.Context(), args, &out, &diag)
	return out.String(), diag.String(), err
}

func TestHelpAndUsage(t *testing.T) {
	for _, args := range [][]string{{"version"}, {"-h"}, {"create", "-help"}, {"restore", "-h"}, {"list", "-help"}, {"verify", "--help"}} {
		out, diag, err := cli(t, args...)
		if err != nil || !strings.Contains(out+diag, "ovbackup") {
			t.Error(args, err)
		}
	}
	for _, args := range [][]string{
		nil, {"bad"}, {"create"}, {"list", "-archive", "a", "x"}, {"verify", "-json", "-unknown"},
		{"list", "-dry-run"}, {"create", "-archive", "a", "-snapshot", ""},
		{"create", "-archive", "a", "-server", "http://127.0.0.1"},
		{"create", "-archive", "a", "-server", "http://127.0.0.1", "-storageDataPath=.", "-timeout=0s"},
		{"create", "-archive", "a", "-storageDataPath=."},
		{"create", "-archive", "a", "-httpAuth.usernameEnv=OVTEST_USER"},
		{"create", "-archive", "a", "-timeout=5s"},
		{"create", "-archive", "a", "-server=http://127.0.0.1", "-storageDataPath=.", "-snapshot=a"},
		{"restore", "-archive", "a"}, {"verify", "-archive", "a", "-sha256=foo"},
	} {
		if out, _, err := cli(t, args...); err == nil || out != "" {
			t.Error(args, err, out)
		}
	}
	for _, flag := range []string{
		"-maxBytes=0", "-maxBytes=1.5", "-maxBytes=1d", "-maxBytes=NaN", "-maxBytes=9999999999999999999999",
		"-retentionPeriod=0", "-retentionPeriod=0M", "-retentionPeriod=0d", "-retentionPeriod=23h", "-retentionPeriod=1440m",
		"-retentionPeriod=NaN", "-retentionPeriod=36526d", "-retentionPeriod=1201M", "-retentionPeriod=bad",
	} {
		if _, diag, err := cli(t, "list", "-archive=a", flag); err == nil || !strings.Contains(diag, "invalid value") {
			t.Error(flag, err)
		}
	}
}

func snapshots(t *testing.T, base string, day time.Time) []string {
	t.Helper()
	db, err := store.Open(filepath.Join(base, "original"), store.Options{Now: func() time.Time { return day }, DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		row := logdata.Row{Time: day.AddDate(0, 0, -i).UnixNano(), Fields: map[string]string{"_stream": "{}", "_msg": "synthetic"}}
		if err := db.Write(t.Context(), logdata.Tenant{}, []logdata.Row{row}); err != nil {
			t.Fatal(err)
		}
	}
	dirs, err := db.Snapshot("")
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	return dirs
}

func TestCommands(t *testing.T) {
	base := t.TempDir()
	day := time.Now().UTC().AddDate(0, 0, -15)
	dirs := snapshots(t, base, day)
	path := filepath.Join(base, "backup.tar")
	create := []string{"create", "-archive", path, "-snapshot", dirs[0], "-snapshot", dirs[1], "-maxBytes=1.5GiB"}
	plan, warning, err := cli(t, append(create, "-dry-run")...)
	if err != nil || !strings.Contains(plan, "dry run") || !strings.Contains(warning, "retention") {
		t.Fatal(plan, warning, err)
	}
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		t.Fatal("dry run wrote a file")
	}
	data, diag, err := cli(t, append(create, "-json")...)
	var report backup.Report
	if err != nil || diag != "" || json.Unmarshal([]byte(data), &report) != nil || !report.Verified || report.Rows != 2 || len(report.Warnings) == 0 {
		t.Fatal(err, data, diag)
	}
	list, diag, err := cli(t, "list", "-archive", path, "-maxBytes=1048576", "-retentionPeriod=1M")
	if err != nil || diag != "" || !strings.Contains(list, "inventory only") || !strings.Contains(list, "Selected days=2  rows=2") || strings.Contains(list, "tenant=") {
		t.Fatal(list, diag, err)
	}
	verified, _, err := cli(t, "verify", "-archive", path, "-sha256", report.SHA256)
	if err != nil || !strings.Contains(verified, report.SHA256) || !strings.Contains(verified, "payload verified") {
		t.Fatal(verified, err)
	}
	if strings.Count(verified, "  tenant=0:0  rows=1\n") != 2 || !strings.Contains(verified, "  tenant=0:0  rows=2\n") || strings.Contains(verified, "synthetic") {
		t.Fatal(verified)
	}
	dest := filepath.Join(base, "new")
	restore := []string{"restore", "-archive", path, "-sha256", report.SHA256, "-storageDataPath", dest, "-retentionPeriod=60d", "-partitionPrefix", day.Format("20060102")}
	plan, diag, err = cli(t, append(restore, "-dry-run", "-json")...)
	if err != nil || diag != "" || strings.Count(plan, `"tenants":[{"tenant":"0:0","rows":1}]`) != 2 || strings.Contains(plan, "synthetic") {
		t.Fatal(plan, diag, err)
	}
	out, diag, err := cli(t, restore...)
	if runtime.GOOS == "freebsd" || runtime.GOOS == "openbsd" {
		if err == nil || !strings.Contains(err.Error(), "atomic directory restore") {
			t.Fatal("expected unsupported directory restore", err)
		}
		return
	}
	if err != nil || diag != "" || !strings.Contains(out, "Selected days=1  rows=1") || strings.Count(out, "  tenant=0:0  rows=1\n") != 2 {
		t.Fatal(out, diag, err)
	}
	if _, _, err := cli(t, restore...); err == nil {
		t.Fatal("restored on top of an existing directory")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := run(ctx, []string{"verify", "-archive", path}, &bytes.Buffer{}, &bytes.Buffer{}); err == nil {
		t.Fatal("ignored cancellation")
	}
}

func TestRestoreRetentionWarnings(t *testing.T) {
	base := t.TempDir()
	oldest := time.Now().UTC().AddDate(0, 0, -61)
	dirs := snapshots(t, base, oldest.AddDate(0, 0, 1))
	path := filepath.Join(base, "backup.tar")
	if _, _, err := cli(t, "create", "-archive", path, "-snapshot", dirs[0], "-snapshot", dirs[1]); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		period string
		warn   bool
	}{
		{"", true}, {"60d", true}, {"1.5M", true},
		{"2", false}, {"2M", false}, {"62d", false},
	} {
		args := []string{"restore", "-archive", path, "-storageDataPath", filepath.Join(base, "fresh"), "-dry-run"}
		if tc.period != "" {
			args = append(args, "-retentionPeriod="+tc.period)
		}
		out, diag, err := cli(t, args...)
		if err != nil || !strings.Contains(out, "Selected days=2  rows=2") {
			t.Fatalf("period %q: %s %s %v", tc.period, out, diag, err)
		}
		if tc.warn {
			if !strings.Contains(diag, "oldest partition "+oldest.Format("20060102")) || !strings.Contains(diag, "-retentionPeriod=") {
				t.Errorf("period %q: missing warning and suggested period: %q", tc.period, diag)
			}
		} else if diag != "" {
			t.Errorf("period %q: unexpected warning %q", tc.period, diag)
		}
	}
}
