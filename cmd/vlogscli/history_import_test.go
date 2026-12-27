package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

func historyFixture(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestHistoryImport(t *testing.T) {
	t.Chdir(t.TempDir())
	const source = "vlogscli-history"
	const dest = "open-vlogscli-history"
	const flag = "-importVictoriaLogsHistory=" + source
	var data strings.Builder
	for _, text := range []string{
		"?", "\\h", "\\q", "q", "q;", "\\clear_history", "\\highlight off", "\\unknown", "\\s",
		"first", "first;", "field:token", "password=demo", "auth:fixture-value", "app:fixture-header",
		"two; requests;", "unterminated \"quote", `"q";`, "level:=error\n  | fields _msg;",
		"\\tail worker;", "α\u00a0beta;", "app:=\"quoted;#\" # comment", "last",
	} {
		fmt.Fprintln(&data, strconv.Quote(text))
	}
	historyFixture(t, source, data.String())
	initial, err := os.Stat(source)
	if err != nil {
		t.Fatal(err)
	}
	env := environment{"VLOGSCLI_BEARER_TOKEN": "fixture-value", "VLOGSCLI_HEADERS": "X-Test: fixture-header", "importVictoriaLogsHistory": source}
	// Neither ordinary startup nor -envflag.enable opts into migration.
	cfg, err := configure([]string{"-envflag.enable"}, env.lookup, io.Discard)
	if err != nil || cfg.historyFile != dest || cfg.importHistory != "" {
		t.Fatal("unexpected history defaults", err)
	}
	var h history
	if err := h.load(cfg.historyFile); err != nil || h.Len() != 0 {
		t.Fatal("legacy filename was read implicitly")
	}
	code, out, diag := invoke(t, env, "must never run;\n", flag)
	want := []string{"first;", `"q";`, "level:=error\n  | fields _msg;", "\\tail worker;", "α\u00a0beta;", `app:="quoted;#";`, "last;"}
	if code != 0 || out != "" || diag != "Imported 7 queries into new Open VLogs history.\n" {
		t.Fatal(code, out, diag)
	}
	if err := h.load(dest); err != nil || !slices.Equal(h.queries, want) {
		t.Fatal(h.queries, err)
	}
	if info, err := os.Stat(dest); err != nil || info.Mode().Perm() != 0600 || os.SameFile(info, initial) {
		t.Fatal("expected separate private history")
	}
	for _, name := range []string{source, dest} {
		code, out, diag = invoke(t, env, "", flag, "-historyFile="+name)
		if code == 0 || out != "" || !strings.Contains(diag, "exists") || strings.Contains(diag, name) {
			t.Fatal("unsafe or disclosing overwrite")
		}
	}
	current, err := os.Stat(source)
	if err != nil || !os.SameFile(current, initial) || current.Mode() != initial.Mode() || !current.ModTime().Equal(initial.ModTime()) {
		t.Fatal("source metadata changed")
	}
	if raw, err := os.ReadFile(source); err != nil || string(raw) != data.String() {
		t.Fatal("source changed")
	}
	// An old Open VLogs file can still be loaded and extended explicitly.
	if err := os.Rename(dest, "old-vlogscli-history"); err != nil {
		t.Fatal(err)
	}
	if err := h.load("old-vlogscli-history"); err != nil || !h.retain("new;") || h.save() != nil {
		t.Fatal("legacy Open VLogs history not writable")
	}
	if err := h.load("old-vlogscli-history"); err != nil || !slices.Equal(h.queries, append(want, "new;")) {
		t.Fatal("legacy history not preserved")
	}
}

func TestHistoryImportSetupAndCancel(t *testing.T) {
	t.Chdir(t.TempDir())
	const flag = "-importVictoriaLogsHistory=private-source"
	historyFixture(t, "private-source", `"synthetic;"`)
	for _, args := range [][]string{
		{"-importVictoriaLogsHistory="}, {"-importVictoriaLogsHistory=-"},
		{flag, "-historyFile="}, {flag, "-historyFile=-"}, {flag, "-query=*"},
		{flag, "*"}, {flag, "-tail"}, {flag, "-histogram"},
	} {
		if code, out, diag := invoke(t, nil, "", args...); code != 2 || out != "" || strings.Contains(diag, "private-source") {
			t.Fatal("invalid import arguments", code, out, diag)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if code := run(ctx, []string{flag}, environment(nil).lookup, strings.NewReader(""), io.Discard, io.Discard); code != 130 {
		t.Fatal("canceled import", code)
	}
	h := history{path: "canceled", queries: []string{"synthetic;"}}
	if err := h.write(ctx); err != context.Canceled {
		t.Fatal("canceled publication", err)
	}
	if entries, err := os.ReadDir("."); err != nil || len(entries) != 1 {
		t.Fatal("unexpected staged or published files")
	}
}

func TestHistoryImportInvalid(t *testing.T) {
	t.Chdir(t.TempDir())
	const valid = "\"private-query;\"\n"
	for _, data := range []string{
		"", historyMarker + "\n" + valid, valid + "private-query", valid + "`raw`", valid + `"truncated`, valid + "null",
		valid + strconv.Quote("private-query\x1b]52;c;data\a"), valid + strconv.Quote("\u009b2J"),
		valid + strconv.Quote("private-query\r"), valid + strconv.Quote("\u202e"), valid + strconv.Quote("\xff"),
		valid + strconv.Quote(strings.Repeat("x", 8*maxHistoryLine)), `"\\clear_history"`, `"token:private-query"`,
	} {
		historyFixture(t, "private-source", data)
		assertHistoryRejected(t, "private-source", "private-dest")
	}
	if err := os.Truncate("private-source", 8*maxHistoryBytes+1); err != nil {
		t.Fatal(err)
	}
	assertHistoryRejected(t, "private-source", "private-dest")
	historyFixture(t, "private-source", historyMarker+"\n"+valid+"junk")
	var h history
	if err := h.load("private-source"); err == nil || h.Len() != 0 || h.path != "" {
		t.Fatal("partial native history survived a failed load")
	}
}

func assertHistoryRejected(t *testing.T, src, dst string) {
	t.Helper()
	code, out, diag := invoke(t, nil, "", "-importVictoriaLogsHistory="+src, "-historyFile="+dst)
	if code == 0 || out != "" || diag == "" || strings.Contains(diag, "private-") || strings.ContainsAny(diag, "\x1b\r") {
		t.Fatal("invalid import accepted or diagnostic disclosed input")
	}
}

func TestHistoryImportPaths(t *testing.T) {
	t.Chdir(t.TempDir())
	const valid = `"private-query;"`
	historyFixture(t, "private-source", valid)
	historyFixture(t, "private-existing", "")
	historyFixture(t, "private-public", valid)
	if err := os.Chmod("private-public", 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir("private-dir", 0700); err != nil {
		t.Fatal(err)
	}
	historyFixture(t, "private-dir/file", valid)
	if err := os.Mkdir("private-shared", 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod("private-shared", 0777); err != nil {
		t.Fatal(err)
	}
	historyFixture(t, "private-shared/file", valid)
	for name, target := range map[string]string{"private-link": "private-source", "private-parent": "private-dir", "private-dangling": "private-missing"} {
		if err := os.Symlink(target, name); err != nil {
			t.Fatal(err)
		}
	}
	if err := unix.Mkfifo("private-fifo", 0600); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"private-absent", "private-public", "private-link", "private-fifo", "private-dir", "private-parent/file", "private-shared/file", "private-dir/../private-source"} {
		assertHistoryRejected(t, path, "private-dest")
	}
	if _, err := os.Lstat("private-dest"); !os.IsNotExist(err) {
		t.Fatal("destination left by invalid source")
	}
	for _, path := range []string{"private-source", "private-existing", "private-public", "private-link", "private-fifo", "private-dir", "private-dangling", "private-parent/new", "private-shared/new", "private-dir/../private-new", "private-missing/new", "private-new/", "private-\x1b"} {
		assertHistoryRejected(t, "private-source", path)
	}
	if err := os.Link("private-source", "private-other"); err != nil {
		t.Fatal(err)
	}
	assertHistoryRejected(t, "private-other", "private-dest")
	if info, err := os.Stat("private-existing"); err != nil || info.Size() != 0 {
		t.Fatal("existing empty destination overwritten")
	}
	if raw, err := os.ReadFile("private-source"); err != nil || string(raw) != valid {
		t.Fatal("source overwritten")
	}
	if staged, _ := filepath.Glob(".open-vlogscli-history-*"); len(staged) != 0 {
		t.Fatal("staging file left behind")
	}
}

func TestHistoryImportBounds(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, size := range []int{16, maxHistoryLine} {
		var data bytes.Buffer
		count := min(maxHistoryEntries, maxHistoryBytes/size)
		for i := range count + 2 {
			fmt.Fprintf(&data, "\"%0*d;\"\n", size-1, i)
		}
		fmt.Fprintf(&data, "\"%s;\"\n", strings.Repeat("x", maxHistoryLine))
		src, dst := fmt.Sprint("src", size), fmt.Sprint("dst", size)
		historyFixture(t, src, data.String())
		if err := os.Chmod(src, 0400); err != nil {
			t.Fatal(err)
		}
		n, err := importVictoriaLogsHistory(t.Context(), settings{importHistory: src, historyFile: dst})
		var h history
		if err != nil || n != count || h.load(dst) != nil || h.Len() != count || h.size != count*size ||
			!strings.HasSuffix(h.At(count-1), "02;") || !strings.HasSuffix(h.At(0), fmt.Sprint(count+1, ";")) {
			t.Fatal("incorrect retention", n, err)
		}
	}
}

func TestHistoryChangedDuringReadOrSave(t *testing.T) {
	t.Chdir(t.TempDir())
	historyFixture(t, "private-source", `"synthetic;"`)
	var h history
	err := h.read(t.Context(), "private-source", true, func(string) error {
		historyFixture(t, "private-replacement", `"different;"`)
		return os.Rename("private-replacement", "private-source")
	})
	if err != errHistoryChanged || h.last != nil {
		t.Fatal("accepted a replacement source", err)
	}
	if err := h.load("private-dest"); err != nil {
		t.Fatal(err)
	}
	h.retain("example;")
	// Simulate another shell creating the destination after initial load.
	const existing = historyMarker + "\n"
	historyFixture(t, "private-dest", existing)
	if h.save() == nil {
		t.Fatal("replaced a concurrent destination")
	}
	if err := h.load("private-dest"); err != nil {
		t.Fatal(err)
	}
	h.retain("example;")
	if err := os.Chmod("private-dest", 0644); err != nil {
		t.Fatal(err)
	}
	if h.save() == nil {
		t.Fatal("wrote to a file after permissions changed")
	}
	if raw, err := os.ReadFile("private-dest"); err != nil || string(raw) != existing {
		t.Fatal("destination changed")
	}
}
