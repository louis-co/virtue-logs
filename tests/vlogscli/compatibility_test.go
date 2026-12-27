// Package vlogscli exercises each command as a separate process. The two
// directions are independently opt-in and never need a running installation.
package vlogscli

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/app"
	"github.com/louis-co/open-vlogs/internal/store"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

const syntheticPassword = "fixture-only"

type pairing struct {
	binary, base string
	stamp        time.Time
	released     bool
	passwordFile string
}

func seed(t *testing.T, base string, client *http.Client) time.Time {
	t.Helper()
	start := time.Now().UTC().Truncate(time.Second).Add(-2 * time.Minute)
	post := func(path, project, data string) {
		t.Helper()
		r, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+path, strings.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		r.SetBasicAuth("reader", syntheticPassword)
		r.Header.Set("Content-Type", "application/stream+json")
		r.Header.Set("AccountID", "7")
		r.Header.Set("ProjectID", project)
		resp, err := client.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
		if err != nil || resp.StatusCode/100 != 2 {
			t.Fatalf("%s: %d %q: %v", path, resp.StatusCode, body, err)
		}
	}
	const insert = "/insert/jsonline?_stream_fields=app"
	post(insert, "9", fmt.Sprintf(`{"_time":%d,"app":"cart","level":"error","_msg":"payment failed"}
{"_time":%d,"app":"mail","level":"info","_msg":"queued"}
{"_time":%d,"app":"cart","level":"info","_msg":"recovered"}
`, start.Unix(), start.Unix()+1, start.Unix()+2))
	post(insert, "10", `{"app":"other","_msg":"wrong tenant"}`+"\n")
	post("/internal/force_flush", "9", "")
	return start
}

func (p pairing) command(t *testing.T, terminal bool, args ...string) *exec.Cmd {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	t.Cleanup(cancel)
	argv := []string{p.binary, "-datasource.url=" + p.base + "/select/logsql/query", "-historyFile=" + filepath.Join(dir, "history")}
	if p.passwordFile != "" {
		argv = append(argv, "-username=reader", "-password=file://"+p.passwordFile)
	}
	if p.released {
		argv = append(argv, "-loggerLevel=WARN")
	}
	argv = append(argv, args...)
	if terminal {
		python, err := exec.LookPath("python3")
		if err != nil {
			t.Skip("PTY test requires python3")
		}
		script, err := filepath.Abs("terminal.py")
		if err != nil {
			t.Fatal(err)
		}
		argv = append([]string{python, "-I", "-B", script}, argv...)
	}
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Dir = dir
	cmd.Env = []string{"HOME=" + dir, "TZ=UTC", "GOMAXPROCS=2", "PATH=/usr/bin:/bin", "TERM=xterm"}
	return cmd
}

func (p pairing) run(t *testing.T, status int, input string, args ...string) (string, string) {
	t.Helper()
	cmd := p.command(t, false, args...)
	cmd.Stdin = strings.NewReader(input)
	// v1.57.0 syncs stdout after each result. A pipe fails fsync on macOS.
	f, err := os.Create(filepath.Join(cmd.Dir, "stdout"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var diag bytes.Buffer
	cmd.Stdout, cmd.Stderr = f, &diag
	err = cmd.Run()
	if _, seekErr := f.Seek(0, io.SeekStart); seekErr != nil {
		t.Fatal(seekErr)
	}
	out, readErr := io.ReadAll(f)
	if readErr != nil || cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != status || status == 0 && (err != nil || diag.Len() != 0) {
		t.Fatalf("want exit %d: %v, read %v; stdout %q stderr %q", status, err, readErr, out, diag.String())
	}
	return string(out), diag.String()
}

func (p *pairing) common(t *testing.T) {
	t.Helper()
	t.Run("unauthorized", func(t *testing.T) {
		// The released shell reports HTTP errors on stdout and continues.
		if p.released {
			out, _ := p.run(t, 0, "*;\nq\n")
			if !strings.Contains(out, "401") || !strings.HasSuffix(out, "bye!\n") {
				t.Fatal(out)
			}
		} else {
			out, diag := p.run(t, 1, "*;\n")
			if out != "" || !strings.Contains(diag, "HTTP 401") {
				t.Fatal(out, diag)
			}
		}
	})
	p.passwordFile = filepath.Join(t.TempDir(), "fixture")
	if err := os.WriteFile(p.passwordFile, []byte(syntheticPassword+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Run("formats_and_terminators", func(t *testing.T) {
		input := `\s
level:=error
  | fields level,app,_msg;
\m
level:=error | fields _msg

\c
level:=error | fields _time,_msg;
level:=error | fields level,_msg;
\logfmt
level:=error | fields app,_msg;
q
`
		out, _ := p.run(t, 0, input, "-accountID=7", "-projectID=9")
		want := []string{`{"level":"error","app":"cart","_msg":"payment failed"}`, "{\n  \"_msg\": \"payment failed\"\n}", p.stamp.Format(time.RFC3339) + "\tpayment failed", `level=error _msg="payment failed"`, `app=cart _msg="payment failed"`}
		p.checkResults(t, out, want)
	})
	t.Run("time_and_helpers", func(t *testing.T) {
		input := fmt.Sprintf(`\s
_time:[%s,%s) | fields _msg;
_time:10m | stats count() as events;
* | field_values app | filter app:=cart;
* | field_names | filter name:=level;
\q
`, p.stamp.Add(time.Second).Format(time.RFC3339), p.stamp.Add(2*time.Second).Format(time.RFC3339))
		out, _ := p.run(t, 0, input, "-accountID=7", "-projectID=9")
		p.checkResults(t, out, []string{`{"_msg":"queued"}`, `{"events":"3"}`, `{"app":"cart","hits":"2"}`, `{"name":"level","hits":"3"}`})
	})
	t.Run("tenant_headers_only", func(t *testing.T) {
		out, _ := p.run(t, 0, "\\s\n* | stats count() as n;\nq\n", "-header=AccountID: 7", "-header=ProjectID: 9")
		want := `{"n":"3"}`
		if p.released {
			// v1.57.0 replaces both headers with its default ID flags (0:0).
			want = `{"n":"0"}`
		}
		p.checkResults(t, out, []string{want})
	})
	t.Run("other_project", func(t *testing.T) {
		out, _ := p.run(t, 0, "\\s\n* | fields _msg;\nq\n", "-accountID=7", "-projectID=10")
		p.checkResults(t, out, []string{`{"_msg":"wrong tenant"}`})
	})
	t.Run("terminal", func(t *testing.T) {
		cmd := p.command(t, true, "-accountID=7", "-projectID=9", "-tail.url="+p.base+"/select/logsql/tail?start_offset=10m&offset=0s&refresh_interval=100ms")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("PTY: %v\n%s", err, out)
		}
	})
}

// The released client includes banners, mode changes, normalized queries
// and server timing on stdout. Check complete result lines in order.
func (p pairing) checkResults(t *testing.T, out string, want []string) {
	t.Helper()
	results := out
	if p.released {
		if strings.Count(out, "duration: server ") != len(want) || !strings.HasSuffix(out, "bye!\n") {
			t.Fatalf("unexpected transcript %q", out)
		}
		var rows strings.Builder
		for line := range strings.Lines(out) {
			if strings.HasPrefix(line, "sending queries to ") || strings.HasPrefix(line, "type ? ") ||
				strings.HasPrefix(line, "executing [") || strings.HasSuffix(line, " output mode\n") || line == "bye!\n" {
				continue
			}
			rows.WriteString(line)
		}
		results = rows.String()
	}
	if results != strings.Join(want, "\n")+"\n" {
		t.Fatalf("unexpected results %q, want %q", out, want)
	}
}

func TestReleasedCLIWithOpenVLogs(t *testing.T) {
	path := os.Getenv("OPEN_VLOGS_TEST_VLOGSCLI_BINARY")
	if path == "" {
		t.Skip("set OPEN_VLOGS_TEST_VLOGSCLI_BINARY to a local vlogscli executable")
	}
	binary, err := filepath.Abs(path)
	if err != nil {
		t.Fatal(err)
	}
	db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	srv, err := app.New(app.Config{DB: db, DisableSamples: true, Access: &app.Access{Username: "reader", Password: syntheticPassword}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := srv.Close(); err != nil {
			t.Error(err)
		}
	})
	web := httptest.NewServer(srv)
	t.Cleanup(web.Close)
	web.Client().Timeout = 5 * time.Second
	p := pairing{binary: binary, base: web.URL, stamp: seed(t, web.URL, web.Client()), released: true}
	p.common(t)
	t.Run("history_migration", p.historyMigration)
	t.Run("parse_error_then_recover", func(t *testing.T) {
		out, _ := p.run(t, 0, "\\s\n* | missing_pipe;\n* | stats count() as n;\nq\n", "-accountID=7", "-projectID=9")
		if !strings.Contains(out, "cannot parse query") || !strings.Contains(out, `{"n":"3"}`) {
			t.Fatal(out)
		}
	})
}

func TestOpenCLIWithVictoriaLogs(t *testing.T) {
	base, client := testoracle.StartWithFlags(t, "-httpAuth.username=reader", "-httpAuth.password="+syntheticPassword)
	binary := buildOpenCLI(t)
	p := pairing{binary: binary, base: base, stamp: seed(t, base, client)}
	p.common(t)
	for _, tc := range []struct {
		name, input      string
		args             []string
		status           int
		want, diagnostic string
	}{
		{"absolute_bounds", "", []string{"-start=" + p.stamp.Add(time.Second).Format(time.RFC3339), fmt.Sprintf("-end=%d", p.stamp.Unix()+2), "-q", "* | fields _msg"}, 0, "{\"_msg\":\"queued\"}\n", ""},
		{"csv", "", []string{"-since=10m", "-format=csv", "level:=error | fields app,_msg"}, 0, "app,_msg\ncart,payment failed\n", ""},
		{"eof", "* | stats count() as n", nil, 0, "{\"n\":\"3\"}\n", ""},
		{"tail", "", []string{"-tail", "-since=10m", "-tail.offset=0s", "-limit=1", "-timeout=5s", "-format=compact", "level:=error | fields _time,_msg"}, 0, p.stamp.Format(time.RFC3339) + " payment failed\n", ""},
		{"bad_time", "", []string{"-start=bogus", "*"}, 1, "", "HTTP 400"},
		{"bad_query_stops_batch", "* | missing_pipe;\n*;\n", nil, 1, "", "HTTP 400"},
		{"invalid_format", "", []string{"-format=bogus", "*"}, 2, "", "unknown -format"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, diag := p.run(t, tc.status, tc.input, append([]string{"-accountID=7", "-projectID=9"}, tc.args...)...)
			if out != tc.want || !strings.Contains(diag, tc.diagnostic) {
				t.Fatalf("stdout %q, stderr %q", out, diag)
			}
		})
	}
}

func buildOpenCLI(t *testing.T) string {
	t.Helper()
	binary := filepath.Join(t.TempDir(), "vlogscli")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", binary, "./cmd/vlogscli")
	build.Dir = filepath.Join("..", "..")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	return binary
}

// Generate the actual release format through a controlling terminal, then
// import a private copy. Every process has an isolated HOME and working dir.
func (p pairing) historyMigration(t *testing.T) {
	runPTY := func(pair pairing, scenario, path string) {
		t.Helper()
		cmd := pair.command(t, true, "-accountID=7", "-projectID=9", "-historyFile="+path)
		cmd.Env = append(cmd.Env, "OPEN_VLOGS_TEST_HISTORY="+scenario)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%s: %v\n%s", scenario, err, out)
		}
	}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(dir, "release")
	runPTY(p, "seed", source)
	raw, err := os.ReadFile(source)
	const want = `"\\s"
"app:=\"mail\" | fields _msg"
"level:=error\n  | fields _msg;"
"* | stats count() as events;"
"q"`
	if err != nil || string(raw) != want {
		t.Fatalf("unexpected synthetic release format %q: %v", raw, err)
	}
	copyPath, dest := filepath.Join(dir, "private"), filepath.Join(dir, "open")
	if err := os.WriteFile(copyPath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	p.binary, p.released = buildOpenCLI(t), false
	cmd := p.command(t, false, "-importVictoriaLogsHistory="+copyPath, "-historyFile="+dest)
	if out, err := cmd.CombinedOutput(); err != nil || !bytes.Contains(out, []byte("Imported 3 queries")) {
		t.Fatalf("import: %v, %q", err, out)
	}
	runPTY(p, "recall", dest)
	runPTY(p, "restart", dest)
	if data, err := os.ReadFile(dest); err != nil || string(data) != "Open VLogs query history v1\n" {
		t.Fatal("clear did not persist")
	}
	for _, path := range []string{source, copyPath} {
		if data, err := os.ReadFile(path); err != nil || !bytes.Equal(raw, data) {
			t.Fatal("source changed after import and clear")
		}
	}
}
