package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

// This confirms the CLI inventory only. The behavioral tests intentionally
// live with each subsystem so the differences stay visible and testable.
func TestReleasedFlagInventory(t *testing.T) {
	path := os.Getenv("OPEN_VLOGS_TEST_REFERENCE_BINARY")
	if path == "" {
		t.Skip("set OPEN_VLOGS_TEST_REFERENCE_BINARY to a released binary")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, path, "-help")
	cmd.Dir = t.TempDir()
	cmd.Env = []string{"HOME=" + cmd.Dir}
	b, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatal(err)
	}
	official := regexp.MustCompile("(?m)^  -([^ \t\r\n]+)").FindAllSubmatch(b, -1)
	if len(official) < 100 {
		t.Fatal("unexpected reference help output")
	}
	fs := flag.NewFlagSet("open-vlogs", flag.ContinueOnError)
	new(options).flags(fs)
	for _, match := range official {
		if fs.Lookup(string(match[1])) == nil {
			t.Errorf("missing reference option %s", match[1])
		}
	}
	t.Logf("Checked %d released CLI option names", len(official))
}

func TestStructuredLogProcess(t *testing.T) {
	const child = "OPEN_VLOGS_TEST_STRUCTURED_LOG_CHILD"
	if os.Getenv(child) == "1" {
		os.Args = []string{"open-vlogs", "-storageDataPath=" + filepath.Join(os.Getenv("HOME"), "db"), "-httpListenAddr=127.0.0.1:0", "-loggerFormat=json", "-loggerOutput=stdout", "-loggerTimezone=Asia/Tokyo", "-loggerJSONFields=level:severity,msg:message,ts:created", "-search.logSlowQueryDuration=1ns", "-logNewStreams"}
		main()
		os.Exit(0)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	dir := t.TempDir()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestStructuredLogProcess$")
	cmd.Dir = dir
	cmd.Env = []string{child + "=1", "HOME=" + dir}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	scanner := bufio.NewScanner(out)
	next := func(level, substring string) string {
		t.Helper()
		if !scanner.Scan() {
			t.Fatalf("missing %s event", level)
		}
		var fields map[string]string
		if err := json.Unmarshal(scanner.Bytes(), &fields); err != nil {
			t.Fatal(err)
		}
		if !strings.HasSuffix(fields["created"], "+09:00") || fields["severity"] != level || !strings.Contains(fields["message"], substring) || fields["caller"] == "" {
			t.Fatal("unexpected event", fields)
		}
		return fields["message"]
	}
	first := next("INFO", "listening at")
	_, base, ok := strings.Cut(first, "listening at ")
	if !ok || !strings.HasPrefix(base, "http://127.0.0.1:") {
		t.Fatal("invalid listener advertisement")
	}
	client := http.Client{Transport: &http.Transport{}}
	defer client.CloseIdleConnections()
	post := func(path, body string) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, "POST", base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if _, err = io.Copy(io.Discard, res.Body); err != nil || res.StatusCode != 200 {
			t.Fatal(res.Status, err)
		}
	}
	post("insert/jsonline?_stream_fields=app", fmt.Sprintf("{%q:%q,%q:%q}", "app", "worker", "_msg", "internaltext"))
	if msg := next("INFO", "new stream"); !strings.Contains(msg, "worker") || strings.Contains(msg, "internaltext") {
		t.Fatal("wrong stream metadata")
	}
	post("select/logsql/query?query=internaltext", "")
	if msg := next("WARN", "slow query"); strings.Contains(msg, "internaltext") {
		t.Fatal("leaked query")
	}
	if err = cmd.Process.Signal(os.Interrupt); err != nil {
		t.Fatal(err)
	}
	for scanner.Scan() {
		if !json.Valid(scanner.Bytes()) {
			t.Error("non-JSON diagnostics")
		}
	}
	if err = cmd.Wait(); err != nil || stderr.Len() > 0 {
		t.Fatal(err, stderr.String())
	}
}
