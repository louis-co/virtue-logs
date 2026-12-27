// Package bsd_test runs the release executables on a disposable BSD host.
package bsd_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestBSDRelease(t *testing.T) {
	if runtime.GOOS != "freebsd" && runtime.GOOS != "openbsd" {
		t.Skip("requires FreeBSD or OpenBSD")
	}
	if os.Getenv("OV_BINARY") == "" && os.Getenv("OV_BACKUP_BINARY") == "" {
		t.Skip("set OV_BINARY and OV_BACKUP_BINARY to the two release executables")
	}
	for _, name := range []string{"OV_BINARY", "OV_BACKUP_BINARY"} {
		if os.Getenv(name) == "" {
			t.Fatalf("missing %s", name)
		}
	}
	root := t.TempDir()
	data := filepath.Join(root, "data")
	command := func(name string, args ...string) *exec.Cmd {
		t.Helper()
		bin, err := filepath.Abs(os.Getenv(name))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		t.Cleanup(cancel)
		cmd := exec.CommandContext(ctx, bin, args...)
		cmd.Dir = root
		cmd.Env = []string{"HOME=" + root, "TMPDIR=" + root, "TZ=UTC", "GOMAXPROCS=2"}
		return cmd
	}
	for _, name := range []string{"OV_BINARY", "OV_BACKUP_BINARY"} {
		out, err := command(name, "-version").CombinedOutput()
		if err != nil || len(out) == 0 {
			t.Fatalf("%s version: %v %s", name, err, out)
		}
		t.Logf("%s/%s %s", runtime.GOOS, runtime.GOARCH, bytes.TrimSpace(out))
	}

	client := &http.Client{
		Timeout:       20 * time.Second,
		Transport:     &http.Transport{},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	defer client.CloseIdleConnections()
	day := time.Now().UTC().Add(-24 * time.Hour).Format("2006-01-02")
	stamp := day + "T03:04:05.123456789Z"
	for pass := range 2 {
		cmd := command("OV_BINARY", "-httpListenAddr=127.0.0.1:0", "-storageDataPath="+data,
			"-demo.disable", "-inmemoryDataFlushInterval=1h")

		base := startServer(t, cmd, root)
		checkTenants(t, client, base, stamp, pass == 0)
		t.Logf("pass %d: 7:4 x2, 7:5 x1 at %s, 8:4 and 0:0 empty", pass+1, stamp)
		if pass == 1 {
			// Snapshot only after proving that shutdown persisted the rows.
			checkBackup(t, command, root, data, base)
		}
		if err := cmd.Process.Signal(os.Interrupt); err != nil {
			t.Fatal(err)
		}
		if err := cmd.Wait(); err != nil {
			t.Fatal(err)
		}
		t.Logf("pass %d: clean server exit", pass+1)
	}
}

func startServer(t *testing.T, cmd *exec.Cmd, root string) string {
	t.Helper()
	log, err := os.CreateTemp(root, "server")
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = log
	err = cmd.Start()
	log.Close()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	addr := regexp.MustCompile(`listening at (http://127\.0\.0\.1:[0-9]+)/`)

	until := time.Now().Add(30 * time.Second)
	for {
		b, err := os.ReadFile(log.Name())
		if err != nil || time.Now().After(until) {
			t.Fatalf("startup: %v %s", err, b)
		}
		if m := addr.FindSubmatch(b); m != nil {
			return string(m[1])
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func checkTenants(t *testing.T, client *http.Client, base, stamp string, insert bool) {
	t.Helper()
	call := func(account, project, path, media, body string) []byte {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("AccountID", account)
		req.Header.Set("ProjectID", project)
		req.Header.Set("Content-Type", media)
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		b, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode/100 != 2 || res.Header.Get("X-Open-VLogs-Error") != "" {
			t.Fatalf("%s: %v %s %s", path, err, res.Status, b)
		}
		if path == "/insert/jsonline" && res.Header.Get("X-Open-VLogs-Ingested") != strconv.Itoa(strings.Count(body, "\n")) {
			t.Fatalf("wrong ingestion count: %v", res.Header)
		}
		return b
	}

	cases := []struct {
		account, project, message string
		count                     int
	}{
		{"7", "4", "alpha", 2},
		{"7", "5", "beta", 1},
		{"8", "4", "", 0},
		{"0", "0", "", 0},
	}
	if insert {
		for _, tc := range cases {
			if tc.count == 0 {
				continue
			}
			row := fmt.Sprintf("{\"_time\":%q,\"_msg\":%q}\n", stamp, tc.message)
			call(tc.account, tc.project, "/insert/jsonline", "application/x-ndjson", strings.Repeat(row, tc.count))
		}
	}
	for _, tc := range cases {
		raw := call(tc.account, tc.project, "/select/logsql/query", "application/x-www-form-urlencoded", "query=*")
		dec := json.NewDecoder(bytes.NewReader(raw))
		n := 0
		for {
			var row map[string]string
			err := dec.Decode(&row)
			if err == io.EOF {
				break
			}
			if err != nil || row["_time"] != stamp || row["_msg"] != tc.message {
				t.Fatalf("tenant %s:%s: %v %s", tc.account, tc.project, err, raw)
			}
			n++
		}
		if n != tc.count {
			t.Fatalf("tenant %s:%s: got %d rows, want %d", tc.account, tc.project, n, tc.count)
		}
	}
}

func checkBackup(t *testing.T, command func(string, ...string) *exec.Cmd, root, data, base string) {
	t.Helper()
	archive := filepath.Join(root, "snapshot.tar")
	target := filepath.Join(root, "restore")
	backup := func(action string, args ...string) *exec.Cmd {
		return command("OV_BACKUP_BINARY", append([]string{action, "-archive", archive, "-json"}, args...)...)
	}
	check := func(action string, args ...string) {
		t.Helper()
		out, err := backup(action, args...).CombinedOutput()
		var report struct {
			Rows     int  `json:"selected_rows"`
			Verified bool `json:"payload_verified"`
			DryRun   bool `json:"dry_run"`
		}
		if err == nil {
			err = json.Unmarshal(out, &report)
		}
		if err != nil || report.Rows != 3 || report.Verified != (action != "list") ||
			report.DryRun != slices.Contains(args, "-dry-run") {
			t.Fatalf("ovbackup %s: %v %s", action, err, out)
		}
	}
	check("create", "-server", base, "-storageDataPath", data)
	b, err := os.ReadFile(archive)
	if err != nil {
		t.Fatal(err)
	}
	digest := fmt.Sprintf("-sha256=%x", sha256.Sum256(b))
	check("list")
	check("verify", digest)
	restore := "-storageDataPath=" + target
	check("restore", digest, restore, "-dry-run")
	if _, err := os.Lstat(target); !os.IsNotExist(err) {
		t.Fatal("dry run left destination", err)
	}
	out, err := backup("restore", digest, restore).CombinedOutput()
	if err == nil || !bytes.Contains(out, []byte("atomic directory restore requires Linux or macOS")) {
		t.Fatalf("unexpected restore result: %v %s", err, out)
	}
	if _, err := os.Lstat(target); !os.IsNotExist(err) {
		t.Fatal("refused restore left destination", err)
	}
	t.Log("ovbackup create, list, verify, restore dry run and explicit refusal of publication passed")
}
