// Package replay_test checks the bundled LogsQL through the shipped binaries.
package replay_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

const insert = "/insert/jsonline?_stream_fields=service,region,host"

func fixture() (map[string]string, string) {
	event := func(at, service, region, level string, ms int) string {
		return fmt.Sprintf(`{"_time":"2026-06-01T12:%sZ","service":"%s","region":"%s","level":"%s","duration_ms":%d,"_msg":"%s response in %d ms","host":"%s-01","trace_id":"%032d"}`+"\n", at, service, region, level, ms, service, ms, service, ms)
	}
	dup := event("59:48", "checkout", "east", "error", 620)
	burst := dup + dup + event("59:55", "checkout", "east", "error", 900)
	return map[string]string{
		"0:0": burst +
			event("59:35", "checkout", "east", "warn", 500) +
			event("59:17", "checkout", "west", "info", 250) +
			event("59:21", "worker.api", "east", "info", 140) +
			event("59:43", "worker.api", "east", "error", 510) +
			event("59:57", "worker.api", "west", "warn", 200) +
			event("49:01", "checkout", "east", "info", 20) +
			event("49:15", "checkout", "east", "info", 30) +
			event("49:31", "checkout", "east", "info", 40) +
			event("49:57", "checkout", "east", "info", 50),
		"8:2": burst + event("49:12", "checkout", "east", "error", 610) + event("49:26", "checkout", "east", "error", 640),
	}, dup
}

type server struct {
	base   string
	client *http.Client
}

func launch(t *testing.T, exe string) server {
	t.Helper()
	dir := t.TempDir()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), exe, "-httpListenAddr="+addr, "-storageDataPath="+dir+"/data", "-retentionPeriod=10y", "-futureRetention=10y", "-loggerLevel=WARN")
	cmd.Dir = dir
	cmd.Env = []string{"TZ=UTC", "HOME=" + dir, "GOMAXPROCS=2"}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan struct{})
	go func() { _ = cmd.Wait(); close(exited) }()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-exited
	})
	s := server{"http://" + addr, &http.Client{Transport: &http.Transport{}, Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	t.Cleanup(s.client.CloseIdleConnections)
	deadline := time.After(10 * time.Second)
	for {
		select {
		case <-exited:
			t.Fatalf("%s exited: %s", exe, cmd.ProcessState)
		case <-deadline:
			t.Fatalf("%s startup timeout", exe)
		case <-time.After(25 * time.Millisecond):
			if resp, err := s.client.Get(s.base + "/health"); err == nil {
				resp.Body.Close()
				if resp.StatusCode == 200 {
					return s
				}
			}
		}
	}
}

func (s server) post(t *testing.T, tenant, path, body string) []byte {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), "POST", s.base+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	account, project, _ := strings.Cut(tenant, ":")
	req.Header.Set("AccountID", account)
	req.Header.Set("ProjectID", project)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if path == insert {
		req.Header.Set("Content-Type", "application/stream+json")
	}
	res, err := s.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil || res.StatusCode != 200 {
		t.Fatalf("%s: %s %v %s", path, res.Status, err, data)
	}
	return data
}

func (s server) selectData(t *testing.T, tenant string, r request) []byte {
	t.Helper()
	v := url.Values{"query": {r.Query}, "start": {r.Start}, "end": {r.End}, "allow_partial_response": {"0"}}
	if r.API == "stats_query" {
		v.Set("time", r.End)
	}
	if r.Step != "" {
		v.Set("step", r.Step)
	}
	if r.Offset != "" {
		v.Set("offset", r.Offset)
	}
	if r.Limit > 0 {
		v.Set("limit", strconv.Itoa(r.Limit))
	}
	return s.post(t, tenant, "/select/logsql/"+r.API, v.Encode())
}

func compare(t *testing.T, exe, src, dst, tenant string, cases []request, different bool) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "manifest.json")
	data, err := json.Marshal(map[string]any{"tenant": tenant, "requests": cases})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, "-source="+src, "-destination="+dst, "-replay-queries="+path, "-timeout=5s", "-json")
	cmd.Dir = dir
	cmd.Env = []string{"TZ=UTC", "HOME=" + dir, "GOMAXPROCS=2"}
	var diag bytes.Buffer
	cmd.Stderr = &diag
	out, err := cmd.Output()
	wantExit, wantDiff := 0, 0
	if different {
		wantExit, wantDiff = 2, len(cases)
	}
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		t.Fatal(err)
	}
	if cmd.ProcessState.ExitCode() != wantExit || diag.Len() != 0 {
		t.Errorf("expected exit %d, got %v %s", wantExit, cmd.ProcessState, &diag)
	}
	d := json.NewDecoder(bytes.NewReader(out))
	for i, r := range cases {
		var row struct {
			Type, API   string
			Request     int
			Source      int `json:"source_items"`
			Destination int `json:"destination_items"`
			Equal       *bool
		}
		n := len(r.want)
		if r.API == "query" {
			n = 12
			if r.focused {
				n = 3
			}
		}
		m := n
		if different && !r.raw && r.API == "query" {
			m++
		}
		if err := d.Decode(&row); err != nil {
			t.Fatalf("%s: %v", r.Name, err)
		}
		if row.Type != "request" || row.Request != i+1 || row.API != r.API || row.Equal == nil || *row.Equal == different || row.Source != n || row.Destination != m {
			detail, _ := json.Marshal(row)
			t.Errorf("request %d %s (%s), want equal=%t counts %d/%d, got %s", i+1, r.Name, r.Query, !different, n, m, detail)
		}
	}
	var summary struct {
		Type, Mode          string
		Complete            bool
		Equal               *bool
		Compared, Different int
	}
	if err := d.Decode(&summary); err != nil || summary.Type != "summary" || summary.Mode != "replay" || !summary.Complete || summary.Equal == nil || *summary.Equal == different || summary.Compared != len(cases) || summary.Different != wantDiff || d.Decode(new(any)) != io.EOF {
		t.Fatalf("summary: %v %+v", err, summary)
	}
	t.Logf("%s: %d requests, %d differences, exit %d", tenant, len(cases), summary.Different, wantExit)
}

func TestBundledReplay(t *testing.T) {
	ref := os.Getenv("OPEN_VLOGS_TEST_REFERENCE_BINARY")
	if ref == "" {
		t.Skip("set OPEN_VLOGS_TEST_REFERENCE_BINARY to a local VictoriaLogs v1.57.0 executable")
	}
	ref, err := filepath.Abs(ref)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	version := exec.CommandContext(t.Context(), ref, "-version")
	version.Dir = dir
	version.Env = []string{"HOME=" + dir, "GOMAXPROCS=2"}
	if out, err := version.CombinedOutput(); err != nil || !bytes.Contains(out, []byte("v1.57.0-")) {
		t.Fatalf("expected VictoriaLogs v1.57.0, got %s (%v)", out, err)
	}
	build := exec.CommandContext(t.Context(), "go", "build", "-mod=readonly", "-buildvcs=false", "-o", dir, "./cmd/open-vlogs", "./cmd/ovmigrate")
	build.Dir = "../.."
	build.Env = append(os.Environ(), "GOPROXY=off")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v %s", err, out)
	}
	src, dst := launch(t, ref), launch(t, filepath.Join(dir, "open-vlogs"))
	exe := filepath.Join(dir, "ovmigrate")
	rows, dup := fixture()
	for _, s := range []server{src, dst} {
		for tenant, body := range rows {
			s.post(t, tenant, insert, body)
		}
		s.post(t, "0:0", "/internal/force_flush", "")
	}
	batches := rules(t)
	var raw, changed []request
	for _, r := range batches["0:0"] {
		if r.End == end {
			changed = append(changed, r)
		}
	}
	for _, r := range dashboards(t) {
		if r.raw {
			raw = append(raw, r)
			continue
		}
		batches["0:0"] = append(batches["0:0"], r)
		if r.focused && (r.metric == "events" || r.API == "query") {
			changed = append(changed, r)
		}
	}
	for _, tenant := range []string{"0:0", "8:2"} {
		cases := batches[tenant]
		t.Run(tenant+"/match", func(t *testing.T) {
			compare(t, exe, src.base, dst.base, tenant, cases, false)
		})
		for _, r := range cases {
			t.Run(tenant+"/"+r.Name, func(t *testing.T) {
				for _, s := range []server{src, dst} {
					data := s.selectData(t, tenant, r)
					if r.API == "query" {
						checkRows(t, r, rows[tenant], data)
					} else {
						checkStats(t, r, data)
					}
				}
			})
		}
	}
	t.Run("raw-stream-ids", func(t *testing.T) {
		compare(t, exe, src.base, dst.base, "0:0", raw, true)
		for _, r := range raw {
			for _, s := range []server{src, dst} {
				checkRows(t, r, rows["0:0"], s.selectData(t, "0:0", r))
			}
		}
	})
	t.Run("extra-duplicate", func(t *testing.T) {
		dst.post(t, "0:0", insert, dup)
		dst.post(t, "0:0", "/internal/force_flush", "")
		compare(t, exe, src.base, dst.base, "0:0", changed, true)
	})
}
