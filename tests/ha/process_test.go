package ha_test

import (
	"bytes"
	"io"
	"net"
	"net/http"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Keep the test independent of proxy variables, redirects and ambient service credentials.
var client = &http.Client{
	Transport:     &http.Transport{DisableKeepAlives: true},
	Timeout:       5 * time.Second,
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

func address(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

type service struct {
	t                    *testing.T
	name, dir, addr, bin string
	args, env            []string
	cmd                  *exec.Cmd
	done                 chan error
	log                  bytes.Buffer
}

func (s *service) diagnostic() string {
	out := s.log.String()
	for _, item := range s.env {
		if k, v, ok := strings.Cut(item, "="); ok && v != "" {
			out = strings.ReplaceAll(out, v, "<"+k+">")
		}
	}
	return out
}

func (s *service) start() *service {
	s.t.Helper()
	s.log.Reset()
	s.cmd = exec.Command(s.bin, append(s.args, "-httpListenAddr="+s.addr)...)
	s.cmd.Dir = s.dir
	s.cmd.Env = append([]string{"HOME=" + s.dir, "GOMAXPROCS=2", "TZ=UTC"}, s.env...)
	s.cmd.Stdout = &s.log
	s.cmd.Stderr = &s.log
	if err := s.cmd.Start(); err != nil {
		s.t.Fatal(s.name, err)
	}
	s.done = make(chan error, 1)
	go func() { s.done <- s.cmd.Wait() }()
	s.t.Cleanup(s.stop)
	eventually(s.t, s.name+" startup", func() bool {
		select {
		case err := <-s.done:
			s.cmd = nil
			s.t.Fatalf("%s exited on startup (%v): %s", s.name, err, s.diagnostic())
		default:
		}
		// vmauth serves its own probes on a separate, private listener.
		resp, err := client.Get("http://" + s.addr + "/health")
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == 200 || (s.name == "vmauth" && resp.StatusCode == 401)
	})
	return s
}

func (s *service) stop() {
	if s.cmd == nil {
		return
	}
	defer func() { s.cmd = nil }()
	if err := s.cmd.Process.Kill(); err != nil {
		s.t.Error(s.name, err)
	}
	if err := <-s.done; err == nil || s.cmd.ProcessState.ExitCode() != -1 {
		s.t.Errorf("%s exited unexpectedly (%v): %s", s.name, err, s.diagnostic())
	}
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	until := time.Now().Add(15 * time.Second)
	for !ok() {
		if time.Now().After(until) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (s *service) request(path, body, token, tenant string, want int) (string, http.Header) {
	s.t.Helper()
	method := "POST"
	if body == "" {
		method = "GET"
	}
	req, err := http.NewRequest(method, "http://"+s.addr+path, strings.NewReader(body))
	if err != nil {
		s.t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if tenant != "" {
		account, project, _ := strings.Cut(tenant, ":")
		req.Header.Set("AccountID", account)
		req.Header.Set("ProjectID", project)
	}
	if path == query {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	} else if method == "POST" {
		req.Header.Set("Content-Type", "application/x-ndjson")
	}
	res, err := client.Do(req)
	if err != nil {
		s.t.Fatal(s.name, err)
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil || res.Header.Get("X-Open-VLogs-Error") != "" || res.Trailer.Get("X-Open-VLogs-Error") != "" {
		s.t.Fatalf("%s %s incomplete response (%v)", s.name, path, err)
	}
	if res.StatusCode != want {
		s.t.Fatalf("%s %s: HTTP %d, want %d", s.name, path, res.StatusCode, want)
	}
	return string(data), res.Header
}

func (s *service) metrics(token string) func(string) int {
	s.t.Helper()
	raw, _ := s.request("/metrics", "", token, "", 200)
	return func(key string) int {
		s.t.Helper()
		for line := range strings.SplitSeq(raw, "\n") {
			if value, ok := strings.CutPrefix(line, key+" "); ok {
				if n, err := strconv.Atoi(value); err == nil {
					return n
				}
			}
		}
		s.t.Fatalf("%s missing or invalid metric %s", s.name, key)
		return 0
	}
}
