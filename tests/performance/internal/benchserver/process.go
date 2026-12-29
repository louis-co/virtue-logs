// Package benchserver runs trusted local benchmark binaries on verified,
// OS-assigned loopback ports with an isolated data directory.
package benchserver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Target struct {
	Label      string `json:"label"`
	Durability string `json:"durability"`
	Version    string `json:"version"`
	SHA256     string `json:"sha256"`
	exe        string
}

type Usage struct {
	UserMS   float64 `json:"user_cpu_ms"`
	SystemMS float64 `json:"system_cpu_ms"`
	PeakRSS  int64   `json:"peak_rss_bytes,omitempty"`
}

func command(ctx context.Context, exe, root string, cpus int, args ...string) *exec.Cmd {
	c := exec.CommandContext(ctx, exe, args...)
	c.Dir = root
	c.Env = []string{"HOME=" + root, "TZ=UTC", "GOMAXPROCS=" + strconv.Itoa(cpus)}
	return c
}

var referenceVersion = regexp.MustCompile(`^victoria-logs-.*-tags-v1\.5[67]\.0-0-g[0-9a-f]+\b`)

func Identify(ctx context.Context, root, path string, reference bool) (Target, error) {
	var t Target
	abs, err := filepath.Abs(path)
	if err != nil {
		return t, err
	}
	info, err := os.Stat(abs)
	if err != nil || !info.Mode().IsRegular() {
		return t, errors.New("a trusted local executable is required")
	}
	file, err := os.Open(abs)
	if err != nil {
		return t, err
	}
	defer file.Close()
	hash := sha256.New()
	if _, err := io.Copy(hash, file); err != nil {
		return t, err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	v, err := command(ctx, abs, root, 1, "-version").CombinedOutput()
	if err != nil {
		return t, fmt.Errorf("checking version: %w", err)
	}
	t = Target{exe: abs, Label: "open-vlogs-sync", Durability: "sync", Version: strings.TrimSpace(string(v)), SHA256: hex.EncodeToString(hash.Sum(nil))}
	if reference {
		if !referenceVersion.MatchString(t.Version) {
			return t, errors.New("reference must be released VictoriaLogs v1.56.0 or v1.57.0")
		}
		t.Label, t.Durability = "victorialogs", "reference-default"
	} else if !strings.HasPrefix(t.Version, "open-vlogs ") {
		return t, errors.New("candidate must be Open VLogs")
	}
	return t, nil
}

// Read the OS-assigned listener from this process's own startup message.
// Verify the unique data path again before issuing any mutating request.
var portPattern = regexp.MustCompile(`(?:started server at|listening at) http://127\.0\.0\.1:([0-9]+)/`)

type startupLog struct {
	mu  sync.Mutex
	buf []byte
}

func (l *startupLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.buf = append(l.buf, p[:min(len(p), 128<<10-len(l.buf))]...)
	return len(p), nil
}
func (l *startupLog) port() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	if match := portPattern.FindSubmatch(l.buf); match != nil {
		return string(match[1])
	}
	return ""
}

type Server struct {
	Base    string
	Client  *http.Client
	cmd     *exec.Cmd
	done    chan struct{}
	exitErr error
}

func Start(ctx context.Context, t Target, dir string, cpus, clients int, flushInterval time.Duration) (*Server, error) {
	data := filepath.Join(dir, "data")
	args := []string{"-httpListenAddr=127.0.0.1:0", "-storageDataPath=" + data, "-inmemoryDataFlushInterval=" + flushInterval.String(), "-retentionPeriod=20y"}
	if t.Durability != "reference-default" {
		args = append(args, "-storage.durability="+t.Durability)
	}
	logs := new(startupLog)
	s := &Server{
		cmd: command(ctx, t.exe, dir, cpus, args...),
		Client: &http.Client{
			Transport:     &http.Transport{DisableCompression: true, MaxIdleConnsPerHost: clients},
			Timeout:       45 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		done: make(chan struct{}),
	}
	s.cmd.Stdout, s.cmd.Stderr = logs, logs
	if err := s.cmd.Start(); err != nil {
		return nil, err
	}
	go func() { s.exitErr = s.cmd.Wait(); close(s.done) }()
	ready := false
	defer func() {
		if !ready {
			_, _ = s.Stop()
		}
	}()
	deadline, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-s.done:
			return nil, fmt.Errorf("server exited during startup: %v", s.exitErr)
		case <-deadline.Done():
			return nil, errors.New("server startup timed out")
		case <-tick.C:
			port := logs.port()
			if port == "" {
				continue
			}
			s.Base = "http://127.0.0.1:" + port
			if _, _, err := s.Call(deadline, "/health", nil); err != nil {
				continue
			}
			_, flags, err := s.Call(deadline, "/flags", nil)
			if err != nil || !bytes.Contains(flags, []byte("-storageDataPath="+strconv.Quote(data)+"\n")) {
				return nil, errors.New("server did not confirm the disposable storage path")
			}
			if t.Durability != "reference-default" && !bytes.Contains(flags, []byte("-storage.durability="+strconv.Quote(t.Durability)+"\n")) {
				return nil, errors.New("server did not confirm the requested durability")
			}
			ready = true
			return s, nil
		}
	}
}

func (s *Server) Stop() (Usage, error) {
	s.Client.CloseIdleConnections()
	var rss int64
	var rssErr error
	if runtime.GOOS == "linux" {
		rss, rssErr = linuxPeakRSS(s.cmd.Process.Pid)
	}
	// Reap the child even if the measurement failed.
	_ = s.cmd.Process.Signal(os.Interrupt)
	select {
	case <-s.done:
	case <-time.After(30 * time.Second):
		_ = s.cmd.Process.Kill()
		<-s.done
		return Usage{}, errors.New("graceful exit timed out")
	}
	p := s.cmd.ProcessState
	if runtime.GOOS != "linux" {
		rss = peakRSS(p)
	}
	return Usage{UserMS: float64(p.UserTime()) / float64(time.Millisecond), SystemMS: float64(p.SystemTime()) / float64(time.Millisecond), PeakRSS: rss}, errors.Join(s.exitErr, rssErr)
}

func Form(query string) []byte {
	return []byte(url.Values{"query": {query}, "allow_partial_response": {"0"}}.Encode())
}

func (s *Server) Request(ctx context.Context, path string, body []byte, consume func(io.Reader) error) (int, error) {
	method := http.MethodGet
	if body != nil {
		method = http.MethodPost
	}
	req, err := http.NewRequestWithContext(ctx, method, s.Base+path, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("AccountID", "28")
	req.Header.Set("ProjectID", "4")
	req.Header.Set("Accept-Encoding", "identity")
	if strings.HasPrefix(path, "/insert/") {
		req.Header.Set("Content-Type", "application/x-ndjson")
	} else if body != nil {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	res, err := s.Client.Do(req)
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	status := res.StatusCode
	if status != 200 && status != 204 {
		data, _ := io.ReadAll(io.LimitReader(res.Body, 512))
		return status, fmt.Errorf("HTTP %d: %s", status, bytes.TrimSpace(data))
	}
	for _, v := range res.Header.Values("VL-Partial-Response") {
		if !strings.EqualFold(v, "false") {
			return status, errors.New("partial response")
		}
	}
	if n := res.Header.Get("X-Open-VLogs-Skipped"); n != "" && n != "0" {
		return status, fmt.Errorf("server skipped %s input rows", n)
	}
	if err := consume(res.Body); err != nil {
		return status, err
	}
	if res.Trailer.Get("X-Open-VLogs-Error") != "" {
		return status, errors.New("query error after partial body")
	}
	return status, nil
}

func (s *Server) Call(ctx context.Context, path string, body []byte) (int, []byte, error) {
	var payload []byte
	status, err := s.Request(ctx, path, body, func(r io.Reader) error {
		const limit = 1 << 20
		var err error
		payload, err = io.ReadAll(io.LimitReader(r, limit+1))
		if len(payload) > limit {
			return errors.New("oversized response")
		}
		return err
	})
	return status, payload, err
}
