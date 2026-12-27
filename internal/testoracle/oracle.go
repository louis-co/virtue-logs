// Package testoracle starts an isolated, opt-in VictoriaLogs release for
// black-box HTTP comparisons against synthetic fixtures. It never downloads
// software or connects to an existing database.
package testoracle

import (
	"context"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// Start returns the base URL and a loopback client. Callers should pass only
// synthetic fixtures. Tests skip when the reference binary has not been set.
func Start(t testing.TB) (string, *http.Client) {
	t.Helper()
	return StartWithFlags(t)
}

// StartWithFlags accepts test-specific compatibility flags for the isolated
// release. The process still binds to a private ephemeral loopback address.
func StartWithFlags(t testing.TB, flags ...string) (string, *http.Client) {
	t.Helper()
	binary := os.Getenv("OPEN_VLOGS_TEST_REFERENCE_BINARY")
	if binary == "" {
		t.Skip("set OPEN_VLOGS_TEST_REFERENCE_BINARY to a local VictoriaLogs executable")
	}
	exe, err := filepath.Abs(binary)
	if err != nil {
		t.Fatal(err)
	}
	reservation, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := reservation.Addr().String()
	if err := reservation.Close(); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	args := []string{"-httpListenAddr=" + addr, "-storageDataPath=" + filepath.Join(dir, "data"), "-retentionPeriod=10y", "-futureRetention=10y", "-loggerLevel=WARN"}
	cmd := exec.CommandContext(ctx, exe, append(args, flags...)...)
	cmd.Dir = dir
	cmd.Env = []string{"TZ=UTC", "HOME=" + dir}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan struct{})
	go func() { _ = cmd.Wait(); close(exited) }()
	t.Cleanup(func() {
		_ = cmd.Process.Signal(os.Interrupt)
		select {
		case <-exited:
		case <-time.After(3 * time.Second):
			_ = cmd.Process.Kill()
			<-exited
		}
	})
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	t.Cleanup(client.CloseIdleConnections)
	base := "http://" + addr
	deadline := time.After(10 * time.Second)
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-exited:
			t.Fatalf("reference process exited during startup: %v", cmd.ProcessState)
		case <-deadline:
			t.Fatal("local reference service did not become ready")
		case <-ticker.C:
			res, err := client.Get(base + "/health")
			if err == nil {
				_ = res.Body.Close()
				if res.StatusCode == http.StatusOK {
					return base, client
				}
			}
		}
	}
}
