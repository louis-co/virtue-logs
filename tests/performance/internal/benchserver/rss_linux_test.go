package benchserver

import (
	"bufio"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"testing"
)

func TestServerPeakRSS(t *testing.T) {
	if os.Getenv("BENCH_RSS_CHILD") == "1" {
		stop := make(chan os.Signal, 1)
		signal.Notify(stop, os.Interrupt)
		fmt.Println("ready")
		<-stop
		return
	}
	// Fault in enough pages that using the parent's RSS fails clearly.
	parent := make([]byte, 128<<20)
	for i := 0; i < len(parent); i += os.Getpagesize() {
		parent[i] = 1
	}
	defer runtime.KeepAlive(parent)
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestServerPeakRSS$")
	cmd.Env = append(os.Environ(), "BENCH_RSS_CHILD=1")
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	if line, err := bufio.NewReader(out).ReadString('\n'); err != nil || line != "ready\n" {
		cmd.Process.Kill()
		cmd.Wait()
		t.Fatalf("child startup: %q %v", line, err)
	}
	s := &Server{Client: &http.Client{}, cmd: cmd, done: make(chan struct{})}
	go func() { s.exitErr = cmd.Wait(); close(s.done) }()
	usage, err := s.Stop()
	if err != nil || usage.PeakRSS <= 0 || usage.PeakRSS >= int64(len(parent))/2 {
		t.Fatalf("server usage: %+v, error: %v", usage, err)
	}
	t.Logf("child peak %d bytes with %d-byte parent allocation", usage.PeakRSS, len(parent))
}
