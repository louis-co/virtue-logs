package cluster

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/store"
)

// Supply a trusted Open VLogs executable from before the optional counts
// extension. This never connects to an existing server or data directory.
func previousNode(t *testing.T, exe string, nodes ...string) string {
	t.Helper()
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	args := []string{"-httpListenAddr=127.0.0.1:0", "-demo.disable", "-storageDataPath=" + filepath.Join(dir, "data"), "-retentionPeriod=10y", "-futureRetention=10y"}
	if len(nodes) > 0 {
		args = append(args, "-storageNode="+strings.Join(nodes, ","))
	}
	cmd := exec.CommandContext(ctx, exe, args...)
	cmd.Dir = dir
	cmd.Env = []string{"TZ=UTC", "HOME=" + dir}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	ready := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(stderr)
		for sc.Scan() {
			if _, s, ok := strings.Cut(sc.Text(), "listening at http://127.0.0.1:"); ok {
				port, _, _ := strings.Cut(s, "/")
				if _, err := strconv.ParseUint(port, 10, 16); err == nil {
					ready <- "http://127.0.0.1:" + port
					break
				}
			}
		}
		_, _ = io.Copy(io.Discard, stderr)
		done <- cmd.Wait()
		close(done)
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Signal(os.Interrupt)
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("previous process shutdown: %v", err)
			}
		case <-time.After(5 * time.Second):
			cancel()
			<-done
			t.Error("previous process did not stop")
		}
	})
	select {
	case base := <-ready:
		return base
	case err := <-done:
		t.Fatalf("previous binary startup: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("previous server startup timeout")
	}
	return ""
}

func TestCountsCompatibilityProcess(t *testing.T) {
	exe := os.Getenv("OPEN_VLOGS_TEST_LEGACY_BINARY")
	if exe == "" {
		t.Skip("set OPEN_VLOGS_TEST_LEGACY_BINARY to a pre-reduction Open VLogs binary")
	}
	if !filepath.IsAbs(exe) {
		t.Fatal("use an absolute legacy binary path")
	}
	ref, shards := countData(t, 7201)
	old := &measuredPeer{url: previousNode(t, exe)}
	fresh := measure(t, shards[0])
	seed := countClient(t, false, old)
	err := shards[1].Scan(t.Context(), tenant, store.ScanOptions{}, func(rows []logdata.Row) error {
		return seed.Write(t.Context(), tenant, rows)
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := seed.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	mixed := countClient(t, false, fresh, old)
	current := countPublic(t, mixed, search.Policy{})
	previous := previousNode(t, exe, old.url, fresh.url)
	local := countPublic(t, ref, search.Policy{})
	cases := []countCase{
		{"query", "* | stats count() n", nil},
		{"query", "level:=error | stats by (app) count() n, sum_len(_msg) bytes | sort by (app)", nil},
		{"hits", "*", url.Values{"step": {"6s"}, "field": {"app"}}},
		{"stats_query_range", "* | stats by (app) count() n | sort by (_time,app)", url.Values{"step": {"10s"}}},
	}
	for _, tc := range cases {
		want := countCall(t, local, tc, 200, "false")
		for _, base := range []string{current, previous} {
			if got := countCall(t, base, tc, 200, "false"); !bytes.Equal(got, want) {
				t.Fatalf("%s: %.220s vs %.220s", tc.q, got, want)
			}
		}
	}
	status := mixed.Nodes()
	n := uint64(len(cases))
	if status[0].ReducedScans != n || status[0].Read != 0 || status[1].ReducedScans != 0 || status[1].Read == 0 || status[0].Requests != n || status[1].Requests != n {
		t.Fatalf("expected concurrent raw and reduced scans without replay: %+v", status)
	}
	if fresh.calls.Load() != int64(2*n) || fresh.offered.Load() != int64(n) {
		t.Fatal("old frontend must use only raw scans")
	}
	t.Logf("new + old leaves, both frontend generations, %d queries each, %d legacy rows and %d reduced groups on the new frontend", n, status[1].Read, status[0].ReducedGroups)
}
