package senders

import (
	"context"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// The logging driver runs in the daemon, so this check needs a disposable
// Linux test daemon on the same host. Only a local, preloaded image is used.
func TestReleasedDockerSplunk(t *testing.T) {
	bin, cli, image := os.Getenv("OPEN_VLOGS_TEST_SERVER"), os.Getenv("OPEN_VLOGS_TEST_DOCKER"), os.Getenv("OPEN_VLOGS_TEST_DOCKER_IMAGE")
	socket := os.Getenv("OPEN_VLOGS_TEST_DOCKER_SOCKET")
	if bin == "" || cli == "" || image == "" || socket == "" {
		t.Skip("set OPEN_VLOGS_TEST_SERVER, OPEN_VLOGS_TEST_DOCKER, OPEN_VLOGS_TEST_DOCKER_IMAGE and OPEN_VLOGS_TEST_DOCKER_SOCKET")
	}
	if !filepath.IsAbs(socket) || strings.HasPrefix(image, "-") {
		t.Fatal("use a local socket path and a local shell image")
	}
	receivers := []string{"server"}
	agent := os.Getenv("OPEN_VLOGS_TEST_OVAGENT")
	if agent != "" {
		receivers = append(receivers, "relay")
	}
	for _, receiver := range receivers {
		for idx, format := range []string{"inline", "json", "raw"} {
			t.Run(receiver+"/"+format, func(t *testing.T) {
				project := strconv.Itoa(idx + 41)
				origin, _ := server(t, bin, "-splunk.tenantID=71:"+project, "-splunk.streamFields=source,sourcetype")
				observer := &relay{target: origin}
				if receiver == "relay" {
					observer.target = hecAgent(t, agent, origin, project)
				}
				gateway := httptest.NewServer(observer)
				defer gateway.Close()
				// A non-secret marker satisfies the driver's non-empty field.
				// It is accepted only by the unauthenticated loopback test server.
				dir := t.TempDir()
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				script := `echo 'first ✓'
echo '{"message":"second","ticket":203}'
echo 'third' >&2
echo 'last'`
				command := exec.CommandContext(ctx, path(t, cli), "--host", "unix://"+socket, "run",
					"--network=none", "--rm", "--pull=never", "--read-only", "--cap-drop=ALL",
					"--security-opt=no-new-privileges", "--log-driver=splunk",
					"--log-opt", "splunk-token=synthetic-local-marker",
					"--log-opt", "splunk-url="+gateway.URL, "--log-opt", "tag=fixture",
					"--log-opt", "splunk-format="+format, "--log-opt", "splunk-gzip="+strconv.FormatBool(format != "inline"),
					"--log-opt", "splunk-source=docker", "--log-opt", "splunk-sourcetype=container",
					"--entrypoint=/bin/sh", image, "-c", script)
				command.Dir = dir
				command.Env = environment(dir)
				output, err := command.CombinedOutput()
				if err != nil {
					t.Fatalf("logging driver: %v: %.600s\n%s", err, output, observer.summary())
				}
				stored := rows(t, origin, project)
				for until := time.Now().Add(5 * time.Second); len(stored) < 4 && time.Now().Before(until); {
					time.Sleep(30 * time.Millisecond)
					stored = rows(t, origin, project)
				}
				t.Log(observer.summary())
				if len(stored) != 4 || len(rows(t, origin, "")) != 0 {
					t.Fatalf("expected 4 isolated logs, got %d", len(stored))
				}
				var got []string
				for _, row := range stored {
					line := row["_msg"]
					stamp, err := time.Parse(time.RFC3339Nano, row["_time"])
					if err != nil || time.Since(stamp).Abs() > time.Minute || row["_stream"] != `{source="docker",sourcetype="container"}` || row["host"] == "" {
						t.Fatalf("unexpected metadata: %v", row)
					}
					if format == "raw" {
						if !strings.HasPrefix(line, "fixture ") {
							t.Fatalf("missing raw prefix: %q", line)
						}
						line = strings.TrimSpace(strings.TrimPrefix(line, "fixture "))
					} else if row["event.tag"] != "fixture" || row["event.source"] != map[bool]string{true: "stderr", false: "stdout"}[line == "third"] {
						t.Fatal(row)
					}
					if format == "json" && row["event.line.ticket"] == "203" {
						if line != "second" {
							t.Fatalf("lost structured message: %v", row)
						}
						line = `{"message":"second","ticket":203}`
					}
					got = append(got, line)
				}
				slices.Sort(got)
				if !slices.Equal(got, []string{"first ✓", "last", "third", `{"message":"second","ticket":203}`}) {
					t.Fatalf("unexpected output %q", got)
				}
				observer.mu.Lock()
				defer observer.mu.Unlock()
				accepted, probes := 0, 0
				for _, x := range observer.history {
					if x.method == "OPTIONS" && x.path == "/services/collector/event/1.0" && x.status == 200 {
						probes++
						continue
					}
					if x.method != "POST" || x.status != 200 || !strings.HasPrefix(x.path, "/services/collector") ||
						(format == "inline" && x.encoding != "" || format != "inline" && x.encoding != "gzip") {
						t.Errorf("unexpected %s %s %d %s", x.method, x.path, x.status, x.encoding)
					}
					accepted += x.accepted
				}
				if probes == 0 {
					t.Error("missing successful Docker HEC verification")
				}
				if accepted != 4 {
					t.Errorf("driver received acknowledgments for %d rows", accepted)
				}
			})
		}
	}
}

func hecAgent(t *testing.T, bin, target, project string) string {
	t.Helper()
	return relayAgent(t, bin, target, []string{"-splunk.tenantID=71:" + project, "-splunk.streamFields=source,sourcetype"})
}

func relayAgent(t *testing.T, bin, target string, extra []string, env ...string) string {
	t.Helper()
	dir := t.TempDir()
	addr := freeLoopback(t)
	args := []string{
		"-httpListenAddr=" + addr, "-tmpDataPath=" + dir,
		"-remoteWrite.url=" + target + "/insert/multitenant/native",
	}
	p := start(t, dir, bin, append(args, extra...), env...)
	base := "http://" + addr
	for until := time.Now().Add(5 * time.Second); time.Now().Before(until); {
		p.check(t)
		if res, err := local.Get(base + "/ready"); err == nil {
			res.Body.Close()
			if res.StatusCode == 200 {
				return base
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatal("relay startup timed out")
	return ""
}
