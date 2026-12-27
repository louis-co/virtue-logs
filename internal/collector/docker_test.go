package collector

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"golang.org/x/sys/unix"
)

const (
	dockerTestID  = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	dockerTestUID = "fa129220-0eda-4013-b300-914df7badc30"
)

func dockerLine(msg string) string {
	return fmt.Sprintf(`{"log":%q,"stream":"stderr","time":"2026-08-03T12:00:00.123456789Z"}`+"\n", msg+"\n")
}

func dockerFixture(t *testing.T) (FileConfig, string, string) {
	t.Helper()
	cfg := fileConfig(t, "")
	cfg.Pod = &PodConfig{Root: t.TempDir(), DockerRoot: filepath.Join(t.TempDir(), "containers"), Offline: true, NodeName: "worker"}
	link := filepath.Join(cfg.Pod.Root, "apps_cart-42_"+dockerTestUID, "web/2.log")
	if err := os.MkdirAll(filepath.Dir(link), 0700); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(cfg.Pod.DockerRoot, dockerTestID, dockerTestID+"-json.log")
	appendFile(t, target, dockerLine("first"))
	return cfg, link, target
}

func dockerLink(t *testing.T, link, target string) {
	t.Helper()
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
}

func TestDockerPodLogRestartAndRotation(t *testing.T) {
	cfg, link, target := dockerFixture(t)
	dockerLink(t, link, target)
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	poll(t, f)
	sink.messages(t, "first")
	row := sink.received[0].row
	if row.Time != sink.now.UnixNano()+123456789 {
		t.Fatal(row.Time)
	}
	for k, want := range map[string]string{
		"kubernetes.pod_namespace": "apps", "kubernetes.pod_name": "cart-42", "kubernetes.pod_uid": dockerTestUID,
		"kubernetes.pod_node_name": "worker", "kubernetes.container_name": "web", "kubernetes.container_id": dockerTestID,
		"kubernetes.container_restart_count": "2", "output_stream": "stderr",
		"_stream": `{kubernetes.container_name="web",kubernetes.pod_name="cart-42",kubernetes.pod_namespace="apps"}`,
	} {
		if got := row.Fields[k]; got != want {
			t.Errorf("%s=%q, want %q", k, got, want)
		}
	}
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	state, err := loadCheckpoints(cfg.CheckpointsPath)
	if err != nil || len(state) != 1 {
		t.Fatal(state, err)
	}
	for _, cp := range state {
		if cp.Path != link || cp.Offset != int64(len(dockerLine("first"))) {
			t.Fatal(cp)
		}
	}
	appendFile(t, target, dockerLine("resumed"))
	f = openFiles(t, cfg, sink.server())
	poll(t, f)
	sink.messages(t, "first", "resumed")
	if err := os.Rename(target, target+".1"); err != nil {
		t.Fatal(err)
	}
	appendFile(t, target+".1", dockerLine("late"))
	appendFile(t, target, dockerLine("new"))
	poll(t, f)
	sink.messages(t, "first", "resumed", "late", "new")
	if f.stats.Rotations.Load() != 1 {
		t.Fatal("failed to track the runtime inode change")
	}
	sink.now = sink.now.Add(2 * cfg.RotationWait)
	poll(t, f)
	if len(f.active) != 1 {
		t.Fatal("rotated descriptor not retired")
	}
}

func TestDockerPodLinksOptInAndExclusions(t *testing.T) {
	cfg, link, target := dockerFixture(t)
	dockerLink(t, link, target)
	for _, mode := range []string{"ordinary glob", "ordinary literal", "disabled", "pod exclusion", "path exclusion", "target exclusion"} {
		t.Run(mode, func(t *testing.T) {
			c := fileConfig(t, "")
			pod := *cfg.Pod
			c.Pod = &pod
			switch mode {
			case "ordinary glob":
				c.Pod = nil
				c.Rules[0].Glob = filepath.Join(pod.Root, "**/*.log")
			case "ordinary literal":
				c.Pod = nil
				c.Rules[0].Glob = link
			case "disabled":
				pod.DockerRoot = ""
			case "pod exclusion":
				pod.ExcludeFilter = "kubernetes.pod_namespace:=apps"
			case "path exclusion":
				c.Rules[0].ExcludeGlob = link
			case "target exclusion":
				c.Rules[0].ExcludeGlob = target
			}
			sink := newFileSink()
			f := openFiles(t, c, sink.server())
			poll(t, f)
			sink.messages(t)
			if len(f.active)+len(f.state) != 0 {
				t.Fatal("link opened")
			}
		})
	}
}

func TestDockerPodInvalidLinks(t *testing.T) {
	for _, mode := range []string{"outside", "root prefix", "relative", "traversal", "chain", "linked directory", "linked leaf", "hard link", "fifo", "wrong filename", "short ID", "uppercase", "wrong pod", "wrong container", "invalid restart", "restart alias", "pod parent"} {
		t.Run(mode, func(t *testing.T) {
			cfg, link, target := dockerFixture(t)
			root := cfg.Pod.DockerRoot
			dest := target
			switch mode {
			case "outside":
				dest = filepath.Join(t.TempDir(), dockerTestID, filepath.Base(target))
			case "root prefix":
				dest = filepath.Join(root+"-other", dockerTestID, filepath.Base(target))
			case "relative":
				var err error
				dest, err = filepath.Rel(filepath.Dir(link), target)
				if err != nil {
					t.Fatal(err)
				}
			case "traversal":
				dest = root + "/" + dockerTestID + "/../" + dockerTestID + "/" + filepath.Base(target)
			case "chain":
				dest = filepath.Join(root, "alias")
				dockerLink(t, dest, target)
			case "linked directory", "linked leaf", "hard link", "fifo":
				path := target
				if mode == "linked directory" {
					path = filepath.Dir(target)
				}
				if err := os.Rename(path, path+".saved"); err != nil {
					t.Fatal(err)
				}
				switch mode {
				case "hard link":
					if err := os.Link(path+".saved", path); err != nil {
						t.Fatal(err)
					}
				case "fifo":
					if err := unix.Mkfifo(path, 0600); err != nil {
						t.Fatal(err)
					}
				default:
					dockerLink(t, path, path+".saved")
				}
			case "wrong filename":
				dest = filepath.Join(root, dockerTestID, strings.Repeat("b", 64)+"-json.log")
			case "short ID":
				dest = strings.ReplaceAll(target, dockerTestID, dockerTestID[:12])
			case "uppercase":
				dest = strings.ReplaceAll(target, dockerTestID, strings.ToUpper(dockerTestID))
			case "wrong pod":
				link = filepath.Join(cfg.Pod.Root, "foo/web/2.log")
			case "wrong container":
				link = filepath.Join(filepath.Dir(filepath.Dir(link)), "bad_name/2.log")
			case "invalid restart":
				link = filepath.Join(filepath.Dir(link), "wrong.log")
			case "restart alias":
				link = filepath.Join(filepath.Dir(link), "02.log")
			case "pod parent":
				dir := filepath.Dir(link)
				if err := os.Remove(dir); err != nil {
					t.Fatal(err)
				}
				outside := t.TempDir()
				dockerLink(t, dir, outside)
				link = filepath.Join(outside, "2.log")
			}
			if mode == "outside" || mode == "root prefix" || mode == "wrong filename" || mode == "short ID" || mode == "uppercase" {
				appendFile(t, dest, dockerLine("forbidden"))
			}
			if err := os.MkdirAll(filepath.Dir(link), 0700); err != nil {
				t.Fatal(err)
			}
			dockerLink(t, link, dest)
			sink := newFileSink()
			f := openFiles(t, cfg, sink.server())
			poll(t, f)
			sink.messages(t)
			if len(f.active)+len(f.state) != 0 {
				t.Fatal("invalid link opened")
			}
		})
	}
}

func TestDockerRootValidationAndRefresh(t *testing.T) {
	cfg, link, target := dockerFixture(t)
	dockerLink(t, link, target)
	root := cfg.Pod.DockerRoot
	alias := filepath.Join(t.TempDir(), "alias")
	dockerLink(t, alias, filepath.Dir(root))
	for _, bad := range []string{"/", "relative", root + "/*", root + "/../containers", root + "/", target, alias, filepath.Join(alias, "containers")} {
		pod := *cfg.Pod
		pod.DockerRoot = bad
		if _, err := newPodCatalog(pod); err == nil {
			t.Errorf("accepted invalid root %q", bad)
		}
	}
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	poll(t, f)
	appendFile(t, target, dockerLine("pending"))
	if err := os.Rename(root, root+".old"); err != nil {
		t.Fatal(err)
	}
	dockerLink(t, root, root+".old")
	if err := f.Poll(t.Context()); err != logAccess {
		t.Fatal("root substitution did not pause reads", err)
	}
	if _, err := f.scan(t.Context(), false, false); err != logAccess {
		t.Fatal("reads resumed before a successful refresh", err)
	}
	sink.messages(t, "first")
	if err := os.Remove(root); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(root+".old", root); err != nil {
		t.Fatal(err)
	}
	poll(t, f)
	sink.messages(t, "first", "pending")

	// An invalid replacement revokes the open descriptor immediately.
	appendFile(t, target, dockerLine("stale"))
	if err := os.Remove(link); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), dockerTestID, filepath.Base(target))
	appendFile(t, outside, dockerLine("outside"))
	dockerLink(t, link, outside)
	poll(t, f)
	sink.messages(t, "first", "pending")
	if len(f.active) != 0 {
		t.Fatal("obsolete handle still active")
	}
}

func TestDockerPodAPIAuthorization(t *testing.T) {
	cfg, link, target := dockerFixture(t)
	dockerLink(t, link, target)
	var mode atomic.Int32
	const (
		allowed = iota
		denied
		wrongID
		missingID
		restarted
		excluded
	)
	nextID := strings.Repeat("b", 64)
	api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m := mode.Load()
		id, restart := dockerTestID, 2
		switch m {
		case denied:
			w.WriteHeader(http.StatusForbidden)
			return
		case wrongID:
			id = strings.Repeat("a", 64)
		case missingID:
			id = ""
		case restarted:
			id, restart = nextID, 3
		}
		fmt.Fprintf(w, `{"items":[{"metadata":{"namespace":"apps","name":"cart-42","uid":%q,"labels":{"skip":"%t","app":"cart"}},
			"spec":{"nodeName":"worker"},"status":{"containerStatuses":[{"name":"web","containerID":"docker://%s","restartCount":%d}]}}]}`,
			dockerTestUID, m == excluded, id, restart)
	}))
	defer api.Close()
	t.Setenv("OV_TEST_DOCKER_API", "fixture")
	p := cfg.Pod
	p.Offline, p.APIServer, p.CAFile, p.Bearer = false, api.URL, testCA(t, api), Secret{Env: "OV_TEST_DOCKER_API"}
	p.IncludePodLabels, p.ExcludeFilter = true, "kubernetes.pod_labels.skip:=true"
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	poll(t, f)
	sink.messages(t, "first")
	if sink.received[0].row.Fields["kubernetes.pod_labels.app"] != "cart" {
		t.Fatal("missing API metadata")
	}
	appendFile(t, target, dockerLine("pending"))
	mode.Store(denied)
	if err := f.Poll(t.Context()); err != podDiscovery {
		t.Fatal("failed refresh did not pause reads", err)
	}
	if _, err := f.scan(t.Context(), false, false); err != podDiscovery {
		t.Fatal("stale discovery metadata was reused", err)
	}
	for _, m := range []int32{wrongID, missingID, restarted, excluded} {
		mode.Store(m)
		poll(t, f)
		if len(f.active) != 0 {
			t.Fatalf("unauthorized source still attached for mode %d", m)
		}
		sink.messages(t, "first")
	}
	mode.Store(allowed)
	poll(t, f)
	sink.messages(t, "first", "pending")

	// Old and current restart links coexist on disk. Only the newly
	// authorized container can supply additional records.
	appendFile(t, target, dockerLine("old restart"))
	next := filepath.Join(p.DockerRoot, nextID, nextID+"-json.log")
	appendFile(t, next, dockerLine("new restart"))
	dockerLink(t, filepath.Join(filepath.Dir(link), "3.log"), next)
	mode.Store(restarted)
	poll(t, f)
	sink.messages(t, "first", "pending", "new restart")
	row := sink.received[2].row.Fields
	if row["kubernetes.container_id"] != nextID || row["kubernetes.container_restart_count"] != "3" || len(f.active) != 1 {
		t.Fatal(row)
	}
}
