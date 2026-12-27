// Package deployment checks the shipped examples. The optional process tests
// use temporary directories and loopback listeners only, never a container API.
package deployment

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"
)

type service struct {
	Command     []string
	User        string
	ReadOnly    bool `yaml:"read_only"`
	Healthcheck struct{ Test []string }
	Ports       []string
	Volumes     []string
	Image       string
}

func composeServices(t *testing.T, name string) map[string]service {
	t.Helper()
	raw, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	var cfg struct{ Services map[string]service }
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		t.Fatal(err)
	}
	if len(cfg.Services) == 0 {
		t.Fatal("empty Compose project")
	}
	return cfg.Services
}

func TestComposeDefaults(t *testing.T) {
	for _, project := range []string{"compose.yaml", "compose.cluster.yaml"} {
		services := composeServices(t, project)
		used := map[string]bool{}
		for name, s := range services {
			if s.User != "65532:65532" || !s.ReadOnly || len(s.Healthcheck.Test) != 4 || s.Healthcheck.Test[2] != "-healthcheck" {
				t.Errorf("%s: unsafe defaults or missing health command", name)
			}
			if strings.HasPrefix(name, "storage-") && len(s.Ports) > 0 {
				t.Fatal("storage published on host")
			}
			for _, p := range s.Ports {
				if !strings.HasPrefix(p, "127.0.0.1:") {
					t.Fatalf("non-loopback binding %s", p)
				}
			}
			for _, mount := range s.Volumes {
				if used[mount] {
					t.Fatalf("shared data directory %s", mount)
				}
				used[mount] = true
			}
		}
	}
}

func deploymentDir(t *testing.T) string {
	t.Helper()
	dir := os.Getenv("OPEN_VLOGS_DEPLOY_CHECK_DIR")
	if dir == "" {
		t.Skip("render the fixtures with deploy/verify.sh")
	}
	return dir
}

const component = "app.kubernetes.io/component"

type manifest struct {
	Kind     string
	Metadata struct {
		Name, Namespace string
		Labels          map[string]string
	}
	Spec struct {
		ServiceName string `yaml:"serviceName"`
		Replicas    int
		ClusterIP   string `yaml:"clusterIP"`
		Selector    map[string]any
		Ingress     []struct {
			From []struct {
				PodSelector struct {
					MatchLabels map[string]string `yaml:"matchLabels"`
				} `yaml:"podSelector"`
			}
		}
		Claims   []any `yaml:"volumeClaimTemplates"`
		Template struct {
			Metadata struct{ Labels map[string]string }
			Spec     struct {
				Automount *bool  `yaml:"automountServiceAccountToken"`
				Account   string `yaml:"serviceAccountName"`
				Security  struct {
					UID int `yaml:"runAsUser"`
				} `yaml:"securityContext"`
				Containers []struct {
					Args      []string
					Resources struct{ Requests, Limits map[string]string }
					Env       []struct{ Name string }
					Security  struct {
						ReadOnly bool `yaml:"readOnlyRootFilesystem"`
					} `yaml:"securityContext"`
					Ready map[string]any `yaml:"readinessProbe"`
					Live  map[string]any `yaml:"livenessProbe"`
				}
			}
		}
	}
	Rules []struct {
		APIGroups        []string `yaml:"apiGroups"`
		Verbs, Resources []string
	}
	RoleRef  map[string]string `yaml:"roleRef"`
	Subjects []map[string]string
}

func discoveryFixture(name string) bool {
	return name == "discovery" || name == "docker-discovery" || name == "watch" || name == "metadata"
}

func TestRenderedHelmTopology(t *testing.T) {
	files, err := filepath.Glob(filepath.Join(deploymentDir(t), "helm", "*.yaml"))
	if err != nil || len(files) == 0 {
		t.Fatal("missing Helm fixtures", err)
	}
	for _, file := range files {
		t.Run(filepath.Base(file), func(t *testing.T) {
			f, err := os.Open(file)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			workloads, services := map[string]manifest{}, map[string]manifest{}
			discovery := discoveryFixture(strings.TrimSuffix(filepath.Base(file), ".yaml"))
			var account, clusterRole, binding string
			d := yaml.NewDecoder(f)
			for {
				var m manifest
				if err := d.Decode(&m); err == io.EOF {
					break
				} else if err != nil {
					t.Fatal(err)
				}
				role := m.Metadata.Labels[component]
				switch m.Kind {
				case "Service":
					services[m.Metadata.Name] = m
				case "StatefulSet", "Deployment", "DaemonSet":
					workloads[role] = m
				case "Secret":
					t.Fatal("chart emitted secret values")
				case "Role", "RoleBinding":
					t.Fatal("unexpected namespaced RBAC")
				case "ServiceAccount":
					if !discovery || account != "" || m.Metadata.Namespace != "logs" || m.Metadata.Name != "trial-open-vlogs-agent" {
						t.Fatal("unexpected service account")
					}
					account = m.Metadata.Name
				case "ClusterRoleBinding":
					bindTo := []map[string]string{{"kind": "ServiceAccount", "name": "trial-open-vlogs-agent", "namespace": "logs"}}
					ref := map[string]string{"kind": "ClusterRole", "apiGroup": "rbac.authorization.k8s.io", "name": m.Metadata.Name}
					if !discovery || binding != "" || !reflect.DeepEqual(m.Subjects, bindTo) || !reflect.DeepEqual(m.RoleRef, ref) {
						t.Fatal("unexpected discovery binding")
					}
					binding = m.Metadata.Name
				case "ClusterRole":
					verbs := []string{"list"}
					if filepath.Base(file) == "watch.yaml" {
						verbs = append(verbs, "watch")
					}
					want := map[string][]string{"pods": verbs}
					if filepath.Base(file) == "metadata.yaml" {
						want["namespaces"] = []string{"list"}
						want["nodes"] = []string{"get"}
					}
					if !discovery || clusterRole != "" || len(m.Rules) != len(want) {
						t.Fatal("unexpected discovery rules")
					}
					for _, rule := range m.Rules {
						if !slices.Equal(rule.APIGroups, []string{""}) || len(rule.Resources) != 1 || len(rule.Verbs) == 0 || !slices.Equal(want[rule.Resources[0]], rule.Verbs) {
							t.Fatal("incorrect discovery permissions")
						}
						delete(want, rule.Resources[0])
					}
					clusterRole = m.Metadata.Name
				case "NetworkPolicy":
					if role == "storage" {
						if len(m.Spec.Ingress) != 1 {
							t.Fatal("storage ingress")
						}
						var allowed []string
						for _, peer := range m.Spec.Ingress[0].From {
							allowed = append(allowed, peer.PodSelector.MatchLabels[component])
						}
						slices.Sort(allowed)
						if !slices.Equal(allowed, []string{"insert", "select"}) {
							t.Fatal("storage peers", allowed)
						}
					}
				}
			}
			if len(workloads) == 0 {
				t.Fatal("empty Helm deployment")
			}
			for name, svc := range services {
				labels := workloads[svc.Metadata.Labels[component]].Spec.Template.Metadata.Labels
				if len(svc.Spec.Selector) == 0 {
					t.Fatalf("no selector on %s", name)
				}
				for k, v := range svc.Spec.Selector {
					if labels[k] != v {
						t.Fatalf("service %s cannot select pods", name)
					}
				}
			}
			if discovery && (account == "" || clusterRole == "" || binding != clusterRole) {
				t.Fatal("missing discovery account, role or binding")
			}
			for role, w := range workloads {
				pod := w.Spec.Template.Spec
				if pod.Security.UID != 65532 || len(pod.Containers) != 1 {
					t.Fatal("pod identity", role)
				}
				c := pod.Containers[0]
				if !c.Security.ReadOnly || c.Ready == nil || c.Live == nil || len(c.Resources.Requests) < 2 || len(c.Resources.Limits) < 2 {
					t.Fatal("missing resource limits, probes or read-only root", role)
				}
				wantAccount := ""
				if role == "agent" {
					wantAccount = account
				}
				if pod.Automount == nil || *pod.Automount != (wantAccount != "") || pod.Account != wantAccount {
					t.Fatal("unexpected API access", role)
				}
				if w.Kind == "StatefulSet" && (services[w.Spec.ServiceName].Spec.ClusterIP != "None" || len(w.Spec.Claims) != 1) {
					t.Fatal("missing governing service or per-pod claim", role)
				}
				switch role {
				case "agent":
					for _, e := range c.Env {
						if e.Name == "OV_ADMIN_TOKEN" {
							t.Fatal("agent received administrator credential")
						}
					}
					target := workloads["single"].Metadata.Name
					if target == "" {
						target = workloads["insert"].Metadata.Name
					}
					if target == "" || !strings.Contains(strings.Join(c.Args, " "), "://"+target+":9428/insert/") {
						t.Fatal("unresolvable relay target")
					}
					if w.Kind == "DaemonSet" {
						if _, ok := services[w.Metadata.Name]; ok || !slices.Contains(c.Args, "-httpListenAddr=127.0.0.1:9429") {
							t.Fatal("node relay exposed")
						}
					}
				case "insert", "select":
					storage := workloads["storage"]
					var addrs []string
					for i := range storage.Spec.Replicas {
						addrs = append(addrs, fmt.Sprintf("%s-%d.%s:9428", storage.Metadata.Name, i, storage.Spec.ServiceName))
					}
					if len(addrs) == 0 || !slices.Contains(c.Args, "-storageNode="+strings.Join(addrs, ",")) {
						t.Fatal("incorrect storage peer set", role)
					}
					if slices.Contains(c.Args, "-insert.disable") != (role == "select") || slices.Contains(c.Args, "-select.disable") != (role == "insert") {
						t.Fatal("wrong public routes", role)
					}
				case "storage":
					if !slices.Contains(c.Args, "-select.disablePublic") || !slices.Contains(c.Args, "-insert.disablePublic") ||
						slices.Contains(c.Args, "-select.disable") || slices.Contains(c.Args, "-insert.disable") {
						t.Fatal("public storage API enabled")
					}
				}
			}
		})
	}
}

// Start the exact Compose argument lists against local binaries, rewriting
// container DNS, bind addresses and persistent paths to isolated test values.
func startService(t *testing.T, dir string, s service, peers map[string]string) string {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	args := slices.Clone(s.Command)
	for i, v := range args {
		switch {
		case strings.HasPrefix(v, "-httpListenAddr="):
			v = "-httpListenAddr=" + addr
		case v == "-tmpDataPath=/data":
			v = "-tmpDataPath=spool"
		case v == "-storageDataPath=/data":
			v = "-storageDataPath=storage"
		default:
			for name, actual := range peers {
				v = strings.ReplaceAll(v, name+":9428", actual)
			}
		}
		if (strings.HasPrefix(v, "-remoteWrite.url=") || strings.HasPrefix(v, "-storageNode=")) && !strings.Contains(v, "127.0.0.1:") {
			t.Fatal("non-loopback endpoint")
		}
		args[i] = v
	}
	probe := s.Healthcheck.Test
	exe := filepath.Join(dir, filepath.Base(probe[1]))
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, exe, args...)
	cmd.Dir = t.TempDir()
	cmd.Env = []string{"HOME=" + cmd.Dir, "TZ=UTC"}
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait(); close(done) }()
	t.Cleanup(func() {
		_ = cmd.Process.Signal(os.Interrupt)
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("service stopped: %v: %s", err, output.String())
			}
		case <-time.After(20 * time.Second):
			_ = cmd.Process.Kill()
			<-done
			t.Error("service shutdown timed out")
		}
	})
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		check := exec.CommandContext(ctx, exe, probe[2], "-httpListenAddr="+addr)
		check.Dir, check.Env = cmd.Dir, cmd.Env
		if err := check.Run(); err == nil {
			return addr
		}
		select {
		case err := <-done:
			t.Fatalf("service exited before readiness: %v: %s", err, output.String())
		case <-time.After(30 * time.Millisecond):
		}
	}
	t.Fatal("healthcheck timed out")
	return ""
}

func TestComposeProcesses(t *testing.T) {
	dir := deploymentDir(t)
	for _, project := range []string{"compose.yaml", "compose.cluster.yaml"} {
		t.Run(project, func(t *testing.T) {
			cfg := composeServices(t, project)
			peers := map[string]string{}
			for _, name := range []string{"storage-0", "storage-1", "insert", "select", "open-vlogs", "agent"} {
				if s, ok := cfg[name]; ok {
					peers[name] = startService(t, dir, s, peers)
				}
			}
			write, read := peers["insert"], peers["select"]
			if peers["open-vlogs"] != "" {
				write, read = peers["open-vlogs"], peers["open-vlogs"]
			}
			client := &http.Client{Transport: &http.Transport{}, Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
			defer client.CloseIdleConnections()
			post := func(addr, route, data string) string {
				t.Helper()
				req, err := http.NewRequestWithContext(t.Context(), "POST", "http://"+addr+route, strings.NewReader(data))
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("AccountID", "7")
				req.Header.Set("ProjectID", "4")
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				res, err := client.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer res.Body.Close()
				raw, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
				if err != nil || res.StatusCode != 200 {
					t.Fatalf("%s status %d: %s %v", route, res.StatusCode, raw, err)
				}
				return string(raw)
			}
			for i, dest := range []string{write, peers["agent"]} {
				post(dest, "/insert/jsonline?_stream_fields=service", fmt.Sprintf("{\"service\":\"demo\",\"_msg\":\"packet-%d\"}\n", i))
			}
			deadline := time.Now().Add(10 * time.Second)
			for time.Now().Before(deadline) {
				rows := post(read, "/select/logsql/query", "query=*")
				if strings.Count(rows, "packet-") == 2 && strings.Contains(rows, "packet-0") && strings.Contains(rows, "packet-1") {
					return
				}
				time.Sleep(50 * time.Millisecond)
			}
			t.Fatal("direct and relayed events did not both arrive")
		})
	}
}
