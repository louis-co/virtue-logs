package deployment

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

type helmObject struct {
	Kind     string
	Metadata struct {
		Name, Namespace string
		Labels          map[string]string
	}
	Data map[string]string
	Spec struct {
		Selector, Strategy map[string]any
		MinAvailable       int `yaml:"minAvailable"`
		MinReadySeconds    int `yaml:"minReadySeconds"`
		Template           struct {
			Spec struct {
				Security       map[string]any `yaml:"securityContext"`
				HostNetwork    bool           `yaml:"hostNetwork"`
				HostPID        bool           `yaml:"hostPID"`
				HostIPC        bool           `yaml:"hostIPC"`
				InitContainers []any          `yaml:"initContainers"`
				Volumes        []map[string]any
				Containers     []struct {
					Security map[string]any `yaml:"securityContext"`
					Args     []string
					Mounts   []map[string]any `yaml:"volumeMounts"`
					Env      []map[string]any
					EnvFrom  []any `yaml:"envFrom"`
				}
			}
		}
	}
}

func TestRenderedHelmSecurityAndRollouts(t *testing.T) {
	dir := filepath.Join(deploymentDir(t), "helm")
	names := []string{"custom-node-logs", "discovery", "docker-discovery", "watch", "metadata", "budgets", "isolated", "unbudgeted"}
	for _, topology := range []string{"cluster", "single"} {
		for _, agent := range []string{"none", "receiver", "node-logs", "docker-logs"} {
			for _, suffix := range []string{"", "-tls", "-secure"} {
				names = append(names, topology+"-"+agent+suffix)
			}
		}
	}
	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			f, err := os.Open(filepath.Join(dir, name+".yaml"))
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			workloads := map[string]helmObject{}
			budgets := map[string]int{}
			discovery := discoveryFixture(name)
			secure := strings.HasSuffix(name, "-secure") || discovery || name == "budgets"
			tls := secure || strings.HasSuffix(name, "-tls")
			cluster := strings.HasPrefix(name, "cluster-") || discovery || name == "budgets" || name == "unbudgeted"
			receiver := strings.Contains(name, "-receiver") || name == "budgets"
			nodes := strings.Contains(name, "-node-logs") || strings.Contains(name, "-docker-logs") || discovery
			policy := false
			d := yaml.NewDecoder(f)
			for {
				var obj helmObject
				if err := d.Decode(&obj); err == io.EOF {
					break
				} else if err != nil {
					t.Fatal(err)
				}
				role := obj.Metadata.Labels[component]
				switch obj.Kind {
				case "StatefulSet", "Deployment", "DaemonSet":
					workloads[role] = obj
				case "ConfigMap":
					if !secure || policy || obj.Metadata.Name != "trial-open-vlogs-access" {
						t.Fatal("unexpected ConfigMap")
					}
					policy = true
					checkAccessPolicy(t, obj.Data, nodes || receiver, name == "budgets")
				case "PodDisruptionBudget":
					want := map[string]any{"matchLabels": map[string]any{"app.kubernetes.io/name": "open-vlogs", "app.kubernetes.io/instance": "trial", component: role}}
					if obj.Metadata.Namespace != "logs" || obj.Metadata.Name != "trial-open-vlogs-"+role || !reflect.DeepEqual(obj.Spec.Selector, want) || budgets[role] != 0 {
						t.Fatalf("mis-scoped or duplicate budget for %s", role)
					}
					budgets[role] = obj.Spec.MinAvailable
				}
			}
			if policy != secure {
				t.Fatal("missing access policy")
			}
			want := map[string]int{}
			if cluster && name != "unbudgeted" {
				want["insert"], want["select"] = 1, 1
			}
			if name == "budgets" {
				want = map[string]int{"insert": 2, "select": 2, "agent": 2}
			}
			if !reflect.DeepEqual(budgets, want) {
				t.Fatalf("budgets %v, want %v", budgets, want)
			}
			roles := []string{"single"}
			if cluster {
				roles = []string{"storage", "insert", "select"}
			}
			if receiver || nodes {
				roles = append(roles, "agent")
			}
			if len(roles) != len(workloads) {
				t.Fatal("unexpected workloads")
			}
			for _, role := range roles {
				w := workloads[role]
				if w.Kind == "" || role == "agent" && (w.Kind == "DaemonSet") != nodes {
					t.Fatalf("missing or incorrect %s workload", role)
				}
				if role == "insert" || role == "select" {
					strategy := map[string]any{"type": "RollingUpdate", "rollingUpdate": map[string]any{"maxUnavailable": 0, "maxSurge": 1}}
					if w.Kind != "Deployment" || w.Spec.MinReadySeconds != 3 || !reflect.DeepEqual(w.Spec.Strategy, strategy) {
						t.Fatalf("unsafe %s rollout", role)
					}
				}
				checkHelmPod(t, w, tls, secure, cluster, nodes || receiver, name)
			}
		})
	}
}

func checkAccessPolicy(t *testing.T, data map[string]string, writer, custom bool) {
	t.Helper()
	admin := map[string]any{"token_file": "/etc/open-vlogs/tokens/admin", "admin": true}
	want := map[string][]map[string]any{"admin.json": {admin}}
	if writer {
		account, project := 7.0, 4.0
		if custom {
			account, project = 42, 9
		}
		want["ingest.json"] = []map[string]any{admin, {"token_file": "/etc/open-vlogs/tokens/agent", "write": true, "tenant": map[string]any{"account_id": account, "project_id": project}}}
	}
	if len(data) != len(want) {
		t.Fatal("unexpected policy keys")
	}
	for file, entries := range want {
		var got []map[string]any
		if err := json.Unmarshal([]byte(data[file]), &got); err != nil || !reflect.DeepEqual(got, entries) {
			t.Fatalf("incorrect access entries in %s", file)
		}
	}
}

func checkHelmPod(t *testing.T, w helmObject, tls, secure, cluster, hasAgent bool, name string) {
	t.Helper()
	pod := w.Spec.Template.Spec
	role := w.Metadata.Labels[component]
	if len(pod.Containers) != 1 || len(pod.InitContainers) != 0 || pod.HostNetwork || pod.HostPID || pod.HostIPC {
		t.Fatalf("unexpected containers or host namespace access on %s", role)
	}
	if pod.Security["fsGroup"] != 65532 || pod.Security["runAsGroup"] != 65532 || pod.Security["runAsNonRoot"] != true ||
		!reflect.DeepEqual(pod.Security["seccompProfile"], map[string]any{"type": "RuntimeDefault"}) {
		t.Fatalf("wrong pod identity for %s", role)
	}
	c := pod.Containers[0]
	if !reflect.DeepEqual(c.Security, map[string]any{
		"allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true,
		"capabilities": map[string]any{"drop": []any{"ALL"}},
	}) {
		t.Fatalf("unexpected privileges on %s", role)
	}
	if len(c.EnvFrom) != 0 {
		t.Fatal("unexpected environment import")
	}
	for _, env := range c.Env {
		if env["name"] == "GOMEMLIMIT" && env["value"] != nil && env["valueFrom"] == nil {
			continue
		}
		if env["name"] != "NODE_NAME" || !reflect.DeepEqual(env["valueFrom"], map[string]any{"fieldRef": map[string]any{"fieldPath": "spec.nodeName"}}) {
			t.Fatalf("unexpected environment on %s", role)
		}
	}

	// Match every volume and mount, including host directories, so unexpected
	// sources, extra Secret keys and subPath mounts cannot go unnoticed.
	volumes, mounts := map[string]any{}, map[string]any{}
	project := func(volume, source string, keys ...string) {
		var items []any
		for _, key := range keys {
			items = append(items, map[string]any{"key": key, "path": key})
		}
		kind, field := "secret", "secretName"
		if volume == "access" {
			kind, field = "configMap", "name"
		}
		volumes[volume] = map[string]any{"name": volume, kind: map[string]any{field: source, "defaultMode": 0440, "items": items}}
		mounts[volume] = map[string]any{"name": volume, "mountPath": "/etc/open-vlogs/" + volume, "readOnly": true}
	}
	var want []string
	tlsSecret, tokenSecret := "logs-serving-tls", "logs-access"
	if name == "budgets" {
		tlsSecret, tokenSecret = "custom-tls", "custom-access"
	}
	frontend := role == "insert" || role == "select"
	if frontend {
		want = append(want, "-http.shutdownDelay=5s")
	}
	local := w.Kind == "DaemonSet"
	volumes["tmp"] = map[string]any{"name": "tmp", "emptyDir": map[string]any{"sizeLimit": "64Mi"}}
	mounts["tmp"] = map[string]any{"name": "tmp", "mountPath": "/tmp"}
	if !frontend {
		mounts["data"] = map[string]any{"name": "data", "mountPath": "/data"}
	}
	if local {
		logs, state, docker := "/var/log/pods", "/var/lib/open-vlogs/ovagent", ""
		if strings.Contains(name, "-docker-logs") {
			docker = "/var/lib/docker/containers"
		} else if name == "custom-node-logs" {
			logs, state = "/podlogs", "/agentstate"
		} else if name == "docker-discovery" {
			logs, state, docker = "/mnt/pods", "/mnt/docker/containers-state", "/mnt/docker/containers"
		}
		hostDir := func(key, path string) {
			volumes[key] = map[string]any{"name": key, "hostPath": map[string]any{"path": path, "type": "Directory"}}
		}
		hostDir("data", state)
		hostDir("logs", logs)
		mounts["logs"] = map[string]any{"name": "logs", "mountPath": "/var/log/pods", "readOnly": true}
		want = append(want, "-kubernetesCollector", "-kubernetesCollector.logsPath=/var/log/pods")
		if docker != "" {
			hostDir("docker-logs", docker)
			mounts["docker-logs"] = map[string]any{"name": "docker-logs", "mountPath": docker, "readOnly": true}
			want = append(want, "-kubernetesCollector.dockerRoot="+docker)
		}
	}
	if tls {
		var keys []string
		if frontend || role == "agent" {
			keys = append(keys, "ca.crt")
		}
		if !local {
			keys = append(keys, "tls.crt", "tls.key")
			want = append(want, "-tls", "-tlsCertFile=/etc/open-vlogs/tls/tls.crt", "-tlsKeyFile=/etc/open-vlogs/tls/tls.key")
		}
		if frontend {
			want = append(want, "-storageNode.tls", "-storageNode.tlsCAFile=/etc/open-vlogs/tls/ca.crt")
		}
		if role == "agent" {
			want = append(want, "-remoteWrite.tlsCAFile=/etc/open-vlogs/tls/ca.crt")
		}
		project("tls", tlsSecret, keys...)
	}
	if role == "agent" {
		scheme, target, route := "http", "trial-open-vlogs", "/insert/multitenant/native"
		if tls {
			scheme = "https"
		}
		if cluster {
			target += "-insert"
		}
		if secure {
			route = "/insert/native"
			project("tokens", tokenSecret, "agent")
			want = append(want, "-remoteWrite.bearerTokenFile=/etc/open-vlogs/tokens/agent")
			if !local {
				want = append(want, "-httpAuth.bearerTokenFile=/etc/open-vlogs/tokens/agent")
			}
		}
		want = append(want, "-remoteWrite.url="+scheme+"://"+target+":9428"+route)
		if name == "watch" {
			want = append(want, "-kubernetesCollector.watch", "-kubernetesCollector.skipExisting")
		}
		if discoveryFixture(name) {
			want = append(want, "-kubernetesCollector.apiServer=https://kubernetes.default.svc", "-kubernetesCollector.bearerTokenFile=/var/run/secrets/kubernetes.io/serviceaccount/token", "-kubernetesCollector.tlsCAFile=/var/run/secrets/kubernetes.io/serviceaccount/ca.crt")
		} else if local {
			want = append(want, "-kubernetesCollector.offline")
		}
	} else if secure {
		policy, interval := "admin.json", "10s"
		keys := []string{"admin"}
		if hasAgent && (role == "single" || role == "insert") {
			policy = "ingest.json"
			keys = append(keys, "agent")
		}
		if name == "budgets" {
			interval = "1s"
		}
		project("tokens", tokenSecret, keys...)
		project("access", "trial-open-vlogs-access", policy)
		want = append(want, "-auth.file=/etc/open-vlogs/access/"+policy, "-auth.reloadInterval="+interval)
		if frontend {
			want = append(want, "-storageNode.bearerTokenFile=/etc/open-vlogs/tokens/admin")
		}
	}
	for _, v := range pod.Volumes {
		key := v["name"].(string)
		if !reflect.DeepEqual(v, volumes[key]) {
			t.Fatalf("incorrect %s volume on %s", key, role)
		}
		delete(volumes, key)
	}
	for _, m := range c.Mounts {
		key := m["name"].(string)
		if !reflect.DeepEqual(m, mounts[key]) {
			t.Fatalf("incorrect %s mount on %s", key, role)
		}
		delete(mounts, key)
	}
	if len(volumes)+len(mounts) != 0 {
		t.Fatalf("missing mounted files on %s", role)
	}
	var got []string
	for _, arg := range c.Args {
		if arg == "-kubernetesCollector" || arg == "-kubernetesCollector.skipExisting" || strings.HasPrefix(arg, "-kubernetesCollector.logsPath") || strings.HasPrefix(arg, "-kubernetesCollector.dockerRoot") {
			got = append(got, arg)
			continue
		}
		if arg == "-kubernetesCollector.offline" || strings.HasPrefix(arg, "-kubernetesCollector.apiServer") || strings.HasPrefix(arg, "-kubernetesCollector.watch") || strings.HasPrefix(arg, "-http.shutdownDelay") || strings.Contains(arg, "bearerToken") || strings.HasPrefix(arg, "-auth.") || strings.Contains(arg, "tls") || strings.HasPrefix(arg, "-remoteWrite.url=") {
			got = append(got, arg)
		}
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("incorrect collector, credential, TLS or routing flags on %s, expected %v", role, want)
	}
}
