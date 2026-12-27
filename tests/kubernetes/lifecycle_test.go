// Package kubernetes verifies the shipped chart inside a disposable K3s VM.
// See docs/kubernetes-checks.md. No cluster is contacted on a normal go test.
package kubernetes

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

const name = "trial-open-vlogs"

type lab struct {
	t             *testing.T
	ns, mode, dir string
	admin, writer string
	roots         *x509.CertPool
	input, read   string
	cluster       bool
}

func command(ctx context.Context, input []byte, program string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, program, args...)
	cmd.Stdin = bytes.NewReader(input)
	var out, diag bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &diag
	if err := cmd.Run(); err != nil {
		// Never echo the stdin of a failed Secret publication.
		if input != nil {
			return "", fmt.Errorf("%s: %w", program, err)
		}
		return "", fmt.Errorf("%s: %w %.550s", program, err, diag.String())
	}
	return strings.TrimSpace(out.String()), nil
}
func (l *lab) kubectl(ctx context.Context, input []byte, args ...string) (string, error) {
	return command(ctx, input, "k3s", append([]string{"kubectl", "--namespace", l.ns}, args...)...)
}
func (l *lab) k(args ...string) string {
	l.t.Helper()
	s, err := l.kubectl(l.t.Context(), nil, args...)
	if err != nil {
		l.t.Fatal(err)
	}
	return s
}

func (l *lab) diagnostics(ctx context.Context) {
	for _, args := range [][]string{{"get", "pods,pvc,pdb", "-o", "wide"}, {"get", "events", "--field-selector=type=Warning", "--sort-by=.metadata.creationTimestamp"}} {
		s, _ := l.kubectl(ctx, nil, args...)
		if len(s) > 2300 {
			s = s[len(s)-2300:]
		}
		l.t.Log(s)
	}
	pods, _ := l.kubectl(ctx, nil, "get", "pod", "-l", "app.kubernetes.io/instance=trial", "-o", "name")
	for _, p := range strings.Fields(pods) {
		logs, err := l.kubectl(ctx, nil, "logs", p, "--tail=3")
		if err == nil && !strings.Contains(logs, l.admin) && !strings.Contains(logs, l.writer) {
			l.t.Logf("%s %.480s", p, logs)
		}
	}
}

func startLab(t *testing.T, mode string) *lab {
	t.Helper()
	if os.Getenv("OPEN_VLOGS_TEST_K3S") != "disposable" || testing.Short() {
		t.Skip("opt in only inside a disposable K3s VM")
	}
	dir := os.Getenv("OPEN_VLOGS_TEST_DEPLOY")
	if !filepath.IsAbs(dir) || !filepath.IsAbs(os.Getenv("KUBECONFIG")) {
		t.Fatal("supply absolute deploy directory and private guest kubeconfig")
	}
	// Only the test guest runs this executable. Never use a remote context
	// or a pre-existing namespace, release, ingress or persistent volume.
	l := &lab{t: t, mode: mode, cluster: mode == "cluster", ns: "ov-test-" + strings.ToLower(rand.Text()[:10]), dir: dir, admin: rand.Text(), writer: rand.Text(), input: name, read: name}
	if l.k("config", "view", "--minify", "-o", "jsonpath={.clusters[0].cluster.server}") != "https://127.0.0.1:6443" || l.k("get", "nodes", "-o", "name") != "node/oven" {
		t.Fatal("refusing a cluster other than the local one-node fixture")
	}
	if l.cluster {
		l.input += "-insert"
		l.read += "-select"
	}
	l.k("create", "namespace", l.ns)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
		defer cancel()
		if t.Failed() {
			l.diagnostics(ctx)
		}
		_, err := command(ctx, nil, "helm", "uninstall", "trial", "--ignore-not-found", "--namespace", l.ns, "--wait=false")
		if err != nil {
			t.Error(err)
		}
		if _, err := l.kubectl(ctx, nil, "delete", "namespace", l.ns, "--wait=false"); err != nil {
			t.Error(err)
		}
	})
	l.publishTLS()
	l.publishTokens()
	return l
}
func (l *lab) secret(key string, entries map[string][]byte) {
	data, err := json.Marshal(map[string]any{"apiVersion": "v1", "kind": "Secret", "metadata": map[string]string{"namespace": l.ns, "name": key}, "data": entries})
	if err != nil {
		l.t.Fatal(err)
	}
	if _, err := l.kubectl(l.t.Context(), data, "apply", "--server-side", "--field-manager=open-vlogs-test", "-f", "-"); err != nil {
		l.t.Fatal(err)
	}
}
func (l *lab) publishTokens() {
	l.secret("logs-access", map[string][]byte{"admin": []byte(l.admin), "agent": []byte(l.writer)})
}
func (l *lab) publishTLS() {
	// The airgap BusyBox client for the NetworkPolicy probe supports RSA.
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		l.t.Fatal(err)
	}
	now := time.Now()
	cert := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour), BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, DNSNames: []string{name, name + "-insert", name + "-select", name + "-agent", "*." + name + "-peer", "*." + name + "-agent-peer"}}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, &key.PublicKey, key)
	if err != nil {
		l.t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		l.t.Fatal(err)
	}
	crt := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	l.roots = x509.NewCertPool()
	if !l.roots.AppendCertsFromPEM(crt) {
		l.t.Fatal("could not load test CA")
	}
	l.secret("logs-serving-tls", map[string][]byte{"ca.crt": crt, "tls.crt": crt, "tls.key": pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})})
}

func (l *lab) install(upgrade bool) {
	action := "install"
	if upgrade {
		action = "upgrade"
	}
	profile := "single"
	if l.cluster {
		profile = "cluster-agent"
	}
	args := []string{action, "trial", filepath.Join(l.dir, "helm/open-vlogs"), "--namespace", l.ns,
		"-f", filepath.Join(l.dir, "converted", profile+".json"), "-f", filepath.Join(l.dir, "values/secure.yaml"),
		"--set", "storage.storageClassName=local-path,storage.size=512Mi,storage.minFreeBytes=32MiB,security.authReloadInterval=1s"}
	if l.cluster {
		args = append(args, "--set", "agent.receiver.storageClassName=local-path,agent.receiver.size=256Mi,agent.queueBytes=64MiB")
	}
	if l.mode == "collector" {
		args = append(args, "-f", filepath.Join(l.dir, "values/node-logs.yaml"), "--set", "agent.daemonset.discovery=true,agent.queueBytes=64MiB")
	}
	if upgrade && l.mode == "collector" {
		args = append(args, "--set", "agent.daemonset.watch=true")
	} else if upgrade {
		args = append(args, "--set", "query.maxConcurrentRequests=4")
	}
	// Explicit rollout checks below also verify that the correct resource
	// names and workload kinds were created from each Operator example.
	if _, err := command(l.t.Context(), nil, "helm", args...); err != nil {
		l.t.Fatal(err)
	}
	l.waitRollout(action)
}

func (l *lab) waitRollout(action string) {
	var resources []string
	if l.cluster {
		resources = []string{"sts/" + name + "-storage", "deploy/" + name + "-insert", "deploy/" + name + "-select", "sts/" + name + "-agent"}
	} else {
		resources = []string{"sts/" + name}
		if l.mode == "collector" {
			resources = append(resources, "ds/"+name+"-agent")
		}
	}
	for _, r := range resources {
		l.rollout(r)
	}
	l.t.Log(action, l.mode, l.k("get", "pods", "--no-headers"))
}
func (l *lab) rollback() {
	if _, err := command(l.t.Context(), nil, "helm", "rollback", "trial", "1", "--namespace", l.ns); err != nil {
		l.t.Fatal(err)
	}
	l.waitRollout("rollback")
}

func (l *lab) rollout(resource string) {
	l.t.Helper()
	l.k("rollout", "status", resource, "--timeout=80s")
}

func (l *lab) eventually(what string, limit time.Duration, ok func() bool) {
	l.t.Helper()
	for until := time.Now().Add(limit); time.Now().Before(until); {
		if ok() {
			return
		}
		time.Sleep(350 * time.Millisecond)
	}
	l.t.Fatal("timed out waiting for " + what)
}
func (l *lab) address(service string) string {
	ip := l.k("get", "service", service, "-o", "jsonpath={.spec.clusterIP}")
	if net.ParseIP(ip) == nil {
		l.t.Fatal("invalid service IP")
	}
	return ip
}

type endpoint struct {
	addr, name string
	l          *lab
}

func (l *lab) service(s string) endpoint { return endpoint{l.address(s), s, l} }
func (e endpoint) request(path, token, tenant, body string) (int, []byte, error) {
	port := "9428"
	if e.name == name+"-agent" {
		port = "9429"
	}
	method, content := "GET", "application/x-www-form-urlencoded"
	if strings.HasPrefix(path, "/select/") || strings.HasPrefix(path, "/insert/") {
		method = "POST"
	}
	if strings.HasPrefix(path, "/insert/") {
		content = "application/stream+json"
	}
	r, err := http.NewRequestWithContext(e.l.t.Context(), method, "https://"+net.JoinHostPort(e.addr, port)+path, strings.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	r.Header.Set("Content-Type", content)
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	if tenant != "" {
		a, b, _ := strings.Cut(tenant, ":")
		r.Header.Set("AccountID", a)
		r.Header.Set("ProjectID", b)
	}
	tr := &http.Transport{DisableKeepAlives: true, TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, ServerName: e.name, RootCAs: e.l.roots}}
	client := &http.Client{Transport: tr, Timeout: 4 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	res, err := client.Do(r)
	if err != nil {
		return 0, nil, err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if path == query && res.StatusCode == 200 {
		if res.Header.Get("AccountID")+":"+res.Header.Get("ProjectID") != tenant || res.Header.Get("VL-Partial-Response") != "false" {
			e.l.t.Error("query did not confirm full response for expected tenant", tenant)
			return res.StatusCode, nil, fmt.Errorf("tenant or completeness header mismatch")
		}
	}
	if res.Trailer.Get("X-Open-VLogs-Error") != "" || res.Header.Get("VL-Partial-Response") == "true" {
		return res.StatusCode, nil, fmt.Errorf("partial response")
	}
	return res.StatusCode, data, err
}
func (e endpoint) check(path, token, tenant, body string, code int) []byte {
	e.l.t.Helper()
	got, data, err := e.request(path, token, tenant, body)
	if err != nil || got != code {
		e.l.t.Fatalf("%s %s expected %d, got %d (%v)", e.name, path, code, got, err)
	}
	return data
}

const insert = "/insert/jsonline?_stream_fields=app"
const query = "/select/logsql/query"

func (e endpoint) write(token, tenant, msg string) {
	e.l.t.Helper()
	data := fmt.Sprintf("{\"app\":\"trial\",\"_msg\":%q,\"_time\":%q}\n", msg, time.Now().UTC().Format(time.RFC3339Nano))
	e.check(insert, token, tenant, strings.Repeat(data, 2), 200)
}
func (e endpoint) matches(tenant string, messages ...string) bool {
	code, b, err := e.request(query, e.l.admin, tenant, url.Values{"query": {`app:="trial"`}, "allow_partial_response": {"0"}}.Encode())
	if code != 200 || err != nil {
		e.l.t.Logf("query %s tenant %s unavailable: HTTP %d (%v)", e.name, tenant, code, err)
		return false
	}
	if len(messages) == 0 && len(bytes.TrimSpace(b)) != 0 {
		e.l.t.Errorf("unexpected data for tenant %s (%d bytes)", tenant, len(b))
		return false
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	var got, want []string
	for {
		var row map[string]string
		err := dec.Decode(&row)
		if err == io.EOF {
			break
		}
		if err != nil || row["_stream"] != `{app="trial"}` {
			return false
		}
		got = append(got, row["_msg"])
	}
	for _, m := range messages {
		want = append(want, m, m)
	}
	slices.Sort(got)
	slices.Sort(want)
	return slices.Equal(got, want)
}
func (e endpoint) expect(messages ...string) {
	e.l.t.Helper()
	e.l.eventually(fmt.Sprint(messages), 25*time.Second, func() bool { return e.matches("7:4", messages...) })
	for _, tenant := range []string{"99:91", "0:0"} {
		e.l.eventually("complete empty response for tenant "+tenant, 15*time.Second, func() bool { return e.matches(tenant) })
	}
	e.l.t.Log("verified", len(messages)*2, "occurrences", messages)
}

func (l *lab) volumeIDs(want int) string {
	l.t.Helper()
	ids := l.k("get", "pvc", "--sort-by=.metadata.name", "-o", "jsonpath={range .items[*]}{.metadata.uid}{\"=\"}{.spec.volumeName}{\" \"}{end}")
	if len(strings.Fields(ids)) != want || strings.Contains(ids, "= ") || strings.HasSuffix(ids, "=") {
		l.t.Fatal("wrong volume count", ids)
	}
	return ids
}

func (l *lab) restart(pod string) {
	l.t.Helper()
	old := l.k("get", "pod", pod, "-o", "jsonpath={.metadata.uid}")
	l.k("delete", "pod", pod, "--wait=true", "--timeout=40s")
	l.eventually("a new ready pod "+pod, 60*time.Second, func() bool {
		s, err := l.kubectl(l.t.Context(), nil, "get", "pod", pod, "-o", "jsonpath={.metadata.uid}{\" \"}{.status.containerStatuses[0].ready}")
		return err == nil && strings.HasSuffix(s, " true") && !strings.HasPrefix(s, old+" ")
	})
	l.t.Log("recreated", pod)
}

func TestK3sSingle(t *testing.T) {
	l := startLab(t, "single")
	l.install(false)
	vols := l.volumeIDs(1)
	s := l.service(l.read)
	s.check("/health", "", "", "", 200)
	s.check(query, "", "7:4", "query=*", 401)
	s.write(l.admin, "7:4", "before")
	s.expect("before")
	l.install(true)
	s.expect("before")
	s.write(l.admin, "7:4", "after")
	l.restart(name + "-0")
	if vols != l.volumeIDs(1) {
		t.Fatal("storage volume changed")
	}
	s.expect("before", "after")
	l.rollback()
	if vols != l.volumeIDs(1) {
		t.Fatal("storage volume changed on rollback")
	}
	s.expect("before", "after")
}

// Rotation is observed directly on every pod, since a Service can otherwise
// keep hitting just one replica. Reuse the original UIDs to exclude restarts.
func (l *lab) pods(role string) map[string]string {
	raw := l.k("get", "pods", "-l", "app.kubernetes.io/component="+role, "-o", "json")
	var list struct {
		Items []struct {
			Metadata struct{ UID string }
			Status   struct{ PodIP string }
		}
	}
	if err := json.Unmarshal([]byte(raw), &list); err != nil {
		l.t.Fatal(err)
	}
	out := map[string]string{}
	for _, item := range list.Items {
		if net.ParseIP(item.Status.PodIP) == nil || item.Metadata.UID == "" {
			l.t.Fatal("missing pod address")
		}
		out[item.Metadata.UID] = item.Status.PodIP
	}
	if len(out) == 0 {
		l.t.Fatal("no pods for " + role)
	}
	return out
}

func (l *lab) rotate() {
	var readers, receivers []endpoint
	ids := map[string]string{}
	for _, role := range []string{"storage", "insert", "select", "agent"} {
		for uid, ip := range l.pods(role) {
			ids[uid] = ip
			e := endpoint{ip, name + "-" + role, l}
			if role == "agent" {
				receivers = append(receivers, e)
			} else {
				if role == "storage" {
					e.name = name + "-storage-0." + name + "-peer"
				}
				readers = append(readers, e)
			}
		}
	}
	oldAdmin, oldWriter := l.admin, l.writer
	l.admin = rand.Text()
	l.publishTokens()
	l.eventually("administrator Secret propagation", 145*time.Second, func() bool {
		for _, e := range readers {
			code, _, err := e.request("/api/access", l.admin, "", "")
			if code != 200 || err != nil {
				return false
			}
			code, _, err = e.request("/api/access", oldAdmin, "", "")
			if code != 401 || err != nil {
				return false
			}
		}
		return true
	})
	l.t.Log("administrator rotated on", len(readers), "servers")
	l.writer = rand.Text()
	l.publishTokens()
	l.eventually("receiver Secret propagation", 145*time.Second, func() bool {
		for _, e := range receivers {
			code, _, err := e.request("/metrics", l.writer, "", "")
			if code != 200 || err != nil {
				return false
			}
			code, _, err = e.request("/metrics", oldWriter, "", "")
			if code != 401 || err != nil {
				return false
			}
		}
		for _, e := range readers {
			if e.name != l.input {
				continue
			}
			code, _, err := e.request("/api/access", l.writer, "", "")
			if code != 403 || err != nil {
				return false
			}
			code, _, err = e.request("/api/access", oldWriter, "", "")
			if code != 401 || err != nil {
				return false
			}
		}
		return true
	})
	for _, role := range []string{"storage", "insert", "select", "agent"} {
		for uid, ip := range l.pods(role) {
			if ids[uid] != ip {
				l.t.Fatal("pod changed during live reload")
			}
			delete(ids, uid)
		}
	}
	if len(ids) != 0 {
		l.t.Fatal("pod missing after rotation")
	}
	l.t.Log("retired writer denied, new writer live, all pod UIDs unchanged")
}

// Exercise fresh Service connections while every select frontend is replaced.
// A retry after rollout would otherwise conceal a gap in availability.
func (e endpoint) duringRollout(change func(), messages ...string) {
	t := e.l.t
	t.Helper()
	before := e.l.pods("select")
	done := make(chan struct{})
	finished := make(chan int, 1)
	go func() {
		n := 0
		defer func() { finished <- n }()
		for {
			var ok bool
			switch n % 3 {
			case 0:
				ok = e.matches("7:4", messages...)
			case 1:
				ok = e.matches("99:91")
			case 2:
				ok = e.matches("0:0")
			}
			n++
			if !ok {
				t.Errorf("query %d failed during frontend rollout", n)
			}
			select {
			case <-done:
				return
			case <-time.After(300 * time.Millisecond):
			}
		}
	}()
	defer func() {
		close(done)
		total := <-finished
		if total < 3 {
			t.Error("did not check every tenant during rollout")
		}
		t.Log("live requests across rollout", total)
	}()
	change()
	e.l.eventually("replacement of all three select pods", 40*time.Second, func() bool {
		after := e.l.pods("select")
		if len(after) != 3 {
			return false
		}
		for uid := range after {
			if _, found := before[uid]; found {
				return false
			}
		}
		return true
	})
	// Keep sampling as the last old endpoint leaves the load-balancing set.
	time.Sleep(2 * time.Second)
}

func TestK3sCluster(t *testing.T) {
	l := startLab(t, "cluster")
	l.install(false)
	ids := l.volumeIDs(5)
	if n := len(strings.Fields(l.k("get", "pdb", "-o", "name"))); n != 2 {
		t.Fatal("expected two frontend budgets", n)
	}
	input, read, agent := l.service(l.input), l.service(l.read), l.service(name+"-agent")
	read.check(query, l.writer, "7:4", "query=*", 401)
	input.check("/api/access", l.writer, "", "", 403)
	agent.check(insert, "", "7:4", "", 401)
	input.write(l.admin, "7:4", "direct")
	agent.write(l.writer, "99:91", "forwarded")
	read.expect("direct", "forwarded")
	read.duringRollout(func() { l.install(true) }, "direct", "forwarded")
	read.expect("direct", "forwarded")
	deploy := "deployment/" + name + "-insert"
	l.k("scale", deploy, "--replicas=0")
	l.eventually("insert outage", 35*time.Second, func() bool {
		return l.k("get", "pods", "-l", "app.kubernetes.io/component=insert", "-o", "name") == ""
	})
	// Address one specific ordinal, then replace that very pod while it has
	// the only copy of a successfully acknowledged batch.
	pod := name + "-agent-0"
	ip := l.k("get", "pod", pod, "-o", "jsonpath={.status.podIP}")
	queued := endpoint{ip, name + "-agent", l}
	queued.write(l.writer, "99:91", "offline")
	pending := func(peer endpoint) bool {
		data := peer.check("/metrics", l.writer, "", "", 200)
		for line := range strings.SplitSeq(string(data), "\n") {
			if strings.HasPrefix(line, "vlagent_remotewrite_pending_packets{") && strings.HasSuffix(line, " 1") {
				return true
			}
		}
		return false
	}
	if !pending(queued) {
		t.Fatal("missing durable backlog before restart")
	}
	l.restart(pod)
	queued.addr = l.k("get", "pod", pod, "-o", "jsonpath={.status.podIP}")
	if !pending(queued) {
		t.Fatal("missing backlog after restart")
	}
	read.expect("direct", "forwarded")
	l.k("scale", deploy, "--replicas=2")
	l.rollout(deploy)
	read.expect("direct", "forwarded", "offline")
	l.restart(name + "-storage-0")
	if ids != l.volumeIDs(5) {
		t.Fatal("unexpected volume replacement")
	}
	read.expect("direct", "forwarded", "offline")
	l.rotate()
	agent.write(l.writer, "99:91", "rotated")
	read.expect("direct", "forwarded", "offline", "rotated")
	read.duringRollout(l.rollback, "direct", "forwarded", "offline", "rotated")
	if ids != l.volumeIDs(5) {
		t.Fatal("cluster volumes changed on rollback")
	}
	read.expect("direct", "forwarded", "offline", "rotated")
}

const busybox = "rancher/mirrored-library-busybox:1.38.0"

func (l *lab) fixturePod(pod, labels, script string) {
	l.k("run", pod, "--restart=Never", "--labels="+labels, "--image-pull-policy=Never", "--image="+busybox, "--command", "--", "sh", "-ec", script)
	l.k("wait", "--for=condition=Ready", "pod/"+pod, "--timeout=25s")
}

// The node can reach pods even when client pods cannot. Exercise the actual
// CNI by changing only the label on the same unprivileged client pod. This
// public health request carries no credentials. The Go client above verifies
// TLS on every authenticated service request using the generated CA.
func (l *lab) checkNetworkPolicy() {
	const pod = "client"
	l.fixturePod(pod, "logs-client=true", "sleep 240")
	check := func(wantAccess bool) {
		l.eventually("network policy", 21*time.Second, func() bool {
			// Resolve the Service independently so a DNS outage cannot
			// satisfy the deny check.
			_, err := l.kubectl(l.t.Context(), nil, "exec", pod, "--", "nslookup", l.read+"."+l.ns+".svc.cluster.local")
			if err != nil {
				return false
			}
			out, err := l.kubectl(l.t.Context(), nil, "exec", pod, "--", "wget", "-T", "3", "--no-check-certificate", "-O", "-", "https://"+l.read+":9428/health")
			if wantAccess {
				return err == nil && out == "OK"
			}
			if err == nil || !strings.Contains(err.Error(), "exit code") {
				return false
			}
			for _, cause := range []string{"refused", "timed out", "unreachable", "reset by peer", "No route to host"} {
				if strings.Contains(err.Error(), cause) {
					return true
				}
			}
			l.t.Logf("unexpected denial: %v", err)
			return false
		})
	}
	check(true)
	l.k("label", "pod", pod, "logs-client-")
	check(false)
	l.k("label", "pod", pod, "logs-client=true")
	check(true)
	l.t.Log("same client allowed, denied and allowed again after label updates")
}

func TestK3sCollector(t *testing.T) {
	l := startLab(t, "collector")
	l.install(false)
	l.checkCollectorGrant(false)
	read := l.service(l.read)
	const pod = "synthetic"
	// Emit only after Kubernetes publishes the container ID and pod IP.
	l.fixturePod(pod, "workload=orders", `while test ! -f /tmp/start; do sleep 0.3; done; echo first; while test ! -f /tmp/continue; do sleep 0.3; done; echo second >&2; while test ! -f /tmp/changed; do sleep 0.3; done; echo third; sleep 240`)
	uid := l.k("get", "pod", pod, "-o", "jsonpath={.metadata.uid}")
	ip := l.k("get", "pod", pod, "-o", "jsonpath={.status.podIP}")
	container := l.k("get", "pod", pod, "-o", "jsonpath={.status.containerStatuses[0].containerID}")
	_, container, _ = strings.Cut(container, "://")
	if uid == "" || ip == "" || container == "" {
		t.Fatal("missing workload metadata")
	}
	filter := fmt.Sprintf(`kubernetes.pod_namespace:="%s" kubernetes.pod_name:="%s"`, l.ns, pod)
	assert := func(want ...string) {
		t.Helper()
		l.eventually("CRI events with pod metadata", 40*time.Second, func() bool {
			code, raw, err := read.request(query, l.admin, "7:4", url.Values{"query": {filter}}.Encode())
			if err != nil || code != 200 {
				return false
			}
			var got []string
			dec := json.NewDecoder(bytes.NewReader(raw))
			for {
				var row map[string]string
				err := dec.Decode(&row)
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				label := "orders"
				if row["_msg"] == "third" {
					label = "shipping"
				}
				for k, v := range map[string]string{"pod_name": pod, "pod_namespace": l.ns, "pod_uid": uid, "pod_node_name": "oven", "pod_ip": ip, "container_id": container, "container_name": pod, "pod_labels.workload": label} {
					if row["kubernetes."+k] != v {
						t.Fatal("metadata mismatch", k, row["kubernetes."+k])
					}
				}
				got = append(got, row["_msg"]+"/"+row["output_stream"])
			}
			slices.Sort(got)
			return slices.Equal(got, want)
		})
		t.Log("CRI records", want)
	}
	l.k("exec", pod, "--", "touch", "/tmp/start")
	assert("first/stdout")
	// Enabling watches replaces the DaemonSet pod. Its checkpoint must
	// still suppress the first line after the reader reopens the file.
	oldReader := l.pods("agent")
	l.install(true)
	l.checkCollectorGrant(true)
	for uid := range l.pods("agent") {
		if _, ok := oldReader[uid]; ok {
			t.Fatal("watch transition did not replace the reader")
		}
	}
	if l.auditEnabled() {
		l.eventually("a successful API watch by the collector", 20*time.Second, func() bool { return l.podRequests("watch") > 0 })
	}
	l.k("exec", pod, "--", "touch", "/tmp/continue")
	assert("first/stdout", "second/stderr")
	lists := l.podRequests("list")
	l.k("label", "pod", pod, "workload=shipping", "--overwrite")
	if l.auditEnabled() {
		l.eventually("pod relist on label change", 6*time.Second, func() bool { return l.podRequests("list") > lists })
	} else {
		time.Sleep(2 * time.Second)
	}
	l.k("exec", pod, "--", "touch", "/tmp/changed")
	assert("first/stdout", "second/stderr", "third/stdout")
	l.rollback()
	l.checkCollectorGrant(false)
	assert("first/stdout", "second/stderr", "third/stdout")
	for _, test := range []struct{ tenant, filter string }{{"0:0", filter}, {"7:4", `kubernetes.pod_namespace:="kube-system"`}} {
		if b := read.check(query, l.admin, test.tenant, url.Values{"query": {test.filter}}.Encode(), 200); len(bytes.TrimSpace(b)) > 0 {
			t.Fatal("unexpected event outside discovery scope")
		}
	}
	l.checkNetworkPolicy()
}

// Ask the authorizer about effective cluster-wide pod permissions. A
// SubjectAccessReview checks the grant without invoking any pod operation.
func (l *lab) checkCollectorGrant(watch bool) {
	l.t.Helper()
	user := "system:serviceaccount:" + l.ns + ":" + name + "-agent"
	for verb, want := range map[string]bool{"list": true, "watch": watch, "get": false, "update": false} {
		review := fmt.Sprintf(`{"apiVersion":"authorization.k8s.io/v1","kind":"SubjectAccessReview","spec":{"user":%q,"groups":["system:authenticated","system:serviceaccounts",%q],"resourceAttributes":{"resource":"pods","verb":%q}}}`, user, "system:serviceaccounts:"+l.ns, verb)
		answer, err := l.kubectl(l.t.Context(), []byte(review), "create", "--raw=/apis/authorization.k8s.io/v1/subjectaccessreviews", "-f", "-")
		var result struct {
			Status struct {
				Allowed         *bool
				EvaluationError string
			}
		}
		if err != nil || json.Unmarshal([]byte(answer), &result) != nil || result.Status.Allowed == nil || result.Status.EvaluationError != "" {
			l.t.Fatalf("could not check %s grant (%v)", verb, err)
		}
		if *result.Status.Allowed != want {
			l.t.Fatalf("pod permission %s expected %t", verb, want)
		}
	}
	l.t.Log("collector can list pods, watch =", watch)
}

func (l *lab) auditEnabled() bool { return os.Getenv("OPEN_VLOGS_TEST_POD_AUDIT") != "" }

// The optional fixture log contains only list/watch metadata. Count successful
// requests for this release, without printing the audit record or its URL.
func (l *lab) podRequests(verb string) int {
	if !l.auditEnabled() {
		return 0
	}
	f, err := os.Open(os.Getenv("OPEN_VLOGS_TEST_POD_AUDIT"))
	if err != nil {
		l.t.Fatal("missing pod audit log")
	}
	defer f.Close()
	d := json.NewDecoder(io.LimitReader(f, 16<<20))
	n := 0
	for {
		var rec struct {
			User           struct{ Username string }
			ObjectRef      struct{ Resource string }
			ResponseStatus struct{ Code int }
			Verb, Stage    string
		}
		err := d.Decode(&rec)
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return n
		}
		if err != nil {
			l.t.Fatal("malformed audit event")
		}
		if rec.User.Username == "system:serviceaccount:"+l.ns+":"+name+"-agent" && rec.Verb == verb && rec.ObjectRef.Resource == "pods" && rec.ResponseStatus.Code == 200 &&
			(verb == "list" && rec.Stage == "ResponseComplete" || verb == "watch" && rec.Stage == "ResponseStarted") {
			n++
		}
	}
}
