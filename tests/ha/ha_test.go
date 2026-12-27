// Package ha_test runs a disposable, two-replica drill with an external vmauth.
// See docs/ha.md for release verification and the operational recovery gate.
package ha_test

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"maps"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const (
	query    = "/select/logsql/query"
	insert   = "/insert/jsonline?_stream_fields=service"
	requests = `vl_http_requests_total{path="/select/logsql/query"}`
	failures = `vl_http_errors_total{path="/select/logsql/query"}`
)

type replica struct {
	shards         [2]*service
	writer, reader *service
}

type event struct {
	Time    string `json:"_time"`
	Message string `json:"_msg"`
	Service string `json:"service"`
}

type tenant struct {
	id, token string
	rows      map[event]int
}

func binaries(t *testing.T, dir string) string {
	t.Helper()
	router := os.Getenv("OPEN_VLOGS_TEST_VMAUTH_BINARY")
	if router == "" || testing.Short() {
		t.Skip("set OPEN_VLOGS_TEST_VMAUTH_BINARY to a verified local vmauth release (docs/ha.md)")
	}
	router, err := filepath.Abs(router)
	if err != nil {
		t.Fatal(err)
	}
	version := exec.CommandContext(t.Context(), router, "-version")
	version.Dir = dir
	version.Env = []string{"HOME=" + dir, "GOMAXPROCS=2"}
	v, err := version.CombinedOutput()
	if err != nil || !bytes.HasPrefix(v, []byte("vmauth-")) || !bytes.Contains(v, []byte("-tags-v")) {
		t.Fatalf("expected released vmauth (%v)", err)
	}
	t.Log(strings.TrimSpace(string(v)))
	build := exec.CommandContext(t.Context(), "go", "build", "-mod=readonly", "-trimpath", "-o", dir+string(os.PathSeparator), "./cmd/open-vlogs", "./cmd/ovagent")
	build.Dir = "../.."
	build.Env = append(os.Environ(), "GOPROXY=off", "GOMAXPROCS=2")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v: %s", err, out)
	}

	return router
}

func TestHA(t *testing.T) {
	dir := t.TempDir()
	router := binaries(t, dir)
	examples, err := filepath.Abs("../../examples/ha")
	if err != nil {
		t.Fatal(err)
	}
	operator, producer := rand.Text(), rand.Text()
	readers := map[string]string{"7:2": rand.Text(), "7:3": rand.Text(), "8:2": rand.Text()}
	readEnv := []string{"HA_READER_72=" + readers["7:2"], "HA_READER_73=" + readers["7:3"], "HA_READER_82=" + readers["8:2"]}
	tenants := []tenant{
		{"7:2", rand.Text(), map[event]int{}},
		{"7:3", rand.Text(), map[event]int{}},
		{"8:2", rand.Text(), map[event]int{}},
	}
	// Choose a distinct address even for the later, unrouted probe.
	// Reusing A's stopped address would expose the probe to vmauth.
	used := map[string]bool{}
	nextAddress := func() string {
		for {
			addr := address(t)
			if !used[addr] {
				used[addr] = true
				return addr
			}
		}
	}
	server := func(name string, args ...string) *service {
		return &service{t: t, name: name, dir: dir, addr: nextAddress(), bin: filepath.Join(dir, "open-vlogs"),
			args: append(args, "-demo.disable", "-storageDataPath="+filepath.Join(dir, name))}
	}
	selectNode := func(name, nodes string) *service {
		s := server(name, nodes, "-insert.disable", "-internalselect.disable", "-auth.file="+filepath.Join(examples, "select.json"))
		s.env = append(readEnv, "HA_OPERATOR="+operator)
		return s.start()
	}
	startReplica := func(label string) replica {
		var r replica
		for i := range r.shards {
			r.shards[i] = server(fmt.Sprintf("%s-%d", label, i), "-insert.disablePublic", "-select.disablePublic").start()
		}
		nodes := "-storageNode=" + r.shards[0].addr + "," + r.shards[1].addr
		r.writer = server(label+"-insert", nodes, "-select.disable", "-internalinsert.disable").start()
		r.reader = selectNode(label+"-select", nodes)
		return r
	}
	a, b := startReplica("A"), startReplica("B")
	relay := &service{t: t, name: "ovagent", dir: dir, addr: nextAddress(), bin: filepath.Join(dir, "ovagent"),
		args: []string{"-tmpDataPath=" + filepath.Join(dir, "queue"), "-httpAuth.bearerTokenEnv=HA_PRODUCER", "-internalinsert.disable",
			"-remoteWrite.url=http://" + a.writer.addr + "/insert/native", "-remoteWrite.url=http://" + b.writer.addr + "/insert/native",
			"-remoteWrite.retryMinInterval=100ms", "-remoteWrite.retryMaxTime=1s"},
		env: []string{"HA_PRODUCER=" + producer}}
	relay.start()
	proxy := &service{t: t, name: "vmauth", dir: dir, addr: nextAddress(), bin: router,
		args: []string{"-auth.config=" + filepath.Join(examples, "vmauth.yml"), "-httpInternalListenAddr=" + nextAddress(), "-maxRequestBodySizeToRetry=64KiB", "-failTimeout=1s"},
		env: append(readEnv, "HA_SELECT_A="+a.reader.addr, "HA_SELECT_B="+b.reader.addr,
			"HA_CLIENT_72="+tenants[0].token, "HA_CLIENT_73="+tenants[1].token, "HA_CLIENT_82="+tenants[2].token)}
	proxy.start()
	relay.request(insert, "{}", "", "", 401)
	proxy.request(query, "query=*", "", "", 401)
	proxy.request(insert, "{}", tenants[0].token, "", 400)
	proxy.request("/metrics", "", "", "", 401)
	proxy.request("/metrics", "", tenants[0].token, "", 400)
	a.reader.request(query, "query=*", tenants[0].token, "", 401)

	write := func(phase string) {
		for _, user := range tenants {
			var body bytes.Buffer
			for i := range 12 {
				row := event{time.Now().UTC().Add(-time.Minute).Format(time.RFC3339Nano), fmt.Sprintf("%s/%s/%d", user.id, phase, i), "web"}
				copies := 1
				if i == 0 {
					copies = 2
				}
				for range copies {
					if err := json.NewEncoder(&body).Encode(row); err != nil {
						t.Fatal(err)
					}
					user.rows[row]++
				}
			}
			_, h := relay.request(insert, body.String(), producer, user.id, 200)
			if h.Get("X-Open-VLogs-Ingested") != "13" {
				t.Fatal("expected 13 accepted rows for", user.id)
			}
		}
	}
	// Query all rows, including identical duplicates, rather than inferring
	// correctness from queue drainage, a sentinel row or distinct event IDs.
	form := url.Values{"query": {"* | fields _time, _msg, service"}, "allow_partial_response": {"false"}}.Encode()
	check := func(s *service) {
		t.Helper()
		for _, user := range tenants {
			token, id := readers[user.id], user.id
			if s == proxy {
				token, id = user.token, "99:99" // spoof both headers
			}
			raw, h := s.request(query, form, token, id, 200)
			if h.Get("VL-Partial-Response") != "false" || h.Get("X-Open-VLogs-Query-Scope") != "full" ||
				h.Get("X-Open-VLogs-Tenant") != user.id || h.Get("AccountID")+":"+h.Get("ProjectID") != user.id {
				t.Fatalf("%s incomplete or misrouted query for %s: %v", s.name, user.id, h)
			}
			got := map[event]int{}
			for line := range strings.Lines(raw) {
				var e event
				if err := json.Unmarshal([]byte(line), &e); err != nil {
					t.Fatal(err)
				}
				got[e]++
			}
			if !maps.Equal(got, user.rows) {
				t.Fatalf("%s %s unexpected rows: got %v want %v", s.name, user.id, got, user.rows)
			}
		}
	}
	pending := func() [2]int {
		m := relay.metrics(producer)
		var packets [2]int
		for i := range packets {
			label := fmt.Sprintf(`{url="%d:secret-url"}`, i+1)
			packets[i] = m("vlagent_remotewrite_pending_packets" + label)
			if m("vlagent_remotewrite_rows_dropped_total"+label) != 0 {
				t.Fatal("dropped rows", label)
			}
		}
		return packets
	}
	drain := func() {
		eventually(t, "both queues to drain", func() bool { return pending() == [2]int{} })
	}
	checkShards := func(r replica) {
		for _, s := range r.shards {
			if s.metrics("")("vl_storage_rows") == 0 {
				t.Fatal(s.name, "empty shard")
			}
		}
	}
	write("baseline")
	drain()
	checkShards(a)
	checkShards(b)
	check(a.reader)
	check(b.reader)
	before := a.reader.metrics(operator)(requests)
	check(proxy)
	if a.reader.metrics(operator)(requests) != before+len(tenants) {
		t.Fatal("router did not prefer A")
	}
	t.Log("both replicas complete, routed queries used A")

	a.reader.stop()
	a.writer.stop()
	for _, s := range a.shards {
		s.stop()
	}
	write("outage")
	eventually(t, "A retry and B delivery", func() bool {
		p := pending()
		return p[0] > 0 && p[1] == 0 && relay.metrics(producer)(`vlagent_remotewrite_retries_total{url="1:secret-url"}`) > 0
	})
	before = b.reader.metrics(operator)(requests)
	check(proxy)
	if b.reader.metrics(operator)(requests) != before+len(tenants) {
		t.Fatal("router did not fail over to B")
	}
	saved := pending()
	relay.stop()
	relay.start()
	if p := pending(); p != saved {
		t.Fatalf("relay restart: pending %v, want %v", p, saved)
	}
	write("restart")
	eventually(t, "new writes queued for A and delivered to B", func() bool {
		p := pending()
		return p[0] > saved[0] && p[1] == 0
	})
	check(proxy)
	t.Logf("A offline, B served all tenants, recovered %d pending packets after relay kill", saved[0])

	// Keep A's advertised address dark until the exact comparison passes.
	for _, s := range a.shards {
		s.start()
	}
	a.writer.start()
	drain()
	checkShards(a)
	probe := selectNode("A-private", "-storageNode="+a.shards[0].addr+","+a.shards[1].addr)
	check(probe)
	check(b.reader)
	check(proxy)
	probe.stop()
	a.reader.start()
	check(a.reader)
	check(b.reader)
	eventually(t, "router to reuse A for all tenants", func() bool {
		before := a.reader.metrics(operator)(requests)
		check(proxy)
		return a.reader.metrics(operator)(requests) == before+len(tenants)
	})
	t.Log("both replicas match all 117 events, routed traffic returned to A")

	a.shards[0].stop()
	a.reader.request(query, form, readers[tenants[0].id], tenants[0].id, 502)
	// With opt-in partial results a 200 has no retryable status.
	partial := url.Values{"query": {"* | stats count() as n"}, "allow_partial_response": {"true"}}.Encode()
	raw, h := proxy.request(query, partial, tenants[0].token, "99:99", 200)
	var count struct {
		N int `json:"n,string"`
	}
	if err := json.Unmarshal([]byte(raw), &count); err != nil || h.Get("VL-Partial-Response") != "true" || count.N <= 0 || count.N >= 39 {
		t.Fatalf("expected marked partial result, got %q, header %q", raw, h.Get("VL-Partial-Response"))
	}
	errors := a.reader.metrics(operator)(failures)
	before = b.reader.metrics(operator)(requests)
	check(proxy)
	if a.reader.metrics(operator)(failures) != errors+len(tenants) || b.reader.metrics(operator)(requests) != before+len(tenants) {
		t.Fatal("expected routed 502 on A followed by complete POST on B")
	}
	a.shards[0].start()
	check(a.reader)
	check(b.reader)
	t.Log("one missing shard: A returned 502, vmauth retried on B, both complete after restart")
}
