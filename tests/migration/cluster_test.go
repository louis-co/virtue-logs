package migration_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Every process is built from this checkout, listens only on loopback,
// and has a private storage directory under the test's temporary root.
// Replacing a failed disk starts a different directory at the same port.
type drillNode struct {
	dir, name, addr string
	buffered        bool
	cmd             *exec.Cmd
	done            chan error
}

func (n *drillNode) base() string { return "http://" + n.addr }

func (n *drillNode) start(t *testing.T, client *http.Client, nodes ...*drillNode) {
	t.Helper()
	if n.cmd != nil {
		t.Fatal("duplicate node start")
	}
	address := n.addr
	if address == "" {
		address = "127.0.0.1:0"
	}
	args := []string{"-httpListenAddr=" + address, "-storageDataPath=" + filepath.Join(n.dir, n.name),
		"-demo.disable", "-retentionPeriod=10y", "-futureRetention=10y", "-inmemoryDataFlushInterval=1h"}
	if n.buffered {
		args = append(args, "-storage.durability=buffered")
	}
	if len(nodes) > 0 {
		var addrs []string
		for _, node := range nodes {
			addrs = append(addrs, node.addr)
		}
		// Recovery requests must override even a permissive frontend.
		args = append(args, "-storageNode="+strings.Join(addrs, ","), "-storageNode.timeout=3s", "-search.allowPartialResponse=true")
	}
	// Leave time for cleanup to send SIGINT before forcing a stuck node
	// down. The test context itself is cancelled before cleanup runs.
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, filepath.Join(n.dir, "open-vlogs"), args...)
	cmd.Dir = n.dir
	cmd.Env = []string{"TZ=UTC", "HOME=" + n.dir}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	ready := make(chan string, 1)
	done := make(chan error, 1)
	n.cmd, n.done = cmd, done
	go func() {
		sc := bufio.NewScanner(stderr)
		for sc.Scan() {
			if _, text, ok := strings.Cut(sc.Text(), "listening at http://127.0.0.1:"); ok {
				port, _, _ := strings.Cut(text, "/")
				if _, err := strconv.ParseUint(port, 10, 16); err == nil {
					select {
					case ready <- "127.0.0.1:" + port:
					default:
					}
				}
			}
		}
		done <- cmd.Wait()
	}()
	t.Cleanup(func() {
		if n.cmd == cmd {
			n.stop(t, false)
		}
	})
	select {
	case bind := <-ready:
		if n.addr != "" && n.addr != bind {
			t.Fatalf("%s changed address", n.name)
		}
		n.addr = bind
	case err := <-done:
		n.cmd = nil
		t.Fatalf("%s startup: %v", n.name, err)
	case <-time.After(8 * time.Second):
		t.Fatalf("%s startup timed out", n.name)
	}
	r, err := client.Get(n.base() + "/health")
	if err != nil {
		t.Fatal(err)
	}
	_ = r.Body.Close()
	if r.StatusCode != 200 {
		t.Fatalf("%s health: %d", n.name, r.StatusCode)
	}
}

func (n *drillNode) stop(t *testing.T, crash bool) {
	t.Helper()
	if n.cmd == nil {
		return
	}
	cmd := n.cmd
	n.cmd = nil
	if crash {
		_ = cmd.Process.Kill()
	} else {
		_ = cmd.Process.Signal(os.Interrupt)
	}
	select {
	case err := <-n.done:
		if !crash && err != nil {
			t.Errorf("%s shutdown failed: %v", n.name, err)
		}
	case <-time.After(10 * time.Second):
		_ = cmd.Process.Kill()
		<-n.done
		t.Fatalf("%s shutdown timed out", n.name)
	}
}

// The fixture checker deliberately uses complete canonical JSON, without the
// migrator's digest or native codec. Opaque stream IDs are per-database.
type drillRows map[string]int

func (d drillRows) add(other drillRows) {
	for key, n := range other {
		d[key] += n
	}
}
func (d drillRows) count() int {
	n := 0
	for _, v := range d {
		n += v
	}
	return n
}
func (d drillRows) includes(other drillRows) bool {
	for k, v := range other {
		if d[k] < v {
			return false
		}
	}
	return true
}
func (d drillRows) check(t *testing.T, name string, want drillRows) {
	t.Helper()
	if !maps.Equal(d, want) {
		t.Fatalf("%s: row multiset mismatch, have %d events (%d distinct), want %d (%d distinct)", name, d.count(), len(d), want.count(), len(want))
	}
}

const (
	authoritative = "7:9"
	damaged       = "8:10"
	neighbor      = "8:11"
	labels        = "app,zone"
	span          = 8 * time.Second
)

func when(delta time.Duration) string {
	return time.Date(2026, 6, 1, 12, 0, 0, 123456789, time.UTC).Add(delta).Format(time.RFC3339Nano)
}

func canonicalRow(t *testing.T, row map[string]string) string {
	t.Helper()
	b, err := json.Marshal(row)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func seedRows(t *testing.T, client *http.Client, node *drillNode, tenant, fields string, rows []map[string]string) drillRows {
	t.Helper()
	var input bytes.Buffer
	expected := drillRows{}
	for _, row := range rows {
		input.WriteString(canonicalRow(t, row))
		input.WriteByte('\n')
		copy := maps.Clone(row)
		if fields == labels {
			copy["_stream"] = fmt.Sprintf(`{app=%q,zone=%q}`, row["app"], row["zone"])
		} else {
			copy["_stream"] = fmt.Sprintf(`{app=%q}`, row["app"])
		}
		expected[canonicalRow(t, copy)]++
	}
	post(t, client, node.base(), tenant, "/insert/jsonline?_stream_fields="+fields, "application/stream+json", input.Bytes())
	return expected
}

func contents(t *testing.T, client *http.Client, node *drillNode, tenant string, all bool) drillRows {
	t.Helper()
	v := url.Values{"query": {"*"}, "allow_partial_response": {"0"}}
	if !all {
		v.Set("start", when(0))
		v.Set("end", when(span))
	}
	b := post(t, client, node.base(), tenant, "/select/logsql/query", "application/x-www-form-urlencoded", []byte(v.Encode()))
	rows := drillRows{}
	for line := range bytes.SplitSeq(bytes.TrimSpace(b), []byte{'\n'}) {
		if len(line) == 0 {
			continue
		}
		var row map[string]string
		if err := json.Unmarshal(line, &row); err != nil || row["_stream_id"] == "" || row["_stream"] == "" || row["_time"] == "" || row["_msg"] == "" {
			t.Fatalf("%s incomplete event: %v", node.name, err)
		}
		delete(row, "_stream_id")
		rows[canonicalRow(t, row)]++
	}
	return rows
}

func perNode(t *testing.T, client *http.Client, nodes []*drillNode, tenant string, all bool) ([]drillRows, drillRows) {
	t.Helper()
	sum := drillRows{}
	parts := make([]drillRows, len(nodes))
	for i, n := range nodes {
		parts[i] = contents(t, client, n, tenant, all)
		sum.add(parts[i])
	}
	return parts, sum
}

// Interrupt one acknowledgement only after the frontend has reported a
// successful write to the real shards. Reads, later writes and resume use
// the same loopback URL. No requests can target an external service.
type drillProxy struct {
	base                        string
	posts, stored, cut, dropped atomic.Int64
}

func startProxy(t *testing.T, front *drillNode) *drillProxy {
	t.Helper()
	tap := &drillProxy{}
	target, err := url.Parse(front.base())
	if err != nil {
		t.Fatal(err)
	}
	transport := &http.Transport{ResponseHeaderTimeout: 5 * time.Second}
	t.Cleanup(transport.CloseIdleConnections)
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.Transport = transport
	disconnect := errors.New("simulate loss of a completed response")
	proxy.ModifyResponse = func(res *http.Response) error {
		if res.Request.URL.Path == "/insert/native" && res.StatusCode == http.StatusOK {
			n, err := strconv.ParseInt(res.Header.Get("X-Open-VLogs-Ingested"), 10, 64)
			if err != nil || n < 0 {
				return errors.New("missing native count")
			}
			if n > 0 {
				total := tap.stored.Add(n)
				if threshold := tap.cut.Load(); threshold > 0 && total > threshold && tap.dropped.CompareAndSwap(0, n) {
					return disconnect
				}
			}
		}
		return nil
	}
	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		if err == disconnect {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				_ = conn.Close()
				return
			}
			t.Errorf("disconnect: %v", err)
		}
		http.Error(w, "drill upstream unavailable", http.StatusBadGateway)
	}
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || (r.URL.Path != "/select/logsql/query" && r.URL.Path != "/insert/native") {
			t.Error("unexpected recovery endpoint")
			http.Error(w, "unsupported", 400)
			return
		}
		if r.URL.Path == "/insert/native" {
			tap.posts.Add(1)
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(listener.Close)
	tap.base = listener.URL
	return tap
}

type drillAudit struct {
	result
	firstMissing int64
	reason       string
}

func recoverCommand(t *testing.T, dir, src, dst, state string, exit int, flags ...string) drillAudit {
	t.Helper()
	args := []string{"-reconcile", "-require-source-scope", "-source", src, "-destination", dst,
		"-source-tenant", authoritative, "-destination-tenant", damaged, "-start", when(0), "-end", when(span),
		"-window", "2s", "-batch-rows", "37", "-index-rows", "96", "-state", filepath.Join(dir, state),
		"-temp-dir", dir, "-timeout", "12s", "-json"}
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, filepath.Join(dir, "ovmigrate"), append(args, flags...)...)
	cmd.Env = []string{"HOME=" + dir, "TZ=UTC"}
	cmd.Dir = dir
	var out, diagnostic bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &diagnostic
	err := cmd.Run()
	var ex *exec.ExitError
	code := 0
	if errors.As(err, &ex) {
		code = ex.ExitCode()
	} else if err != nil {
		t.Fatal(err)
	}
	if exit != code {
		t.Fatalf("reconcile %v exit=%d want=%d: %s", flags, code, exit, diagnostic.String())
	}
	lines := bytes.Split(bytes.TrimSpace(out.Bytes()), []byte{'\n'})
	var audit drillAudit
	audit.reason = diagnostic.String()
	if err := json.Unmarshal(lines[len(lines)-1], &audit.result); err != nil || audit.Type != "summary" || audit.Complete != (code != 1) || audit.Windows != len(lines)-1 {
		t.Fatalf("invalid report for %v: %+v (%v)", flags, audit, err)
	}
	for i, line := range lines[:len(lines)-1] {
		var w struct {
			Type, Status string
			Before       struct {
				Missing int64
				Spilled bool `json:"used_disk_index"`
			}
		}
		if json.Unmarshal(line, &w) != nil || w.Type != "window" || !w.Before.Spilled {
			t.Errorf("expected a disk-backed comparison on window %d", i)
		}
		if i == 0 {
			audit.firstMissing = w.Before.Missing
		}
	}
	return audit
}

func outageRead(t *testing.T, client *http.Client, front *drillNode, partial bool, count int) {
	t.Helper()
	v := url.Values{"query": {"* | stats count() as found"}, "allow_partial_response": {strconv.FormatBool(partial)}, "start": {when(0)}, "end": {when(span)}}
	r, err := http.NewRequestWithContext(t.Context(), "POST", front.base()+"/select/logsql/query", strings.NewReader(v.Encode()))
	if err != nil {
		t.Fatal(err)
	}
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	r.Header.Set("AccountID", "8")
	r.Header.Set("ProjectID", "10")
	res, err := client.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, 4096))
	if err != nil {
		t.Fatal(err)
	}
	if partial {
		var row map[string]string
		if res.StatusCode != 200 || res.Header.Get("VL-Partial-Response") != "true" || json.Unmarshal(data, &row) != nil || row["found"] != strconv.Itoa(count) {
			t.Fatalf("expected partial count %d, got HTTP %d, partial=%q: %.160s", count, res.StatusCode, res.Header.Get("VL-Partial-Response"), data)
		}
	} else if res.StatusCode != http.StatusBadGateway {
		t.Fatalf("strict read during outage returned HTTP %d", res.StatusCode)
	}
}

func TestClusterRecovery(t *testing.T) {
	if testing.Short() {
		t.Skip("multi-process recovery drill")
	}
	dir := t.TempDir()
	build := exec.CommandContext(t.Context(), "go", "build", "-o", dir, "./cmd/open-vlogs", "./cmd/ovmigrate")
	build.Dir = filepath.Join("..", "..")
	build.Env = append(os.Environ(), "GOPROXY=off")
	if b, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v %s", err, b)
	}
	client := &http.Client{Timeout: 8 * time.Second, Transport: &http.Transport{}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	t.Cleanup(client.CloseIdleConnections)
	open := func(name string, children ...*drillNode) *drillNode {
		n := &drillNode{dir: dir, name: name}
		n.start(t, client, children...)
		return n
	}
	t.Run("durability", func(t *testing.T) { testBufferedRestart(t, dir, client) })
	src := []*drillNode{open("source-a"), open("source-b")}
	dst := []*drillNode{open("target-a"), open("target-lost"), open("target-c")}
	healthy := open("authoritative", src[1], src[0])
	affected := open("affected", dst[2], dst[0], dst[1])
	tap := startProxy(t, affected)
	var fixture []map[string]string
	for i := range 3600 {
		offset := time.Duration(i%4)*2*time.Second + []time.Duration{0, 1, 2*time.Second - 1}[i/4%3]
		event := map[string]string{
			"_time": when(offset), "_msg": "synthetic checkout\nquoted \"order\" ⚙", "id": strconv.Itoa(i),
			"app": []string{"gateway", "checkout", "worker"}[i%3], "zone": fmt.Sprintf("z%d", i%5),
		}
		if i%11 == 0 {
			event["sparse"] = "blue"
		}
		fixture = append(fixture, event)
		if i%43 == 0 {
			fixture = append(fixture, event, event, event)
		}
	}
	truth := seedRows(t, client, healthy, authoritative, labels, fixture)
	slices.Reverse(fixture)
	seedRows(t, client, affected, damaged, labels, fixture).check(t, "reverse input", truth)
	initialSource, sourceAll := perNode(t, client, src, authoritative, true)
	initialTarget, targetAll := perNode(t, client, dst, damaged, true)
	sourceAll.check(t, "source before loss", truth)
	targetAll.check(t, "replica before loss", truth)
	for _, part := range slices.Concat(initialSource, initialTarget) {
		if len(part) == 0 {
			t.Fatal("expected every shard to have data")
		}
	}
	lost := initialTarget[1]
	// Some duplicate groups have occurrences on both the lost shard
	// and the surviving shards. A set comparison would miss this damage.
	splitDuplicates := 0
	for event, n := range lost {
		if truth[event] > n {
			splitDuplicates++
		}
	}
	if splitDuplicates == 0 {
		t.Fatal("fixture must lose only some copies of a repeated row")
	}
	// Seed extra events only on survivors. Two are surplus occurrences
	// of an existing event. Another differs only in stream membership.
	var original map[string]string
	for _, candidate := range fixture {
		row := maps.Clone(candidate)
		row["_stream"] = fmt.Sprintf(`{app=%q,zone=%q}`, row["app"], row["zone"])
		key := canonicalRow(t, row)
		if truth[key] == 1 && lost[key] == 0 {
			original = candidate
			break
		}
	}
	if original == nil {
		t.Fatal("fixture missing a surviving singleton")
	}
	extras := []map[string]string{original, original}
	for i := range 12 {
		extras = append(extras, map[string]string{"_time": when(time.Duration(i) * time.Nanosecond), "_msg": "local diagnostic", "id": fmt.Sprintf("local-%d", i), "app": "recovery", "zone": "z3"})
	}
	extra := seedRows(t, client, dst[0], damaged, labels, extras)
	extra.add(seedRows(t, client, dst[2], damaged, "app", []map[string]string{original}))
	// Boundary and other-tenant sentinels also live exclusively on survivors.
	markers := []map[string]string{
		{"_time": when(-1), "_msg": "just before", "app": "left", "zone": "z2"},
		{"_time": when(span), "_msg": "at exclusive end", "app": "right", "zone": "z3"},
	}
	edge := seedRows(t, client, dst[0], damaged, labels, markers)
	other := seedRows(t, client, dst[2], neighbor, labels, fixture[:11])
	otherSource := seedRows(t, client, src[0], "7:10", labels, fixture[20:24])
	for _, front := range []*drillNode{healthy, affected} {
		post(t, client, front.base(), "0:0", "/internal/force_flush", "text/plain", nil)
	}
	expected := maps.Clone(truth)
	expected.add(extra)
	contents(t, client, affected, damaged, false).check(t, "healthy replica with extras", expected)
	// Preserve the original directory throughout. Only its test process
	// is killed. The replacement will be a different private directory.
	missing := lost.count()
	dst[1].stop(t, true)
	survivors := []*drillNode{dst[0], dst[2]}
	survivorsBefore, remaining := perNode(t, client, survivors, damaged, false)
	if remaining.count()+missing != expected.count() {
		t.Fatal("invalid shard accounting")
	}
	outageRead(t, client, affected, false, remaining.count())
	outageRead(t, client, affected, true, remaining.count())
	refusal := recoverCommand(t, dir, healthy.base(), tap.base, "outage.json", 1, "-write")
	if !strings.Contains(refusal.reason, "HTTP 502") || refusal.Acknowledged != 0 || tap.posts.Load() != 0 {
		t.Fatalf("recovery attempted during outage: %+v", refusal)
	}
	survivorsAfter, _ := perNode(t, client, survivors, damaged, false)
	for i, rows := range survivorsAfter {
		rows.check(t, "survivor during outage", survivorsBefore[i])
	}
	t.Logf("source=%d target=%d lost=%d remaining=%d split_duplicate_groups=%d partial=true strict=502 inserts=%d", truth.count(), expected.count(), missing, remaining.count(), splitDuplicates, tap.posts.Load())

	dst[1].name = "target-replacement"
	dst[1].start(t, client)
	contents(t, client, dst[1], damaged, true).check(t, "new empty storage", drillRows{})
	contents(t, client, affected, damaged, false).check(t, "damaged frontend", remaining)
	initial, allBefore := perNode(t, client, dst, damaged, true)
	pristine := maps.Clone(remaining)
	pristine.add(edge)
	allBefore.check(t, "before recovery including sentinels", pristine)
	// Even with all target shards back online, the authoritative read
	// must be complete. Leave one source shard unavailable for one run.
	src[0].stop(t, false)
	incomplete := recoverCommand(t, dir, healthy.base(), tap.base, "source-outage.json", 1, "-write")
	if !strings.Contains(incomplete.reason, "HTTP 502") || incomplete.Acknowledged != 0 || tap.posts.Load() != 0 {
		t.Fatalf("recovery attempted from incomplete source: %+v", incomplete)
	}
	src[0].start(t, client)
	contents(t, client, healthy, authoritative, true).check(t, "restored source", truth)
	t.Log("source outage: strict=502 inserts=0")
	const state = "recovery.json"
	run := func(status int, flags ...string) drillAudit {
		return recoverCommand(t, dir, healthy.base(), tap.base, state, status, flags...)
	}
	preview := run(0)
	if preview.Source != truth.count() || preview.Target != remaining.count() || preview.Missing != missing || preview.Excess != extra.count() ||
		preview.Covered || preview.Windows != 4 || preview.firstMissing <= 0 || preview.firstMissing >= int64(missing) || tap.posts.Load() != 0 {
		t.Fatalf("incorrect preview: %+v", preview)
	}
	if _, err := os.Stat(filepath.Join(dir, state)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("preview left state")
	}
	// Successfully complete window one, then break the HTTP connection
	// immediately after storage accepts one batch from window two.
	tap.cut.Store(preview.firstMissing)
	interrupted := run(1, "-write")
	dropped, stored := tap.dropped.Load(), tap.stored.Load()
	if !strings.Contains(interrupted.reason, "uncertain batch") || dropped != 37 || interrupted.Windows != 2 || int64(interrupted.Acknowledged) != preview.firstMissing || stored != dropped+preview.firstMissing {
		t.Fatalf("unexpected interruption: %+v dropped=%d stored=%d", interrupted, dropped, stored)
	}
	mid, partial := perNode(t, client, dst, damaged, true)
	if partial.count() != pristine.count()+int(stored) {
		t.Fatalf("expected %d successful appends", stored)
	}
	t.Logf("acknowledged=%d lost_ack=%d actually_appended=%d", interrupted.Acknowledged, dropped, stored)
	// Stop the frontend first. Crash the test leaves with new writes still
	// covered by their local WAL, then start on the same data directories.
	affected.stop(t, false)
	for _, node := range dst {
		node.stop(t, true)
	}
	client.CloseIdleConnections()
	for _, node := range dst {
		node.start(t, client)
	}
	affected.start(t, client, dst[1], dst[0], dst[2])
	resumed, _ := perNode(t, client, dst, damaged, true)
	for i, rows := range resumed {
		rows.check(t, "interrupted writes after recovery", mid[i])
	}
	repair := run(0, "-write", "-resume")
	if !repair.Covered || repair.Equal || repair.Missing != 0 || repair.Excess != extra.count() || repair.Acknowledged != missing-int(stored) ||
		repair.Target != expected.count() || tap.stored.Load() != int64(missing) {
		t.Fatalf("wrong resumed plan: %+v, counted appends %d", repair, tap.stored.Load())
	}
	contents(t, client, affected, damaged, false).check(t, "after repair", expected)
	repaired, total := perNode(t, client, dst, damaged, true)
	expectedAll := maps.Clone(expected)
	expectedAll.add(edge)
	total.check(t, "repaired shards", expectedAll)
	for i, part := range repaired {
		if !part.includes(initial[i]) || !part.includes(mid[i]) || len(part) == 0 {
			t.Fatalf("shard %d lost, overwrote or moved rows", i)
		}
	}
	// A final clean restart changes both read orders again. Every leaf's
	// exact contents must survive independently of frontend and checkpoint.
	affected.stop(t, false)
	healthy.stop(t, false)
	nodes := slices.Concat(src, dst)
	for _, node := range nodes {
		node.stop(t, false)
	}
	client.CloseIdleConnections()
	for _, node := range nodes {
		node.start(t, client)
	}
	healthy.start(t, client, src...)
	affected.start(t, client, dst...)
	posts := tap.posts.Load()
	verified := run(0, "-verify")
	rerun := run(0, "-write", "-resume")
	if !verified.Covered || verified.Equal || verified.Excess != extra.count() || !rerun.Covered || rerun.Acknowledged != 0 || tap.posts.Load() != posts {
		t.Fatalf("unexpected verification or replay: %+v %+v", verified, rerun)
	}
	readSource, allSource := perNode(t, client, src, authoritative, true)
	readTarget, allTarget := perNode(t, client, dst, damaged, true)
	for i, rows := range readSource {
		rows.check(t, "source shard after restart", initialSource[i])
	}
	for i, rows := range readTarget {
		rows.check(t, "target shard after restart", repaired[i])
	}
	allSource.check(t, "source aggregate", truth)
	allTarget.check(t, "target aggregate", expectedAll)
	contents(t, client, healthy, authoritative, true).check(t, "healthy frontend", truth)
	contents(t, client, affected, damaged, true).check(t, "destination frontend", expectedAll)
	_, untouched := perNode(t, client, dst, neighbor, true)
	untouched.check(t, "unrelated destination tenant", other)
	_, untouched = perNode(t, client, src, "7:10", true)
	untouched.check(t, "unrelated source tenant", otherSource)
	t.Logf("resumed=%d appended_total=%d preserved_extras=%d verified=%d repeated_posts=%d", repair.Acknowledged, tap.stored.Load(), extra.count(), expected.count(), tap.posts.Load()-posts)
}

// An identical visible inventory is insufficient when a descendant serves
// data from memory. Crash only the throwaway child we started in this test.
func testBufferedRestart(t *testing.T, dir string, client *http.Client) {
	source := &drillNode{dir: dir, name: "synced-source"}
	good := &drillNode{dir: dir, name: "synced-leaf"}
	leaf := &drillNode{dir: dir, name: "buffered-leaf", buffered: true}
	mid := &drillNode{dir: dir, name: "inner-front"}
	front := &drillNode{dir: dir, name: "outer-front"}
	for _, n := range []*drillNode{source, good, leaf} {
		n.start(t, client)
	}
	mid.start(t, client, good, leaf)
	front.start(t, client, mid)
	var rows []map[string]string
	for i := range 120 {
		rows = append(rows, map[string]string{"_time": when(time.Duration(i)), "_msg": fmt.Sprintf("event-%d", i), "app": "gateway", "zone": "west"})
	}
	truth := seedRows(t, client, source, authoritative, labels, rows)
	kept := seedRows(t, client, good, damaged, labels, rows[:119])
	seedRows(t, client, leaf, damaged, labels, rows[119:])
	contents(t, client, front, damaged, false).check(t, "visible through both frontends", truth)
	for i, flags := range [][]string{{"-verify"}, {"-write"}, {"-reconcile=false", "-verify"}, {"-reconcile=false", "-write"}} {
		audit := recoverCommand(t, dir, source.base(), front.base(), fmt.Sprintf("unsafe-%d.json", i), 1, flags...)
		if audit.Complete || audit.Acknowledged != 0 || audit.Windows != 0 {
			t.Fatalf("volatile comparison accepted: %+v", audit)
		}
	}
	leaf.stop(t, true)
	leaf.buffered = false
	leaf.start(t, client)
	contents(t, client, front, damaged, false).check(t, "after buffered leaf crash", kept)
	audit := recoverCommand(t, dir, source.base(), front.base(), "durable.json", 2, "-window=8s", "-verify")
	if audit.Missing != 1 || audit.Source != 120 || audit.Target != 119 {
		t.Fatalf("missing occurrence after restart: %+v", audit)
	}
	fixed := recoverCommand(t, dir, source.base(), front.base(), "durable.json", 0, "-window=8s", "-write")
	if !fixed.Equal || fixed.Acknowledged != 1 {
		t.Fatalf("repair: %+v", fixed)
	}
	for _, n := range []*drillNode{good, leaf} {
		n.stop(t, true)
		n.start(t, client)
	}
	contents(t, client, front, damaged, false).check(t, "after synced crash", truth)
	verified := recoverCommand(t, dir, source.base(), front.base(), "durable.json", 0, "-window=8s", "-verify")
	if !verified.Equal || verified.Target != 120 || verified.Acknowledged != 0 {
		t.Fatalf("verify after repair: %+v", verified)
	}
	t.Logf("visible=120 unsafe comparisons refused=4 after buffered crash=119 repaired=1 after synced crash=%d", verified.Target)
}
