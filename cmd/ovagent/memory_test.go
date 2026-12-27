package main

import (
	"context"
	"flag"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

func TestAgentMemoryOptions(t *testing.T) {
	for value, want := range map[string]int64{
		"0": 0, "17": 17, "1.25KB": 1250, "1MB": 1e6, "1GB": 1e9, "1TB": 1e12,
		"1.2kib": 1228, "1.5MiB": 1536 << 10, "1GiB": 1 << 30, "1TiB": 1 << 40,
	} {
		o := parse(t, "-memory.allowedBytes="+value)
		if o.memory.bytes != want {
			t.Errorf("%s = %d, want %d", value, o.memory.bytes, want)
		}
	}
	for _, value := range []string{"", "-1", "-0.5", "NaN", "Inf", "2m", "2B", "3Ki", "1MiB2MiB", "9223372036854775808", "1e100TB"} {
		var o options
		fs := flag.NewFlagSet("ovagent", flag.ContinueOnError)
		o.flags(fs)
		if o.parse(fs, []string{"-memory.allowedBytes=" + value}) == nil {
			t.Errorf("accepted size %q", value)
		}
	}
	for _, tc := range []struct {
		args []string
		want int64
	}{
		{nil, 6000},
		{[]string{"-memory.allowedBytes=0", "-memory.allowedPercent=12.5"}, 1250},
		{[]string{"-memory.allowedPercent=1"}, 100},
		{[]string{"-memory.allowedBytes=1KiB", "-memory.allowedPercent=0"}, 1024},
		{[]string{"-memory.allowedPercent=101", "-memory.allowedBytes=1"}, 1},
	} {
		o := parse(t, tc.args...)
		if got, err := o.memory.budget(10001); err != nil || got != tc.want {
			t.Errorf("%v: got %d (%v), want %d", tc.args, got, err, tc.want)
		}
	}
	for _, p := range []float64{-1, 0, 0.99, 100, 101, math.NaN(), math.Inf(1)} {
		if _, err := (memoryOptions{percent: p}).budget(10000); err == nil {
			t.Errorf("accepted percent %g", p)
		}
	}
	for _, v := range []int64{10000, 10001} {
		if _, err := (memoryOptions{bytes: v}).budget(10000); err == nil {
			t.Errorf("accepted size %d consuming all RAM", v)
		}
	}
}

func TestAgentMemoryReaders(t *testing.T) {
	// Two network admissions shared across HTTP and gRPC, two datagram
	// readers and two serial collectors. The glob count is immaterial.
	o := parse(t, "-remoteWrite.url=http://127.0.0.1:1", "-maxConcurrentInserts=2", "-otlp.grpcListenAddr=127.0.0.1:0",
		"-syslog.listenAddr.udp=127.0.0.1:0", "-syslog.listenAddr.unix=unixgram:/tmp/example",
		"-fileCollector.glob=a,b", "-kubernetesCollector", "-memory.allowedBytes=96KiB")
	if _, _, err := o.configuration(); err != nil {
		t.Fatal(err)
	}
	want := logdata.StringCacheMaxLen(16<<10, 500)
	if want <= 0 || want >= 500 || o.server.InternStringMaxLen != want || o.server.InternStringDisableCache {
		t.Fatalf("got length %d, disabled %t, want %d", o.server.InternStringMaxLen, o.server.InternStringDisableCache, want)
	}
	o = parse(t, "-memory.allowedPercent=12.5", "-maxConcurrentInserts=2", "-syslog.listenAddr.tcp=a,b", "-syslog.listenAddr.unix=c,unixgram:d")
	if o.system.SyslogBatchSlots() != 3073 {
		t.Fatal("stream listener slots", o.system.SyslogBatchSlots())
	}
	if err := o.configureMemory(3075*8*16384, 0); err != nil || o.server.InternStringMaxLen != want || o.server.InternStringDisableCache {
		t.Fatal("percentage budget", err, o.server.InternStringMaxLen)
	}
	o = parse(t, "-insert.disable", "-syslog.listenAddr.tcp=a", "-memory.allowedBytes=16KiB")
	if err := o.configureMemory(0, 1); err != nil || o.server.InternStringMaxLen != want || o.server.InternStringDisableCache {
		t.Fatal("file-only budget", err, o.server.InternStringMaxLen)
	}
	o = parse(t, "-memory.allowedBytes=1MiB", "-internStringDisableCache")
	if err := o.configureMemory(0, 1); err != nil || !o.server.InternStringDisableCache {
		t.Fatal("overrode explicit disable", err)
	}
	o = parse(t)
	if err := o.configureMemory(0, 0); err != nil || !o.server.InternStringDisableCache {
		t.Fatal("unsupported platform fallback", err)
	}
	o = parse(t, "-memory.allowedPercent=60")
	if o.configureMemory(0, 0) == nil {
		t.Error("accepted explicit percentage with unknown available RAM")
	}
}

// A cache budget smaller than a single row must still permit a complete
// durable write, followed by recovery under a different budget.
func TestAgentMemoryQueueRecovery(t *testing.T) {
	var offline atomic.Bool
	offline.Store(true)
	var delivered atomic.Int64
	receiver := ingest.Server{Write: func(_ context.Context, tenant logdata.Tenant, rows []logdata.Row) error {
		for _, row := range rows {
			if tenant.String() != "81:2" || row.Fields["_msg"] != "persistent" || row.Fields["app"] != "worker" {
				t.Errorf("unexpected delivery %v %v", tenant, row)
			}
		}
		delivered.Add(int64(len(rows)))
		return nil
	}}
	mux := http.NewServeMux()
	receiver.RegisterJSON(mux)
	dst := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if offline.Load() {
			w.WriteHeader(503)
			return
		}
		mux.ServeHTTP(w, r)
	}))
	defer dst.Close()
	dir := t.TempDir()
	args := []string{"-tmpDataPath=" + dir, "-httpListenAddr=127.0.0.1:0", "-remoteWrite.url=" + dst.URL, "-shutdownTimeout=150ms", "-maxConcurrentInserts=1"}
	o := parse(t, append(args, "-memory.allowedBytes=1")...)
	a, stop := start(t, o)
	if !o.server.InternStringDisableCache {
		t.Fatal("one byte must disable caching")
	}
	request(t, a, "/insert/jsonline?_stream_fields=app", "", "", strings.Repeat(`{"_msg":"persistent","app":"worker"}`+"\n", 3), 200)
	packets, err := filepath.Glob(filepath.Join(dir, o.spool, "batch-*", "*.zst"))
	if err != nil || len(packets) != 1 {
		t.Fatalf("expected a published packet after acknowledgment, got %v (%v)", packets, err)
	}
	stop()
	invalid := parse(t, append(args, "-memory.allowedPercent=100")...)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if err := invalid.run(ctx, func(addresses) { cancel() }); err == nil || !strings.Contains(err.Error(), "memory.allowedPercent") {
		t.Fatal("invalid budget did not stop startup", err)
	}
	offline.Store(false)
	o = parse(t, append(args, "-memory.allowedBytes=64KiB", "-shutdownTimeout=3s")...)
	_, stop = start(t, o)
	stop()
	if o.server.InternStringDisableCache || o.server.InternStringMaxLen >= 500 || delivered.Load() != 3 {
		t.Fatalf("disabled %t, length %d, recovered rows %d", o.server.InternStringDisableCache, o.server.InternStringMaxLen, delivered.Load())
	}
}
