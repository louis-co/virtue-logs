package main

import (
	"context"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"runtime/debug"
	"strconv"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/app"
	"github.com/louis-co/open-vlogs/internal/cluster"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/membudget"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/store"
)

func TestHeapPolicy(t *testing.T) {
	defer debug.SetGCPercent(debug.SetGCPercent(91))
	for _, value := range []string{"off", "120", ""} {
		t.Setenv("GOGC", value)
		configureHeap()
		if prev := debug.SetGCPercent(91); prev != 91 {
			t.Fatalf("changed runtime policy with GOGC=%q to %d", value, prev)
		}
	}
	if err := os.Unsetenv("GOGC"); err != nil {
		t.Fatal(err)
	}
	configureHeap()
	if prev := debug.SetGCPercent(91); prev != 60 {
		t.Fatalf("default GC target = %d", prev)
	}
}

func TestCacheBudget(t *testing.T) {
	for _, c := range []struct {
		bytes     int64
		percent   float64
		ram, want int64
	}{
		{0, 0, 8 << 30, 64 << 20}, {0, 0, 64 << 20, 8 << 20}, {0, 0, 0, 64 << 20}, {0, 0.1, 1000, 1},
		{0, 100, 10000, 10000}, {0, 25, 4000000, 1000000}, {42, 25, 4000, 42}, {109, 0, 0, 109},
	} {
		b, err := cacheBudget(c.bytes, c.percent, c.ram)
		if err != nil || b != c.want {
			t.Errorf("%+v: got %d (%v)", c, b, err)
		}
	}
	for _, p := range []float64{-1, 100.1, math.NaN(), math.Inf(1), 3} {
		if _, err := cacheBudget(0, p, 0); err == nil {
			t.Errorf("unexpected budget for %v with unknown available memory", p)
		}
	}
	o, err := parseOptions("-memory.allowedBytes=8MiB", "-memory.allowedPercent=99", "-blockcache.missesBeforeCaching=0", "-storage.hotBytes=2MiB")
	if err != nil || o.storage.CacheBytes != 8<<20 || o.storage.CacheMisses != 1 || o.storage.HotBytes != 2<<20 || o.storage.CompressedBufferBytes != 16<<20 {
		t.Fatal(err)
	}
	for k, n := range map[string]int64{"0": 0, "1MiB": 1 << 20, "8MiB": 8 << 20} {
		o, err := parseOptions("-storage.compressedBufferBytes=" + k)
		if err != nil || o.storage.CompressedBufferBytes != n {
			t.Error(k, err)
		}
	}
	for _, arg := range []string{"-storage.compressedBufferBytes=-1", "-memory.allowedPercent=nan", "-memory.allowedPercent=101", "-blockcache.missesBeforeCaching=65536", "-blockcache.missesBeforeCaching=-1", "-storage.hotBytes=0", "-storage.hotBytes=3GiB"} {
		if _, err := parseOptions(arg); err == nil {
			t.Error("accepted", arg)
		}
	}
}

func TestDefaultSmallDictionaryAdmission(t *testing.T) {
	for _, args := range [][]string{nil, {"-blockcache.missesBeforeCaching=0"}, {"-blockcache.missesBeforeCaching=2"}, {"-blockcache.missesBeforeCaching=7"}} {
		opts, err := parseOptions(args...)
		if err != nil {
			t.Fatal(err)
		}
		if got := opts.storage.CacheSmallDictionaries; got != (len(args) == 0) {
			t.Fatalf("args=%v small dictionaries=%t", args, got)
		}
	}
}

func TestSharedQueryMemoryFlags(t *testing.T) {
	for _, tc := range []struct {
		flags []string
		limit int64
	}{
		{nil, search.DefaultQueryMemory(membudget.AvailableRAM())},
		{[]string{"-memory.allowedBytes=8MiB", "-memory.allowedPercent=99"}, 4 << 20},
		{[]string{"-memory.allowedBytes=1"}, 1},
		{[]string{"-memory.allowedBytes=1001", "-search.maxMemoryPerQuery=1MiB", "-storageNode=localhost:9450"}, 500},
	} {
		o, err := parseOptions(tc.flags...)
		if err != nil {
			t.Fatal(err)
		}
		if got := o.config.Search.MemoryPool().Limit(); got != tc.limit {
			t.Errorf("flags=%v limit=%d want=%d", tc.flags, got, tc.limit)
		}
	}
	// The runtime limit also bounds memory in a container with a larger host.
	defer debug.SetMemoryLimit(debug.SetMemoryLimit(16 << 20))
	total := membudget.AvailableRAM()
	for _, pc := range []int64{0, 25, 100} {
		o, err := parseOptions("-memory.allowedPercent=" + strconv.FormatInt(pc, 10))
		if err != nil {
			t.Fatal(err)
		}
		cache, query := total*pc/100, total*pc/200
		if pc == 0 {
			cache, query = total/8, total*3/10
		}
		if got := o.config.Search.MemoryPool().Limit(); got != query || o.storage.CacheBytes != cache {
			t.Fatalf("pc=%d shared=%d cache=%d", pc, got, o.storage.CacheBytes)
		}
	}
	if search.DefaultQueryMemory(0) != 256<<20 || search.DefaultQueryMemory(math.MaxInt64) <= 0 {
		t.Fatal("unknown or large memory limit")
	}
}

type queryMemoryLeaf struct{ cluster.Reader }

func (queryMemoryLeaf) Scan(_ context.Context, _ logdata.Tenant, _ store.ScanOptions, visit func([]logdata.Row) error) error {
	return visit([]logdata.Row{{Fields: map[string]string{"x": "one"}}, {Fields: map[string]string{"x": "two"}}})
}

type queryMemoryWriter struct {
	*httptest.ResponseRecorder
	inspect func()
}

func (w queryMemoryWriter) Write(b []byte) (int, error) {
	w.inspect()
	return w.ResponseRecorder.Write(b)
}

func TestClusterQueryMemoryMetrics(t *testing.T) {
	// Synthetic in-process storage endpoint, real RPC reduction and public
	// handler. No DB or local cache is attached to the frontend.
	mux := http.NewServeMux()
	(&cluster.Server{Reader: queryMemoryLeaf{}}).Register(mux)
	leaf := httptest.NewServer(mux)
	defer leaf.Close()
	o, err := parseOptions("-storageNode="+leaf.URL, "-memory.allowedBytes=2048", "-search.maxMemoryPerQuery=1MiB", "-search.allowPartialResponse")
	if err != nil {
		t.Fatal(err)
	}
	client, err := o.nodes.open()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	o.config.Cluster = client
	a, err := app.New(o.config)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	check := func(usage int64) {
		w := httptest.NewRecorder()
		a.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
		for _, metric := range []string{"vl_query_memory_limit_bytes 1024", "vl_query_memory_usage_bytes " + strconv.FormatInt(usage, 10), "vl_query_memory_limit_reached_total 1", "open_vlogs_query_stage_memory_limit_bytes 1048576"} {
			if !strings.Contains(w.Body.String(), "\n"+metric+"\n") {
				t.Errorf("missing metric %s", metric)
			}
		}
	}
	request := func(q string) *http.Request {
		return httptest.NewRequest("GET", "/select/logsql/query?query="+url.QueryEscape(q), nil)
	}
	w := httptest.NewRecorder()
	a.ServeHTTP(w, request("* | stats by (x) count() n"))
	if w.Code != 422 || !strings.Contains(w.Body.String(), "shared query memory") {
		t.Fatalf("HTTP %d %q", w.Code, w.Body.String())
	}
	check(0)
	w = httptest.NewRecorder()
	var active int64
	a.ServeHTTP(queryMemoryWriter{w, func() { active = o.config.Search.MemoryPool().Used(); check(active) }}, request("* | stats count() n"))
	if active <= 0 || active > 1024 || w.Code != 200 || !strings.Contains(w.Body.String(), `"n":"2"`) || client.Nodes()[0].ReducedScans == 0 {
		t.Fatalf("usage=%d HTTP %d %q nodes=%+v", active, w.Code, w.Body.String(), client.Nodes())
	}
	check(0)
}
