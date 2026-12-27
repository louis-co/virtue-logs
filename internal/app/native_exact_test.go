package app

import (
	"context"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
)

var exactTenant = logdata.Tenant{Account: 17, Project: 19}

func exactRequest(t *testing.T, times ...int64) request {
	t.Helper()
	var body []byte
	for _, ns := range times {
		var err error
		body, err = ingest.AppendNativeV1(body, exactTenant, logdata.Row{
			Time: ns, Fields: map[string]string{"_stream": `{host="label"}`, "host": "record", "_msg": "strict"},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return request{method: "POST", path: "/insert/native?version=v1&preserve_stream_labels=1",
		tenant: exactTenant, body: string(body), headers: map[string]string{ingest.NativeExactHeader: exactTenant.String()}}
}

func checkExact(t *testing.T, a *App, req request, code, count int) {
	t.Helper()
	h := req.call(t, a, code).Result().Header
	if code == 200 && req.headers[ingest.NativeExactHeader] != "" {
		if h.Get(ingest.NativeExactHeader) != exactTenant.String() || h.Get("X-Open-VLogs-Exact-Durability") != "sync" ||
			h.Get(ingest.NativePreserveHeader) != "1" || h.Get("X-Open-VLogs-Ingested") != strconv.Itoa(count) || h.Get("X-Open-VLogs-Skipped") != "0" {
			t.Fatalf("missing exact receipt: %v", h)
		}
	} else if h.Values(ingest.NativeExactHeader) != nil || h.Values(ingest.NativeExactDurabilityHeader) != nil {
		t.Fatalf("unexpected exact receipt: %v", h)
	}
}

func exactStorage(t *testing.T, dir string, opts store.Options) *App {
	t.Helper()
	opts.DisableBackground = true
	db, err := store.Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	a, err := New(Config{DB: db})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := a.Close(); err != nil {
			t.Error(err)
		}
	})
	return a
}

func TestNativeExactStorageWindows(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Hour)
	for _, age := range []time.Duration{0, time.Hour} {
		a := exactStorage(t, t.TempDir(), store.Options{
			Now: func() time.Time { return now }, Retention: 48 * time.Hour, MaxBackfillAge: age, Future: time.Hour,
		})
		db := a.cfg.DB
		lower, upper := db.IngestBounds()
		checkExact(t, a, exactRequest(t), 200, 0)
		for _, bad := range []int64{lower - 1, upper + 1} {
			checkExact(t, a, exactRequest(t, now.UnixNano(), bad), 503, 0)
		}
		if st := db.Status(); st.Rows != 0 || st.WALSyncs != 0 {
			t.Fatalf("invalid batch reached WAL: %+v", st)
		}
		checkExact(t, a, exactRequest(t, lower, upper), 200, 2)
		if st := db.Status(); st.Rows != 2 || st.WALSyncs == 0 || st.WALBytes == 0 {
			t.Fatalf("missing synced rows: %+v", st)
		}
		ordinary := exactRequest(t, lower-1, upper+1)
		ordinary.headers = nil
		checkExact(t, a, ordinary, 200, 0)
		if db.Status().Rows != 2 {
			t.Fatal("ordinary window filtering changed")
		}
	}
}

func TestNativeExactWALRecovery(t *testing.T) {
	if dir := os.Getenv("OV_TEST_EXACT_WAL_DIR"); dir != "" {
		a := exactStorage(t, dir, store.Options{})
		checkExact(t, a, exactRequest(t, time.Now().UnixNano()), 200, 1)
		os.Exit(0) // No graceful close or checkpoint after the HTTP receipt.
	}
	dir := t.TempDir()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestNativeExactWALRecovery$")
	cmd.Env = append(os.Environ(), "OV_TEST_EXACT_WAL_DIR="+dir, "GORACE=atexit_sleep_ms=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	a := exactStorage(t, dir, store.Options{})
	var got []logdata.Row
	err := a.cfg.DB.Scan(t.Context(), exactTenant, store.ScanOptions{}, func(rows []logdata.Row) error {
		got = append(got, rows...)
		return nil
	})
	if err != nil || len(got) != 1 || got[0].Fields["_stream"] != `{host="label"}` || got[0].Fields["host"] != "record" || got[0].Fields["_msg"] != "strict" {
		t.Fatalf("WAL replay: %v, %v", got, err)
	}
}

func TestNativeExactUnsupported(t *testing.T) {
	now := time.Now().UnixNano()
	buffered := exactStorage(t, t.TempDir(), store.Options{Durability: "buffered"})
	custom := database(t, Config{Ingest: &ingest.Server{Write: func(context.Context, logdata.Tenant, []logdata.Row) error {
		t.Fatal("ordinary sink used for strict request")
		return nil
	}}})
	for _, req := range []request{exactRequest(t), exactRequest(t, now)} {
		checkExact(t, buffered, req, 412, 0)
		checkExact(t, custom, req, 412, 0)
	}
	if buffered.cfg.DB.Status().Rows != 0 || custom.cfg.DB.Status().Rows != 0 {
		t.Fatal("unsupported exact write stored rows")
	}
	req := exactRequest(t, now)
	req.headers = nil
	checkExact(t, buffered, req, 200, 0)
	if st := buffered.cfg.DB.Status(); st.Rows != 1 || st.WALSyncs != 0 {
		t.Fatalf("ordinary buffered behavior changed: %+v", st)
	}
}

func TestNativeExactCluster(t *testing.T) {
	cfg := Config{DisableInsert: true, DisableSelect: true}
	left, right := leaf(t, cfg), leaf(t, cfg)
	hub := frontend(t, cfg, left, right)
	parent := frontend(t, Config{}, hub)
	now := time.Now().UnixNano()
	checkExact(t, parent.app, exactRequest(t), 200, 0)
	checkExact(t, parent.app, exactRequest(t, now, now+1), 200, 2)
	for _, n := range []*node{left, right} {
		if st := n.app.cfg.DB.Status(); st.Rows != 1 || st.WALSyncs != 1 {
			t.Fatalf("missing strict shard write: %+v", st)
		}
	}
	lo, hi := left.app.cfg.DB.IngestBounds()
	for _, bad := range []int64{lo - 1, hi + int64(time.Hour)} {
		checkExact(t, parent.app, exactRequest(t, bad), 503, 0)
	}
	checkNode(t, left, 1)
	checkNode(t, right, 1)
}

func TestNativeExactBufferedShard(t *testing.T) {
	buffered := exactStorage(t, t.TempDir(), store.Options{Durability: "buffered"})
	srv := httptest.NewServer(buffered)
	defer srv.Close()
	healthy := leaf(t, Config{DisableInsert: true})
	hub := frontend(t, Config{DisableInsert: true}, &node{app: buffered, server: srv}, healthy)
	parent := frontend(t, Config{}, hub)
	checkExact(t, parent.app, exactRequest(t), 503, 0)
	checkExact(t, parent.app, exactRequest(t, time.Now().UnixNano()), 503, 0)
	checkNode(t, healthy, 0)
	if buffered.cfg.DB.Status().Rows != 0 {
		t.Fatal("strict write reached a buffered leaf")
	}
}
