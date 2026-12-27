package collector

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

func heldFiles(t *testing.T, q *Queue) []string {
	t.Helper()
	entries, err := os.ReadDir(q.held.dir)
	if err != nil {
		t.Fatal(err)
	}
	var paths []string
	for _, e := range entries {
		fi, err := e.Info()
		if err != nil || !heldName.MatchString(e.Name()) || !fi.Mode().IsRegular() || fi.Mode().Perm() != 0600 {
			t.Fatalf("bad held record: %v", err)
		}
		paths = append(paths, filepath.Join(q.held.dir, e.Name()))
	}
	return paths
}

func checkPending(t *testing.T, q *Queue, want int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	if err := q.WaitEmpty(ctx); !errors.Is(err, ErrQuarantinePending) || ctx.Err() != nil {
		t.Fatalf("expected held records after regular delivery: %v", err)
	}
	if q.Ready() || q.held.rows != want || len(heldFiles(t, q)) != want {
		t.Fatalf("incorrect pending count %d vs %d or false readiness", q.held.rows, want)
	}
}

// Use the public native endpoint as the decoder. The replay must preserve
// both the original tenant and the exact stream, content and timestamp.
func recoverHeld(t *testing.T, path string, tenant logdata.Tenant) logdata.Row {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(filepath.Base(path), heldPrefix(tenant, raw)) {
		t.Fatal("held name does not match record")
	}
	sink := newFileSink()
	server := sink.server()
	server.WriteStrict = server.Write
	mux := http.NewServeMux()
	server.RegisterNative(mux)
	req := httptest.NewRequest("POST", "/insert/native?version=v1&preserve_stream_labels=1", bytes.NewReader(raw))
	tenant.SetHeaders(req.Header)
	req.Header.Set(ingest.NativeExactHeader, tenant.String())
	req.Header.Set("Content-Type", "application/octet-stream")
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != 200 || w.Header().Get(ingest.NativeExactDurabilityHeader) != "sync" || w.Header().Get("X-Open-VLogs-Ingested") != "1" || len(sink.received) != 1 || sink.received[0].tenant != tenant {
		t.Fatalf("native replay failed status=%d %v", w.Code, w.Header())
	}
	return sink.received[0].row
}

func TestQuarantineLargeJSON(t *testing.T) {
	r := newReceiver(t)
	cfg := Config{Dir: t.TempDir(), Destinations: []Destination{r.destination()}, FileQuarantineBytes: 2 << 20}
	q := openQueue(t, cfg)
	file := filepath.Join(t.TempDir(), "agent.log")
	tenant := logdata.Tenant{Account: 7, Project: 9}
	fc := fileConfig(t, file)
	fc.Rules[0].Tenant = tenant
	fc.Relay = q
	fc.MaxLineBytes = 2 << 20
	now := time.Now().UTC()
	server := &ingest.Server{Write: q.Write, MaxLineBytes: 2 << 20, Now: func() time.Time { return now }}
	f := openFiles(t, fc, server)
	large := strings.Repeat("\x01", 3<<19)
	appendFile(t, file, "before\n"+large+"\nafter\n")
	poll(t, f)
	checkPending(t, q, 1)
	got := r.read()
	if len(got) != 2 || got[0].row.Fields["_msg"] != "before" || got[1].row.Fields["_msg"] != "after" || got[1].row.Time != now.UnixNano()+2 {
		t.Fatal("neighbor rows missing or replayed")
	}
	if f.stats.Lines.Load() != 2 || f.stats.Skipped.Load() != 0 || f.stats.Quarantined.Load() != 1 {
		t.Fatal("incorrect counts")
	}
	h, err := Handler(q, server, Auth{}, f)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/ready", nil))
	if w.Code != 503 {
		t.Fatal("incorrect readiness")
	}
	report := string((RelayOptions{}).Report(q, server, nil, f))
	for _, s := range []string{"ovagent_quarantine_rows 1", "ovagent_collector_rows_quarantined_total{source=\"file\"} 1", fmt.Sprintf("ovagent_quarantine_bytes %d", q.held.bytes)} {
		if !strings.Contains(report, s) || strings.Contains(report, file) {
			t.Fatalf("missing or unsafe metric %s", s)
		}
	}
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := stopQueue(q); !errors.Is(err, ErrQuarantinePending) {
		t.Fatal(err)
	}
	q = openQueue(t, cfg)
	fc.Relay = q
	server.Write = q.Write
	f = openFiles(t, fc, server)
	poll(t, f)
	checkPending(t, q, 1)
	if f.stats.Quarantined.Load() != 0 || len(r.read()) != 2 {
		t.Fatal("replayed held data after restart")
	}
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	path := heldFiles(t, q)[0]
	if err := stopQueue(q); !errors.Is(err, ErrQuarantinePending) {
		t.Fatal(err)
	}
	row := recoverHeld(t, path, tenant)
	if row.Fields["_msg"] != large || row.Time != now.UnixNano()+1 || row.Fields["_stream"] != got[0].row.Fields["_stream"] {
		t.Fatal("unrecoverable original event")
	}
	cfg.FileQuarantineBytes = 0
	if unexpected, err := Open(cfg); !errors.Is(err, ErrQuarantinePending) {
		if unexpected != nil {
			stopQueue(unexpected)
		}
		t.Fatalf("hid pending records: %v", err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	q = openQueue(t, cfg)
	if !q.Ready() {
		t.Fatal("still blocked after offline recovery")
	}
}

func TestQuarantineFullAndRetry(t *testing.T) {
	r := newReceiver(t)
	cfg := Config{Dir: t.TempDir(), Destinations: []Destination{r.destination()}, MaxBlockBytes: 512, FileQuarantineBytes: 1500}
	q := openQueue(t, cfg)
	file := filepath.Join(t.TempDir(), "events.log")
	fc := fileConfig(t, file)
	fc.Relay = q
	fc.FileField = ""
	fc.HostnameField = ""
	s := &ingest.Server{Write: q.Write}
	f := openFiles(t, fc, s)
	stamp := "2026-08-03T12:00:00Z "
	// The two events close before the earlier stderr line. Pause at the
	// second held row and resume the open fragment across a restart.
	line := stamp + "stdout F " + strings.Repeat("q", 1000) + "\n"
	appendFile(t, file, stamp+"stderr P unfin\n"+line+line+stamp+"stderr F ished\n")
	for range 2 {
		if err := f.Poll(t.Context()); !errors.Is(err, quarantineFull) {
			t.Fatalf("wanted a full quarantine: %v", err)
		}
		checkPending(t, q, 1)
		for _, cp := range f.state {
			if cp.ReplayBytes <= 0 || cp.Offset != 0 {
				t.Fatalf("lost partial line boundary: %+v", cp)
			}
		}
	}
	if err := f.Shutdown(t.Context()); !errors.Is(err, quarantineFull) {
		t.Fatal(err)
	}
	if err := stopQueue(q); !errors.Is(err, ErrQuarantinePending) {
		t.Fatal(err)
	}
	cfg.FileQuarantineBytes = 4096
	q = openQueue(t, cfg)
	fc.Relay = q
	s.Write = q.Write
	f = openFiles(t, fc, s)
	poll(t, f)
	checkPending(t, q, 2)
	got := r.read()
	if len(got) != 1 || got[0].row.Fields["_msg"] != "unfinished" || got[0].row.Fields["output_stream"] != "stderr" {
		t.Fatal("lost or duplicated partial stream")
	}
	times := map[int64]bool{}
	for _, path := range heldFiles(t, q) {
		row := recoverHeld(t, path, logdata.Tenant{})
		if row.Fields["_msg"] != strings.Repeat("q", 1000) || row.Fields["output_stream"] != "stdout" {
			t.Fatal("wrong event")
		}
		times[row.Time] = true
	}
	if len(times) != 2 || !times[got[0].row.Time-1] || !times[got[0].row.Time-2] {
		t.Fatal("timestamp tie break changed on retry")
	}
}

func TestQuarantineAdmissionFailures(t *testing.T) {
	for _, mode := range []string{"queue-full", "directory", "cancelled", "bad-encoding", "file-count"} {
		t.Run(mode, func(t *testing.T) {
			r := newReceiver(t)
			dst := r.destination()
			payload := strings.Repeat("x", 1000)
			if mode == "queue-full" {
				dst.MaxDiskBytes = 1
				payload = "ordinary"
			}
			cfg := Config{Dir: t.TempDir(), Destinations: []Destination{dst}, MaxBlockBytes: 512, FileQuarantineBytes: 1 << 20}
			q := openQueue(t, cfg)
			path := filepath.Join(t.TempDir(), "main.log")
			fc := fileConfig(t, path)
			fc.Relay = q
			appendFile(t, path, payload+"\n")
			f := openFiles(t, fc, &ingest.Server{Write: q.Write})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var want error
			switch mode {
			case "directory":
				// Substituting an equally private directory is still an unsafe change.
				if err := os.Rename(q.held.dir, q.held.dir+"-moved"); err != nil {
					t.Fatal(err)
				}
				if err := os.Mkdir(q.held.dir, 0700); err != nil {
					t.Fatal(err)
				}
				want = quarantineIO
			case "queue-full":
				want = ErrFull
			case "cancelled":
				cancel()
				if err := q.holdFile(ctx, &fileRefusal{cause: errBlockSize, row: testRow("record", "node")}); !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
				want = context.Canceled
			case "file-count":
				q.mu.Lock()
				q.held.rows = maxHeldRows
				q.mu.Unlock()
				want = quarantineFull
			case "bad-encoding":
				bad := testRow("record", "node")
				bad.Fields["_stream"] = "malformed"
				refused, ok := q.checkFileRow(logdata.Tenant{}, bad).(*fileRefusal)
				if !ok || !errors.Is(q.holdFile(ctx, refused), errEncoding) || len(heldFiles(t, q)) != 0 {
					t.Fatal("quarantined an encoding failure")
				}
				return
			}
			if err := f.Poll(ctx); !errors.Is(err, want) {
				t.Fatalf("got %v, want %v", err, want)
			}
			for _, cp := range f.state {
				if cp.Offset != 0 {
					t.Fatal("advanced during refusal")
				}
			}
			if len(heldFiles(t, q)) != 0 || f.stats.Lines.Load()+f.stats.Skipped.Load()+f.stats.Quarantined.Load() != 0 || r.requests.Load() != 0 {
				t.Fatal("reported success for uncommitted input")
			}
		})
	}
}

func TestQuarantineRecoveryAndExclusion(t *testing.T) {
	r := newReceiver(t)
	cfg := Config{Dir: t.TempDir(), Destinations: []Destination{r.destination()}, MaxBlockBytes: 200, FileQuarantineBytes: 1 << 20}
	q := openQueue(t, cfg)
	bad := &fileRefusal{cause: errBlockSize, tenant: logdata.Tenant{Account: 1}, row: testRow(strings.Repeat("unroutable", 50), "host")}
	for range 2 {
		if err := q.holdFile(t.Context(), bad); err != nil {
			t.Fatal(err)
		}
	}
	checkPending(t, q, 2)
	paths := heldFiles(t, q)
	// Explicit path, wildcard, hidden directory and directory alias must
	// not forward this collector's own spool, including across tenants.
	alias := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(q.held.dir, alias); err != nil {
		t.Fatal(err)
	}
	for _, pattern := range []string{paths[0], filepath.Join(q.held.dir, "*"), filepath.Join(cfg.Dir, ".*", "*.native"), filepath.Join(alias, filepath.Base(paths[0]))} {
		fc := fileConfig(t, pattern)
		fc.Relay = q
		f := openFiles(t, fc, &ingest.Server{Write: q.Write})
		poll(t, f)
		if len(f.state) != 0 || f.stats.Open.Load() != 0 {
			t.Fatalf("collector opened a held record via %s", pattern)
		}
		if err := f.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if err := stopQueue(q); !errors.Is(err, ErrQuarantinePending) {
		t.Fatal(err)
	}
	tmp := filepath.Join(q.held.dir, ".pending-123456")
	if err := os.WriteFile(tmp, []byte("unpublished"), 0600); err != nil {
		t.Fatal(err)
	}
	q = openQueue(t, cfg)
	checkPending(t, q, 2)
	if err := stopQueue(q); !errors.Is(err, ErrQuarantinePending) {
		t.Fatal(err)
	}
	original, err := os.ReadFile(paths[0])
	if err != nil {
		t.Fatal(err)
	}
	original[len(original)-1] ^= 1
	if err := os.WriteFile(paths[0], original, 0600); err != nil {
		t.Fatal(err)
	}
	for _, limit := range []int64{cfg.FileQuarantineBytes, 0} {
		cfg.FileQuarantineBytes = limit
		if other, err := Open(cfg); !errors.Is(err, quarantineIO) {
			if other != nil {
				stopQueue(other)
			}
			t.Fatalf("corrupt payload with limit %d: %v", limit, err)
		}
	}
	if _, err := os.Stat(paths[0]); err != nil {
		t.Fatal("erased suspect payload")
	}
}

func TestQuarantineDoesNotAcceptHTTP(t *testing.T) {
	r := newReceiver(t)
	q := openQueue(t, Config{Dir: t.TempDir(), Destinations: []Destination{r.destination()}, MaxBlockBytes: 200, FileQuarantineBytes: 2 << 20})
	s := &ingest.Server{Write: q.Write}
	handler, err := Handler(q, s, Auth{})
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/insert/jsonline", strings.NewReader(fmt.Sprintf("{\"_msg\":\"%s\"}\n", strings.Repeat("z", 300)))))
	if w.Code != 503 || w.Header().Get("X-Open-VLogs-Ingested") != "0" || len(heldFiles(t, q)) > 0 {
		t.Fatalf("%d %v", w.Code, w.Header())
	}
}

func TestQuarantineRefusesSymlinkAndForeignObjects(t *testing.T) {
	for _, mode := range []string{"dir-link", "foreign", "object-link"} {
		t.Run(mode, func(t *testing.T) {
			path := t.TempDir()
			target := filepath.Join(t.TempDir(), "outside")
			if err := os.WriteFile(target, []byte("keep"), 0600); err != nil {
				t.Fatal(err)
			}
			dir := filepath.Join(path, quarantineName)
			if mode == "dir-link" {
				if err := os.Symlink(filepath.Dir(target), dir); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := os.Mkdir(dir, 0700); err != nil {
					t.Fatal(err)
				}
				if mode == "foreign" {
					if err := os.WriteFile(filepath.Join(dir, "unknown"), []byte("ignore"), 0600); err != nil {
						t.Fatal(err)
					}
				} else if err := os.Symlink(target, filepath.Join(dir, ".pending-1")); err != nil {
					t.Fatal(err)
				}
			}
			cfg := Config{Dir: path, Destinations: []Destination{newReceiver(t).destination()}}
			for _, limit := range []int64{0, 1 << 20} {
				cfg.FileQuarantineBytes = limit
				if q, err := Open(cfg); !errors.Is(err, quarantineIO) {
					if q != nil {
						stopQueue(q)
					}
					t.Fatalf("unexpected entry with limit %d: %v", limit, err)
				}
			}
			if data, err := os.ReadFile(target); err != nil || string(data) != "keep" {
				t.Fatal("changed unrelated file")
			}
		})
	}
}

func TestQuarantineInterruptedDisable(t *testing.T) {
	cfg := Config{Dir: t.TempDir(), Destinations: []Destination{newReceiver(t).destination()}}
	dir := filepath.Join(cfg.Dir, quarantineName)
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	// The agent stopped before the native file was linked. The checkpoint
	// therefore still points at the input and there is nothing to recover.
	tmp := filepath.Join(dir, ".pending-345")
	if err := os.WriteFile(tmp, []byte("partial"), 0600); err != nil {
		t.Fatal(err)
	}
	q := openQueue(t, cfg)
	if _, err := os.Lstat(tmp); !os.IsNotExist(err) || !q.Ready() || q.held.rows != 0 {
		t.Fatalf("unpublished entry blocked restart: %v, ready=%v, held=%d", err, q.Ready(), q.held.rows)
	}
}

func TestQuarantineRejectedMirrorRestart(t *testing.T) {
	q, a, b, _ := mirrorQueue(t, 1, 0)
	if err := stopQueue(q); err != nil {
		t.Fatal(err)
	}
	d1, d2 := a.destination(), b.destination()
	d1.URL += "/insert/native"
	d2.URL += "/insert/multitenant/native"
	cfg := Config{Dir: q.dir, Destinations: []Destination{d1, d2}, FileQuarantineBytes: 1 << 20}
	if other, err := Open(cfg); err == nil {
		stopQueue(other)
		t.Fatal("reopened mirror queue without control")
	} else if !strings.Contains(err.Error(), "mirror control") {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(q.dir, quarantineName)); !os.IsNotExist(err) {
		t.Fatalf("rejected configuration changed the mirror queue: %v", err)
	}
}
