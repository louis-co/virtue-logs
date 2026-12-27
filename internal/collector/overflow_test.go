package collector

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/metrics"
)

func optionalReplica(r *receiver, limit int64) Destination {
	d := r.destination()
	d.MaxDiskBytes = limit
	d.OverflowPolicy = "drop-oldest"
	return d
}

func overflowRows(n int) []logdata.Row {
	rows := make([]logdata.Row, n)
	for i := range rows {
		rows[i] = testRow(fmt.Sprintf("event-%04d", i), "edge")
	}
	return rows
}

func checkEvents(t *testing.T, r *receiver, rows []logdata.Row) {
	t.Helper()
	got := r.read()
	if len(got) != len(rows) {
		t.Fatalf("got %d events, want %d", len(got), len(rows))
	}
	for i, row := range rows {
		e := got[i]
		if e.tenant.Account != 7 || e.row.Time != row.Time || e.row.Fields["_msg"] != row.Fields["_msg"] || e.row.Fields["_stream"] != row.Fields["_stream"] {
			t.Fatalf("unexpected event %d: %+v", i, e)
		}
	}
}

func overflowWrite(t *testing.T, q *Queue, rows ...logdata.Row) {
	t.Helper()
	if err := q.Write(t.Context(), logdata.Tenant{Account: 7}, rows); err != nil {
		t.Fatal(err)
	}
}

func checkCounter(t *testing.T, q *Queue, target int, name string, want uint64) {
	t.Helper()
	report := metrics.New(false, nil)
	q.appendMetrics(report, false)
	line := fmt.Sprintf("%s{url=\"%d:secret-url\"} %d\n", name, target, want)
	if !strings.Contains(string(report.Bytes()), line) {
		t.Fatalf("missing %s in %s", line, report.Bytes())
	}
}

func TestOverflowOfflineReplicasRestart(t *testing.T) {
	good, small, large := newReceiver(t), newReceiver(t), newReceiver(t)
	small.status.Store(503)
	large.status.Store(429)
	cfg := Config{Dir: t.TempDir(), MaxBlockBytes: 160, Destinations: []Destination{
		optionalReplica(small, 200), good.destination(), optionalReplica(large, 470),
	}}
	q := openQueue(t, cfg)
	rows := overflowRows(25)
	overflowWrite(t, q, rows[0])
	eventually(t, func() bool { return small.requests.Load() >= 2 && large.requests.Load() >= 2 })
	for _, row := range rows[1:12] {
		overflowWrite(t, q, row)
	}
	// One batch larger than either optional budget.
	overflowWrite(t, q, rows[12:]...)
	eventually(t, func() bool {
		q.mu.Lock()
		defer q.mu.Unlock()
		return len(q.targets[1].pending) == 0
	})
	checkEvents(t, good, rows)
	if !q.Ready() {
		t.Fatal("optional queue blocked admission")
	}
	checkCounter(t, q, 2, "vlagent_remotewrite_rows_dropped_total", 0)
	for i, keep := range map[int]int{0: 1, 2: 3} {
		d := q.targets[i]
		all, err := q.encode(t.Context(), logdata.Tenant{Account: 7}, rows)
		if err != nil {
			t.Fatal(err)
		}
		var total uint64
		for _, b := range all {
			if b.index == i {
				total += uint64(len(b.data) + packetHeader)
			}
		}
		q.mu.Lock()
		n, remaining := len(d.pending), d.pendingBytes
		q.mu.Unlock()
		if n != keep || remaining > d.cfg.MaxDiskBytes {
			t.Fatalf("target %d retained %d packets and %d bytes", i, n, remaining)
		}
		for _, kind := range []string{"packets", "rows", "bytes"} {
			want := uint64(len(rows) - keep)
			if kind == "bytes" {
				want = total - uint64(remaining)
			}
			checkCounter(t, q, i+1, "vlagent_remotewrite_"+kind+"_dropped_total", want)
			checkCounter(t, q, i+1, "ovagent_remote_overflow_"+kind+"_total", want)
		}
	}
	if !errors.Is(stopQueue(q), context.Canceled) {
		t.Fatal("expected offline backlog")
	}
	files, err := filepath.Glob(filepath.Join(cfg.Dir, "batch-*", "*.zst"))
	if err != nil || len(files) != 4 {
		t.Fatal(err, files)
	}
	small.status.Store(0)
	large.status.Store(0)
	slices.Reverse(cfg.Destinations)
	q = openQueue(t, cfg)
	drain(t, q)
	checkEvents(t, good, rows)
	checkEvents(t, small, rows[24:])
	checkEvents(t, large, rows[22:])
}

func TestOverflowOversizedPacketAndRequiredRefusal(t *testing.T) {
	good, small := newReceiver(t), newReceiver(t)
	good.status.Store(503)
	small.status.Store(503)
	req := good.destination()
	req.MaxDiskBytes = 200
	cfg := Config{Dir: t.TempDir(), Destinations: []Destination{optionalReplica(small, 200), req}}
	q := openQueue(t, cfg)
	rows := overflowRows(3)
	overflowWrite(t, q, rows[0])
	if err := q.Write(t.Context(), logdata.Tenant{Account: 7}, rows[1:]); !errors.Is(err, ErrFull) {
		t.Fatal(err)
	}
	if q.Ready() {
		t.Fatal("required queue full")
	}
	checkCounter(t, q, 1, "ovagent_remote_overflow_packets_total", 0)
	good.status.Store(0)
	eventually(t, func() bool { return q.Ready() })
	stopQueue(q)
	cfg.Destinations[1] = good.destination()
	q = openQueue(t, cfg)
	big := testRow(strings.Repeat("0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ+!_", 100), "edge")
	// Two rows in one packet that can never fit. Preserve the old small one.
	overflowWrite(t, q, big, rows[1])
	checkCounter(t, q, 1, "ovagent_remote_overflow_packets_total", 1)
	checkCounter(t, q, 1, "ovagent_remote_overflow_rows_total", 2)
	checkCounter(t, q, 1, "ovagent_remote_overflow_uncertain_rows_total", 0)
	small.status.Store(0)
	drain(t, q)
	checkEvents(t, good, []logdata.Row{rows[0], big, rows[1]})
	checkEvents(t, small, rows[:1])
}

func TestOverflowLostOrDelayedResponse(t *testing.T) {
	for _, lost := range []bool{true, false} {
		t.Run(fmt.Sprintf("lost=%t", lost), func(t *testing.T) {
			good, small := newReceiver(t), newReceiver(t)
			gate := make(chan struct{})
			release := sync.OnceFunc(func() { close(gate) })
			var attempts atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if attempts.Add(1) == 1 {
					small.server.Config.Handler.ServeHTTP(httptest.NewRecorder(), r)
					if lost {
						panic(http.ErrAbortHandler)
					}
					<-gate
					w.WriteHeader(204)
					return
				}
				small.server.Config.Handler.ServeHTTP(w, r)
			}))
			t.Cleanup(srv.Close)
			t.Cleanup(release)
			d := optionalReplica(small, 200)
			d.URL = srv.URL
			d.RetryMin = 500 * time.Millisecond
			d.RetryMax = time.Second
			q := openQueue(t, Config{Dir: t.TempDir(), Destinations: []Destination{good.destination(), d}})
			rows := overflowRows(2)
			overflowWrite(t, q, rows[0])
			eventually(t, func() bool {
				q.mu.Lock()
				defer q.mu.Unlock()
				return len(small.read()) == 1 && (!lost || q.targets[1].retries > 0)
			})
			q.mu.Lock()
			size := q.targets[1].pendingBytes
			q.mu.Unlock()
			overflowWrite(t, q, rows[1])
			drain(t, q)
			release()
			checkEvents(t, good, rows)
			checkEvents(t, small, rows) // first was stored even though the sender could not confirm it
			checkCounter(t, q, 2, "ovagent_remote_overflow_uncertain_packets_total", 1)
			checkCounter(t, q, 2, "ovagent_remote_overflow_uncertain_rows_total", 1)
			checkCounter(t, q, 2, "ovagent_remote_overflow_uncertain_bytes_total", uint64(size))
			checkCounter(t, q, 2, "vlagent_remotewrite_rows_sent_total", 1)
			checkCounter(t, q, 2, "ovagent_remote_inflight_packets", 0)
		})
	}
}

func TestOverflowCrashAfterPublish(t *testing.T) {
	good, small := newReceiver(t), newReceiver(t)
	cfg := Config{Dir: t.TempDir(), Destinations: []Destination{good.destination(), optionalReplica(small, 200)}}
	q := openQueue(t, cfg)
	rows := overflowRows(2)
	// Lay down the two synced directories visible after a kill between
	// publication and cleanup, with no workers notified of either packet.
	for _, row := range rows {
		id := logdata.Tenant{Account: 7}
		blocks, err := q.encode(t.Context(), id, []logdata.Row{row})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = q.persist(id, blocks); err != nil {
			t.Fatal(err)
		}
	}
	stopQueue(q)
	wrong := cfg
	wrong.Destinations = slices.Clone(cfg.Destinations)
	wrong.Destinations[1].OverflowPolicy = "reject"
	if bad, err := Open(wrong); err == nil {
		stopQueue(bad)
		t.Fatal("optional spool opened as required")
	}
	wrong.Destinations = []Destination{optionalReplica(good, 200), small.destination()}
	if bad, err := Open(wrong); err == nil {
		stopQueue(bad)
		t.Fatal("required spool opened as optional")
	}
	q = openQueue(t, cfg)
	drain(t, q)
	checkEvents(t, good, rows)
	checkEvents(t, small, rows[1:])
	checkCounter(t, q, 2, "ovagent_remote_overflow_uncertain_packets_total", 1)
}

func TestOverflowParallelClaims(t *testing.T) {
	good, small := newReceiver(t), newReceiver(t)
	var attempts atomic.Int32
	gate := make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		if attempts.Add(1) <= 4 {
			<-gate
		}
		w.WriteHeader(204)
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(release)
	d := optionalReplica(small, 650)
	d.URL = srv.URL
	q := openQueue(t, Config{Dir: t.TempDir(), Queues: 4, MaxBlockBytes: 160, Destinations: []Destination{good.destination(), d}})
	rows := overflowRows(60)
	overflowWrite(t, q, rows[:4]...)
	eventually(t, func() bool { return attempts.Load() == 4 })
	// Retire all four outstanding POSTs before any reply can win.
	overflowWrite(t, q, rows[4:12]...)
	for _, row := range rows[12:] {
		overflowWrite(t, q, row)
	}
	release()
	drain(t, q)
	q.mu.Lock()
	dropped, sent, uncertain := q.targets[1].overflow.rows, q.targets[1].sentRows, q.targets[1].uncertainDrops.rows
	q.mu.Unlock()
	if dropped+sent != 60 || uncertain < 4 || uncertain > dropped {
		t.Fatal(dropped, sent, uncertain)
	}
	got := good.read()
	slices.SortFunc(got, func(a, b received) int { return strings.Compare(a.row.Fields["_msg"], b.row.Fields["_msg"]) })
	if len(got) != len(rows) {
		t.Fatal(len(got))
	}
	for i, row := range rows {
		if got[i].row.Fields["_msg"] != row.Fields["_msg"] {
			t.Fatal(i)
		}
	}
}

func TestOverflowCorruptPacketFailsClosed(t *testing.T) {
	good, small := newReceiver(t), newReceiver(t)
	small.status.Store(503)
	cfg := Config{Dir: t.TempDir(), Destinations: []Destination{good.destination(), optionalReplica(small, 200)}}
	q := openQueue(t, cfg)
	rows := overflowRows(2)
	overflowWrite(t, q, rows[0])
	eventually(t, func() bool { return small.requests.Load() > 0 })
	q.mu.Lock()
	name := q.targets[1].pending[0].name
	q.mu.Unlock()
	if err := os.WriteFile(name, []byte("bad"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := q.Write(t.Context(), logdata.Tenant{Account: 7}, rows[1:]); err == nil || q.Ready() {
		t.Fatal("corrupt packet silently evicted")
	}
	checkCounter(t, q, 2, "ovagent_remote_overflow_packets_total", 0)
	if _, err := os.Stat(name); err != nil {
		t.Fatal(err)
	}
}

func TestOverflowRejectsTrackedAndUnsafeConfigurations(t *testing.T) {
	o, cfg, _ := mirrorFixture(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) })
	cfg.Destinations[1].OverflowPolicy = "drop-oldest"
	cfg.Destinations[1].MaxDiskBytes = 200
	if q, err := o.Open(cfg, Auth{}); err == nil {
		stopQueue(q)
		t.Fatal("tracked optional destination")
	}
	a, b := cfg.Destinations[0], cfg.Destinations[1]
	a.DropInvalid = true
	for _, dests := range [][]Destination{{a, b}, {b}, {b, b}, {b, {URL: b.URL}}, {b, {URL: a.URL, UnlimitedDiskBytes: true, MaxDiskBytes: 99}}} {
		if q, err := Open(Config{Dir: t.TempDir(), Destinations: dests}); err == nil {
			stopQueue(q)
			t.Fatal("unsafe replica settings")
		}
	}
}

func TestOverflowStagingFailurePreservesPending(t *testing.T) {
	good, small := newReceiver(t), newReceiver(t)
	small.status.Store(503)
	q := openQueue(t, Config{Dir: t.TempDir(), Destinations: []Destination{good.destination(), optionalReplica(small, 200)}})
	rows := overflowRows(2)
	overflowWrite(t, q, rows[0])
	eventually(t, func() bool {
		q.mu.Lock()
		defer q.mu.Unlock()
		return len(q.targets[0].pending) == 0 && q.targets[1].retries > 0
	})
	dir := q.dir
	q.dir = filepath.Join(dir, "does-not-exist")
	err := q.Write(t.Context(), logdata.Tenant{Account: 7}, rows[1:])
	q.dir = dir
	if err == nil || q.Ready() {
		t.Fatal("missing staging error")
	}
	checkCounter(t, q, 2, "ovagent_remote_overflow_rows_total", 0)
	small.status.Store(0)
	drain(t, q)
	checkEvents(t, small, rows[:1])
	checkEvents(t, good, rows[:1])
}

func TestUnlimitedStillRejectsAtPacketLimit(t *testing.T) {
	// Use a full synthetic index to avoid creating 32,768 files. There
	// is no sender and admission must stop before touching the disk.
	d, err := newRemote(Destination{URL: "http://127.0.0.1:1", UnlimitedDiskBytes: true})
	if err != nil {
		t.Fatal(err)
	}
	defer d.close()
	if d.cfg.exceeds(1 << 40) {
		t.Fatal("byte cap is still active")
	}
	// Use an isolated producer with the normal encoder and no workers.
	encoder, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer encoder.Close()
	q := &Queue{dir: t.TempDir(), encoder: encoder, blockSize: 1024, changed: make(chan struct{}), targets: []*target{{remote: d, pending: make([]packet, maxPackets)}}}
	if q.Ready() {
		t.Fatal("full unlimited queue ready")
	}
	err = q.Write(t.Context(), logdata.Tenant{}, overflowRows(1))
	if !errors.Is(err, ErrFull) || q.refused != 1 {
		t.Fatal(err, q.refused)
	}
}
