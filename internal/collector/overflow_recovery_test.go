package collector

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// Construct a legacy batch with no eviction metadata or worker notification.
func (q *Queue) persist(t logdata.Tenant, blocks []block) ([]packet, error) {
	return q.publish(t, blocks, nil)
}

type countingTransport struct{ calls atomic.Int32 }

func (c *countingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r.Body.Close()
	c.calls.Add(1)
	return &http.Response{StatusCode: 204, Body: http.NoBody}, nil
}

func TestOverflowSustainedRateLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := Config{Dir: t.TempDir(), Queues: 4, MaxBlockBytes: 160, Destinations: []Destination{
			{URL: "http://127.0.0.1:1"},
			{URL: "http://127.0.0.1:2", OverflowPolicy: "drop-oldest", MaxDiskBytes: 470},
		}}
		q := openQueue(t, cfg)
		required, optional := &countingTransport{}, &countingTransport{}
		q.targets[0].client.Transport = required
		q.targets[1].client.Transport = optional
		row := testRow("steady", "edge")
		blocks, err := q.encode(t.Context(), logdata.Tenant{Account: 7}, []logdata.Row{row})
		if err != nil {
			t.Fatal(err)
		}
		// Every packet costs exactly 100 ms. Replace all waiting claims
		// every 25 ms. At each deadline exactly one live worker may send.
		q.targets[1].cfg.RateLimit = int64(len(blocks[1].data)) * 10
		for i := range 12 {
			overflowWrite(t, q, row, row, row, row)
			synctest.Wait()
			if n := optional.calls.Load(); n != int32(1+i/4) {
				t.Fatalf("write %d: got %d sends", i, n)
			}
			time.Sleep(25 * time.Millisecond)
			synctest.Wait()
		}
		if required.calls.Load() != 48 || optional.calls.Load() != 4 {
			t.Fatal(required.calls.Load(), optional.calls.Load())
		}
		checkCounter(t, q, 2, "ovagent_remote_overflow_uncertain_packets_total", 0)
		if q.targets[1].overflow.packets < 40 {
			t.Fatal("fixture did not sustain overflow")
		}
		drain(t, q)
	})
}

func TestOverflowCleanupFailureAfterDelivery(t *testing.T) {
	for _, name := range []string{"victim", "marker"} {
		t.Run(name, func(t *testing.T) {
			good, small := newReceiver(t), newReceiver(t)
			// Hold the original request through eviction. Switching a
			// receiver-wide status races an already dispatched retry, which
			// can legitimately deliver even after cancellation.
			var first atomic.Bool
			gate := make(chan struct{})
			release := sync.OnceFunc(func() { close(gate) })
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if first.CompareAndSwap(false, true) {
					<-gate
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				small.server.Config.Handler.ServeHTTP(w, r)
			}))
			t.Cleanup(srv.Close)
			t.Cleanup(release)
			d := optionalReplica(small, 200)
			d.URL = srv.URL
			cfg := Config{Dir: t.TempDir(), Destinations: []Destination{good.destination(), d}}
			q := openQueue(t, cfg)
			rows := overflowRows(2)
			overflowWrite(t, q, rows[0])
			eventually(t, first.Load)
			fault := errors.New("injected unlink failure")
			q.removeOverflow = func(p packet) error {
				if strings.HasSuffix(p.name, ".evict") == (name == "marker") {
					return fault
				}
				return removePacket(p)
			}
			write := func() error { return q.Write(t.Context(), logdata.Tenant{Account: 7}, rows[1:]) }
			if !errors.Is(write(), fault) || q.Ready() || !errors.Is(write(), fault) {
				t.Fatal("cleanup fault did not stop admission")
			}
			release()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if err := q.WaitEmpty(ctx); !errors.Is(err, fault) || ctx.Err() != nil {
				t.Fatalf("drain lost cleanup error: %v", err)
			}
			if err := q.Shutdown(ctx); !errors.Is(err, fault) {
				t.Fatalf("shutdown lost cleanup error: %v", err)
			}
			checkEvents(t, good, rows)
			checkEvents(t, small, rows[1:])
			// The replacement is gone. Even a larger budget must honor
			// the published decision before starting any workers.
			cfg.Destinations[1].MaxDiskBytes = 1000
			slices.Reverse(cfg.Destinations)
			q = openQueue(t, cfg)
			drain(t, q)
			checkEvents(t, small, rows[1:])
			if files, err := filepath.Glob(filepath.Join(cfg.Dir, "batch-*")); err != nil || len(files) != 0 {
				t.Fatal(files, err)
			}
		})
	}
}

func TestOverflowPublishedCutoff(t *testing.T) {
	good, small := newReceiver(t), newReceiver(t)
	small.status.Store(503)
	cfg := Config{Dir: t.TempDir(), Destinations: []Destination{good.destination(), optionalReplica(small, 300)}}
	q := openQueue(t, cfg)
	// Control the exact compressed sizes and stop before notifying any
	// worker. Recovery checks OVA1 checksums. The offline receiver never
	// decodes these synthetic payloads.
	id := logdata.Tenant{Account: 7}
	packetOf := func(size int) block { return block{index: 1, rows: 1, data: make([]byte, size-packetHeader)} }
	old, err := q.persist(id, []block{packetOf(125)})
	if err != nil {
		t.Fatal(err)
	}
	blocks, plans := q.planBlocks([]block{packetOf(220), packetOf(150)})
	plan := &plans[1]
	plan.selectVictims(&target{remote: q.targets[1].remote, pending: old, pendingBytes: 125})
	if len(blocks) != 1 || len(plan.victims) != 1 || plan.omit.bytes != 220 {
		t.Fatal("unexpected live decision")
	}
	replacement, err := q.publish(id, blocks, plans)
	if err != nil {
		t.Fatal(err)
	}
	stopQueue(q)
	original, err := os.ReadFile(plan.marker)
	if err != nil {
		t.Fatal(err)
	}
	badCRC := slices.Clone(original)
	badCRC[len(badCRC)-2] ^= 1
	dir := filepath.Dir(plan.marker)
	for _, bad := range [][]byte{badCRC, original[:10], make([]byte, 257), evictionRecord(dir, replacement[0].name)} {
		if err := os.WriteFile(plan.marker, bad, 0600); err != nil {
			t.Fatal(err)
		}
		if opened, err := Open(cfg); err == nil {
			stopQueue(opened)
			t.Fatal("accepted malformed eviction record")
		}
		for _, p := range []packet{old[0], replacement[0]} {
			if _, _, _, err := p.load(); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := os.WriteFile(plan.marker, original, 0600); err != nil {
		t.Fatal(err)
	}
	q = openQueue(t, cfg)
	checkCounter(t, q, 2, "vlagent_remotewrite_pending_data_bytes", 150)
	checkCounter(t, q, 2, "ovagent_remote_overflow_bytes_total", 125)
	for _, name := range []string{old[0].name, plan.marker} {
		if _, err := os.Stat(name); !os.IsNotExist(err) {
			t.Fatal("cleanup incomplete", err)
		}
	}
	stopQueue(q)
	q = openQueue(t, cfg)
	checkCounter(t, q, 2, "vlagent_remotewrite_pending_data_bytes", 150)
	checkCounter(t, q, 2, "ovagent_remote_overflow_bytes_total", 0)
}

func TestOverflowLegacyRequiredBacklog(t *testing.T) {
	good, small, third := newReceiver(t), newReceiver(t), newReceiver(t)
	good.status.Store(503)
	cfg := Config{Dir: t.TempDir(), Destinations: []Destination{good.destination()}}
	rows := overflowRows(3)
	q := openQueue(t, cfg)
	overflowWrite(t, q, rows[0])
	overflowWrite(t, q, rows[1])
	stopQueue(q)
	a, b, c := good.destination(), optionalReplica(small, 200), third.destination()
	dropOptional, dropRequired := b, c
	dropOptional.DropInvalid = true
	dropRequired.DropInvalid = true
	for _, dests := range [][]Destination{{a, dropOptional}, {a, b, dropRequired}, {dropRequired, b, a}} {
		cfg.Destinations = dests
		if cfg.ValidateOverflow() == nil {
			t.Fatal("accepted mixed dropInvalid and drop-oldest")
		}
		if opened, err := Open(cfg); err == nil {
			stopQueue(opened)
			t.Fatal("opened unsafe configuration")
		}
	}
	cfg.Destinations = []Destination{a, dropRequired}
	if err := cfg.ValidateOverflow(); err != nil {
		t.Fatal("changed required-only policy", err)
	}
	cfg.Destinations = []Destination{optionalReplica(good, 1), c}
	if opened, err := Open(cfg); err == nil {
		stopQueue(opened)
		t.Fatal("reclassified required backlog")
	}
	// A well-formed cutoff must never apply to a required destination.
	files, err := filepath.Glob(filepath.Join(cfg.Dir, "batch-*", "*.zst"))
	if err != nil || len(files) != 2 {
		t.Fatal(files, err)
	}
	dir := filepath.Dir(files[1])
	marker := filepath.Join(dir, q.targets[0].spoolID()+".evict")
	if err := writeSync(marker, evictionRecord(dir, files[0])); err != nil {
		t.Fatal(err)
	}
	cfg.Destinations = []Destination{b, a}
	if opened, err := Open(cfg); err == nil {
		stopQueue(opened)
		t.Fatal("accepted required eviction record")
	}
	if err := os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	good.status.Store(0)
	q = openQueue(t, cfg)
	drain(t, q)
	overflowWrite(t, q, rows[2])
	drain(t, q)
	checkEvents(t, good, rows)
	checkEvents(t, small, rows[2:])
}

func TestOverflowPartialCleanupPreservesNewerSibling(t *testing.T) {
	good, small := newReceiver(t), newReceiver(t)
	good.status.Store(503)
	small.status.Store(503)
	cfg := Config{Dir: t.TempDir(), MaxBlockBytes: 160, Destinations: []Destination{good.destination(), optionalReplica(small, 470)}}
	q := openQueue(t, cfg)
	rows := overflowRows(5)
	overflowWrite(t, q, rows[:3]...)
	fault := errors.New("second unlink failed")
	removed := 0
	q.removeOverflow = func(p packet) error {
		if removed == 1 {
			return fault
		}
		removed++
		return removePacket(p)
	}
	if err := q.Write(t.Context(), logdata.Tenant{Account: 7}, rows[3:]); !errors.Is(err, fault) {
		t.Fatal(err)
	}
	if err := stopQueue(q); !errors.Is(err, fault) || !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	good.status.Store(0)
	small.status.Store(0)
	cfg.Destinations[1].MaxDiskBytes = 1000
	q = openQueue(t, cfg)
	drain(t, q)
	checkEvents(t, good, rows)
	checkEvents(t, small, rows[2:])
	checkCounter(t, q, 2, "ovagent_remote_overflow_uncertain_packets_total", 1)
}

func TestOverflowLowerBudgetSkipsIndividuallyOversizedPackets(t *testing.T) {
	for _, tc := range []struct {
		name  string
		sizes []int
		limit int64
		keep  []int
	}{
		{"newest_too_big", []int{138, 198}, 138, []int{0}},
		{"oversized_gaps", []int{300, 125, 400, 138, 198, 400}, 336, []int{3, 4}},
		{"skips_without_holes", []int{125, 500, 220, 500, 150}, 300, []int{4}},
		{"all_oversized", []int{400, 500}, 100, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			good, small := newReceiver(t), newReceiver(t)
			small.status.Store(503)
			cfg := Config{Dir: t.TempDir(), Destinations: []Destination{good.destination(), optionalReplica(small, 4096)}}
			q := openQueue(t, cfg)
			var files []packet
			for _, size := range tc.sizes {
				b := block{index: 1, rows: 1, data: make([]byte, size-packetHeader)}
				batch, err := q.persist(logdata.Tenant{Account: 7}, []block{b})
				if err != nil {
					t.Fatal(err)
				}
				files = append(files, batch...)
			}
			if err := stopQueue(q); err != nil {
				t.Fatal(err)
			}
			cfg.Destinations[1].MaxDiskBytes = tc.limit
			for pass := range 2 {
				q = openQueue(t, cfg)
				q.mu.Lock()
				pending := slices.Clone(q.targets[1].pending)
				dropped := q.targets[1].overflow.packets
				q.mu.Unlock()
				if len(pending) != len(tc.keep) || pass == 0 && dropped != uint64(len(files)-len(pending)) || pass == 1 && dropped != 0 {
					t.Fatalf("pass %d retained %d dropped %d", pass, len(pending), dropped)
				}
				for i, index := range tc.keep {
					if pending[i].name != files[index].name {
						t.Fatalf("wrong packet at %d", i)
					}
				}
				stopQueue(q)
			}
		})
	}
}

// Model the instant after unlinking the cutoff but before syncing the
// batch. No later publication may succeed while that unlink can roll back.
func TestOverflowRecoverySyncsLatestUnmarkedBatch(t *testing.T) {
	good, small := newReceiver(t), newReceiver(t)
	cfg := Config{Dir: t.TempDir(), Destinations: []Destination{good.destination(), optionalReplica(small, 300)}}
	q := openQueue(t, cfg)
	id := logdata.Tenant{Account: 7}
	blocks := []block{{index: 1, rows: 1, data: make([]byte, 100)}}
	first, err := q.persist(id, blocks)
	if err != nil {
		t.Fatal(err)
	}
	last, err := q.persist(id, blocks)
	if err != nil {
		t.Fatal(err)
	}
	if err = stopQueue(q); err != nil {
		t.Fatal(err)
	}
	latest := filepath.Dir(last[0].name)
	marker := filepath.Join(latest, q.targets[1].spoolID()+".evict")
	if err = writeSync(marker, evictionRecord(latest, first[0].name)); err != nil {
		t.Fatal(err)
	}
	if err = syncDir(latest); err != nil {
		t.Fatal(err)
	}
	if err = removePacket(first[0]); err != nil {
		t.Fatal(err)
	}
	if err = os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	fault := errors.New("interrupted recovery sync")
	for _, fail := range []string{latest, cfg.Dir, ""} {
		next := &Queue{dir: cfg.Dir, targets: []*target{{remote: q.targets[0].remote}, {remote: q.targets[1].remote}}}
		var synced []string
		err := next.recover(func(dir string) error {
			synced = append(synced, dir)
			if dir == fail {
				return fault
			}
			return syncDir(dir)
		})
		if fail != "" {
			if !errors.Is(err, fault) {
				t.Fatalf("continued after failing sync at %s: %v", fail, err)
			}
			continue
		}
		if err != nil || !slices.Equal(synced, []string{latest, cfg.Dir}) || len(next.targets[1].pending) != 1 {
			t.Fatalf("syncs %v, err %v", synced, err)
		}
	}
}
