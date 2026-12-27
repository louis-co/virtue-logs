package collector

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

func TestFlushKeepsTenantBoundariesAndDurability(t *testing.T) {
	for _, format := range []string{"native", "jsonline"} {
		t.Run(format, func(t *testing.T) {
			var mu sync.Mutex
			var got []received
			s := ingest.Server{Write: func(_ context.Context, id logdata.Tenant, rows []logdata.Row) error {
				mu.Lock()
				defer mu.Unlock()
				for _, r := range rows {
					got = append(got, received{id, r})
				}
				return nil
			}}
			mux := http.NewServeMux()
			s.RegisterJSON(mux)
			s.RegisterNative(mux)
			var calls atomic.Int32
			dst := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1) == 1 {
					w.WriteHeader(503)
					return
				}
				mux.ServeHTTP(w, r)
			}))
			t.Cleanup(dst.Close)
			dir := t.TempDir()
			cfg := Config{Dir: dir, FlushInterval: time.Minute, Destinations: []Destination{{URL: dst.URL, Format: format, RetryMin: time.Millisecond}}}
			q := openQueue(t, cfg)
			for i := range 8 {
				if err := q.Write(t.Context(), logdata.Tenant{Account: 1}, []logdata.Row{testRow(fmt.Sprintf("left %d", i), "a")}); err != nil {
					t.Fatal(err)
				}
			}
			files, err := filepath.Glob(filepath.Join(dir, "batch-*", "*.zst"))
			if err != nil || len(files) != 8 || calls.Load() != 0 {
				t.Fatal("partial flush before known durable state", err, len(files), calls.Load())
			}
			for i := range 4 {
				if err := q.Write(t.Context(), logdata.Tenant{Account: 2}, []logdata.Row{testRow(fmt.Sprintf("right %d", i), "b")}); err != nil {
					t.Fatal(err)
				}
			}
			eventually(t, func() bool {
				q.mu.Lock()
				defer q.mu.Unlock()
				return calls.Load() == 2 && len(q.targets[0].pending) == 4
			})
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			if err := q.Shutdown(ctx); err != nil {
				t.Fatal("shutdown did not force flush", err)
			}
			mu.Lock()
			defer mu.Unlock()
			if calls.Load() != 3 || len(got) != 12 {
				t.Fatal(calls.Load(), len(got))
			}
			for i, v := range got {
				side, account, index := "left", uint32(1), i
				if i >= 8 {
					side, account, index = "right", 2, i-8
				}
				if v.tenant.Account != account || v.row.Fields["_msg"] != fmt.Sprintf("%s %d", side, index) {
					t.Error(i, v)
				}
			}
		})
	}
}

func TestTimedFlushAndRecovery(t *testing.T) {
	r := newReceiver(t)
	cfg := Config{Dir: t.TempDir(), FlushInterval: 30 * time.Millisecond, Destinations: []Destination{r.destination()}}
	q := openQueue(t, cfg)
	if err := q.Write(t.Context(), logdata.Tenant{}, []logdata.Row{testRow("timer", "api")}); err != nil {
		t.Fatal(err)
	}
	drain(t, q)
	if len(r.read()) != 1 {
		t.Fatal("timer did not flush")
	}
	if err := stopQueue(q); err != nil {
		t.Fatal(err)
	}
	cfg.FlushInterval = time.Minute
	q = openQueue(t, cfg)
	r.status.Store(503)
	for i := range 3 {
		if err := q.Write(t.Context(), logdata.Tenant{}, []logdata.Row{testRow(fmt.Sprint(i), "api")}); err != nil {
			t.Fatal(err)
		}
	}
	if err := stopQueue(q); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	r.status.Store(0)
	q = openQueue(t, cfg)
	drain(t, q)
	if len(r.read()) != 4 {
		t.Fatal("missing recovered rows", len(r.read()))
	}
}

func TestFlushSizeAndParallelism(t *testing.T) {
	r := newReceiver(t)
	row, err := wireRecord(logdata.Tenant{}, testRow("entry-00", "a"), "jsonline")
	if err != nil {
		t.Fatal(err)
	}
	q := openQueue(t, Config{Dir: t.TempDir(), FlushInterval: time.Minute, MaxBlockBytes: 2 * len(row), Queues: 3, Destinations: []Destination{r.destination()}})
	for i := range 60 {
		if err := q.Write(t.Context(), logdata.Tenant{}, []logdata.Row{testRow(fmt.Sprintf("entry-%02d", i), "a")}); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	if err := q.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if got := len(r.read()); got != 60 {
		t.Fatal(got)
	}
	if r.requests.Load() != 30 {
		t.Fatal("expected two rows per block", r.requests.Load())
	}
}
