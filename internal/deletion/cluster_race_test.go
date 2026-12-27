package deletion_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/cluster"
	"github.com/louis-co/open-vlogs/internal/deletion"
	"github.com/louis-co/open-vlogs/internal/store"
)

// A frontend can list and stop a job while one shard is still validating
// the original submission. Exercise the actual fanout, including its error.
func TestStopBeforeSecondShardAdmission(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	v := deletion.Task{ID: 123, Filter: "synthetic"}
	entered, release := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	admitted := make(chan struct{})
	queues := make([]*deletion.Queue, 2)
	cfg := cluster.Config{Timeout: 10 * time.Second, MaxConcurrent: 4}
	for i := range queues {
		db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := db.Close(); err != nil {
				t.Error(err)
			}
		})
		q, err := deletion.Open(db, func(deletion.Task) error {
			if i == 1 {
				close(entered)
				<-release
			}
			return nil
		}, func(ctx context.Context, _ deletion.Task) error {
			if i == 1 {
				t.Error("delayed submission executed after stop")
				return nil
			}
			close(admitted)
			<-ctx.Done()
			return ctx.Err()
		})
		if err != nil {
			t.Fatal(err)
		}
		queues[i] = q
		mux := http.NewServeMux()
		(&cluster.Server{Deletes: q}).Register(mux)
		srv := httptest.NewServer(mux)
		t.Cleanup(srv.Close)
		cfg.Nodes = append(cfg.Nodes, srv.URL)
	}
	client, err := cluster.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var wg sync.WaitGroup
	for _, q := range queues {
		wg.Go(func() { q.Run(ctx) })
	}
	defer func() { resume(); cancel(); wg.Wait() }()
	result := make(chan error, 1)
	wg.Go(func() { result <- client.Submit(ctx, v) })
	for _, ready := range []chan struct{}{entered, admitted} {
		select {
		case <-ready:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if got, err := client.Active(ctx, v.Tenant); err != nil || !slices.Equal(got, []deletion.Task{v}) {
		t.Fatalf("partial admission: %v, %v", got, err)
	}
	if err := client.Stop(ctx, v.Tenant, v.ID); err != nil {
		t.Fatal(err)
	}
	resume()
	if err := <-result; err == nil {
		t.Fatal("stopped submission acknowledged")
	}
	if got, err := client.Active(ctx, v.Tenant); err != nil || len(got) != 0 {
		t.Fatalf("after stop: %v, %v", got, err)
	}
}
