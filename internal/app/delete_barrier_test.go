package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/deletion"
	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/store"
)

// With one flushed part and no background maintenance, a second finished
// part exists only between finish and retirement. Pause after sampling the
// final Err in DB.rewrite, just before setManifest. This models preemption
// after a successful check. Every subsequent check sees the real cancellation.
type deletePublishContext struct {
	context.Context
	dir   string
	pause func()
	t     *testing.T
}

func (c deletePublishContext) Err() error {
	err := c.Context.Err()
	if err == nil {
		files, readErr := os.ReadDir(c.dir)
		if readErr != nil {
			c.t.Errorf("inspect replacement: %v", readErr)
			return err
		}
		parts := 0
		for _, f := range files {
			if strings.HasPrefix(f.Name(), "part-") && strings.HasSuffix(f.Name(), ".ovl") {
				parts++
			}
		}
		if parts == 2 {
			c.pause()
		}
	}
	return err
}

// Use the public routes with a real queue and a test-controlled executor.
// New normally starts the worker immediately, before we can wrap the match.
func deleteBarrierApp(t *testing.T, root string, execute func(context.Context, deletion.Task, *store.DB, *deletion.Queue) error) (*App, func()) {
	t.Helper()
	db, err := store.Open(root, store.Options{DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	var a *App
	if execute == nil {
		a, err = New(Config{DB: db, EnableDelete: true})
		if err != nil {
			t.Fatal(err)
		}
	} else {
		var q *deletion.Queue
		q, err = deletion.Open(db, validateDelete, func(ctx context.Context, job deletion.Task) error {
			return execute(ctx, job, db, q)
		})
		if err != nil {
			t.Fatal(err)
		}
		a = &App{cfg: Config{DB: db, EnableDelete: true}, mux: http.NewServeMux(), deletes: q}
		a.handler, err = a.httpHandler()
		if err != nil {
			t.Fatal(err)
		}
		a.adminRoutes()
		(&ingest.Server{Write: db.Write}).RegisterJSON(a.mux)
		(&search.Server{Source: db}).Register(a.mux)
		a.ctx, a.cancel = context.WithCancel(t.Context())
		a.wg.Go(func() { q.Run(a.ctx) })
	}
	stop := sync.OnceFunc(func() {
		if err := a.Close(); err != nil {
			t.Error(err)
		}
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(stop)
	return a, stop
}

func TestPublicDeleteStopBarrier(t *testing.T) {
	for _, phase := range []string{"match", "publication"} {
		t.Run(phase, func(t *testing.T) {
			root := t.TempDir()
			tenant := logdata.Tenant{Account: 7, Project: 9}
			middle := time.Now().UTC().Truncate(24 * time.Hour).Add(-48 * time.Hour)
			paused := make(chan context.Context, 1)
			release := make(chan struct{})
			resume := sync.OnceFunc(func() { close(release) })
			const timeout = 5 * time.Second
			exited := make(chan error, 1)
			a, closeApp := deleteBarrierApp(t, root, func(ctx context.Context, job deletion.Task, db *store.DB, q *deletion.Queue) (err error) {
				defer func() { exited <- err }()
				pause := sync.OnceFunc(func() {
					paused <- ctx
					<-release
				})
				if phase == "publication" {
					dir := filepath.Join(root, "partitions", middle.Format("20060102"))
					return executeDelete(deletePublishContext{ctx, dir, pause, t}, db, q, job)
				}
				match, err := search.CompileDelete(ctx, db, job.Tenant, job.Filter, time.Unix(0, job.ID))
				if err != nil {
					return err
				}
				_, err = db.Delete(ctx, job.Tenant, func(r logdata.Row) bool {
					hit := match(r)
					if hit && r.Time == middle.UnixNano() {
						pause()
					}
					return hit
				})
				return err
			})
			defer resume()

			// The first day has committed, the middle day is being replaced
			// and the last day must never be touched by this task.
			insert := func(stamp time.Time, msg, action string) {
				body := fmt.Sprintf(`{"_time":%q,"_msg":%q,"kind":"target","action":%q}`, stamp.Format(time.RFC3339Nano), msg, action)
				request{path: lineURL, tenant: tenant, method: "POST", body: body}.call(t, a, 200)
			}
			insert(middle.Add(-24*time.Hour), "first", "erase")
			insert(middle, "middle", "erase")
			insert(middle.Add(time.Second), "keep", "keep")
			insert(middle.Add(24*time.Hour), "last", "erase")
			if err := a.cfg.DB.Flush(); err != nil {
				t.Fatal(err)
			}
			checkCutoffRows(t, a, tenant, "first", "middle", "keep", "last")
			const filter = "action:=erase"
			id := strconv.FormatInt(submitFor(t, a, tenant, filter), 10)
			var worker context.Context
			select {
			case worker = <-paused:
			case got := <-exited:
				t.Fatalf("delete exited before %s pause: %+v", phase, got)
			case <-time.After(timeout):
				t.Fatalf("delete did not reach %s", phase)
			}
			checkActive := func() {
				t.Helper()
				if got := activeFor(t, a, tenant); len(got) != 1 || got[0].ID != id || got[0].Filter != filter {
					t.Fatalf("expected active task %s, got %+v", id, got)
				}
			}
			checkActive()
			checkCutoffRows(t, a, tenant, "middle", "keep", "last")

			stopPath := "/delete/stop_task?task_id=" + id
			stop := func(ctx context.Context) *httptest.ResponseRecorder {
				r := httptest.NewRequestWithContext(ctx, "POST", stopPath, nil)
				tenant.SetHeaders(r.Header)
				w := httptest.NewRecorder()
				a.ServeHTTP(w, r)
				return w
			}
			ack := make(chan *httptest.ResponseRecorder, 1)
			ctx, cancel := context.WithTimeout(t.Context(), timeout)
			defer cancel()
			go func() { ack <- stop(ctx) }()
			select {
			case <-worker.Done():
			case w := <-ack:
				t.Fatalf("stop returned before worker cancellation: %d %s", w.Code, w.Body)
			case <-ctx.Done():
				t.Fatal("stop did not cancel the running storage transaction")
			}
			// A duplicate cannot bypass the barrier, even though the queue
			// has already persisted removal. Expiry must not report success.
			short, expire := context.WithTimeout(t.Context(), 20*time.Millisecond)
			defer expire()
			duplicate := make(chan *httptest.ResponseRecorder, 1)
			go func() { duplicate <- stop(short) }()
			select {
			case w := <-duplicate:
				if w.Code != http.StatusServiceUnavailable || short.Err() != context.DeadlineExceeded {
					t.Fatalf("duplicate stop while paused: %d %s, context %v", w.Code, w.Body, short.Err())
				}
			case w := <-ack:
				t.Fatalf("stop returned during duplicate request: %d %s", w.Code, w.Body)
			case <-ctx.Done():
				t.Fatal("duplicate stop did not honor its deadline")
			}
			checkActive()
			checkCutoffRows(t, a, tenant, "middle", "keep", "last")
			select {
			case w := <-ack:
				t.Fatalf("stop returned while DB.Delete was paused: %d %s", w.Code, w.Body)
			default:
			}
			resume()
			checkAck := func(w *httptest.ResponseRecorder) {
				t.Helper()
				var reply struct{ Status string }
				if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &reply) != nil || reply.Status != "ok" {
					t.Fatalf("stop failed: %d %s", w.Code, w.Body)
				}
			}
			select {
			case w := <-ack:
				checkAck(w)
			case <-ctx.Done():
				t.Fatal("stop did not finish after release")
			}
			want := []string{"middle", "keep", "last"}
			if phase == "publication" {
				want = want[1:]
			}
			select {
			case err := <-exited:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("delete returned %v, want canceled", err)
				}
			default:
				t.Fatal("acknowledged stop before DB.Delete returned")
			}
			checkStopped := func() {
				t.Helper()
				if got := activeFor(t, a, tenant); len(got) != 0 {
					t.Fatalf("stopped task still listed: %+v", got)
				}
				checkCutoffRows(t, a, tenant, want...)
			}
			checkStopped()
			insert(middle.Add(-time.Second), "backfill", "erase")
			want = append([]string{"backfill"}, want...)
			checkStopped()
			closeApp()
			a, _ = deleteBarrierApp(t, root, nil)
			checkStopped()
			checkAck(stop(t.Context()))
			checkStopped()
		})
	}
}
