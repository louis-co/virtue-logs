package deletion

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
)

var (
	tenant = logdata.Tenant{Account: 7, Project: 11}
	other  = logdata.Tenant{Account: 7, Project: 12}
	fault  = errors.New("synthetic failure")
)

func task(id int64) Task                  { return Task{ID: id, Tenant: tenant, Filter: "synthetic"} }
func accept(Task) error                   { return nil }
func succeed(context.Context, Task) error { return nil }

func ok(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func database(t *testing.T, dir string) *store.DB {
	t.Helper()
	db, err := store.Open(dir, store.Options{DisableBackground: true})
	ok(t, err)
	t.Cleanup(func() { ok(t, db.Close()) })
	return db
}

func openQueue(t *testing.T, db *store.DB, execute func(context.Context, Task) error) *Queue {
	t.Helper()
	q, err := Open(db, accept, execute)
	ok(t, err)
	return q
}

func active(t *testing.T, q *Queue, ten logdata.Tenant, want ...Task) {
	t.Helper()
	got, err := q.Active(t.Context(), ten)
	ok(t, err)
	if !slices.Equal(got, want) {
		t.Fatalf("active tasks differ (got %d, want %d)", len(got), len(want))
	}
}

// Called inside a synctest bubble. Always join the worker before closing DB.
func start(t *testing.T, q *Queue) func() {
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); q.Run(ctx) }()
	synctest.Wait()
	return func() { cancel(); <-done }
}

func TestAdmission(t *testing.T) {
	ctx := t.Context()
	db := database(t, t.TempDir())
	validator := func(v Task) error {
		if v.Filter == "invalid" {
			return fault
		}
		return nil
	}
	q, err := Open(db, validator, succeed)
	ok(t, err)
	for _, v := range []Task{task(-1), task(0), {ID: 1}, {ID: 1, Filter: " \n"}, {ID: 1, Filter: "\xff"}, {ID: 1, Filter: "invalid"}, {ID: 1, Filter: strings.Repeat("a", MaxFilterBytes+1)}} {
		if err := q.Submit(ctx, v); err != ErrInvalid {
			t.Fatalf("validation returned %v", err)
		}
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := q.Submit(canceled, task(1)); err != context.Canceled {
		t.Fatal(err)
	}
	active(t, q, tenant)
	var want []Task
	for i := range maxActive {
		v := task(int64(maxActive - i))
		v.Filter = strings.Repeat("é", MaxFilterBytes/2)
		ok(t, q.Submit(ctx, v))
		want = append(want, v)
	}
	ok(t, q.Submit(ctx, want[0]))
	if err := q.Submit(ctx, task(1)); err != ErrConflict {
		t.Fatal(err)
	}
	foreign := want[0]
	foreign.Tenant = other
	if err := q.Submit(ctx, foreign); err != ErrConflict {
		t.Fatal(err)
	}
	foreign.ID++
	if err := q.Submit(ctx, foreign); err != ErrFull {
		t.Fatal(err)
	}
	if err := q.Stop(canceled, tenant, 1); err != context.Canceled {
		t.Fatal(err)
	}
	active(t, q, tenant, want...)
	active(t, q, other)
	if _, err := Open(db, func(Task) error { return fault }, succeed); err != errJournal {
		t.Fatalf("unvalidated reload: %v", err)
	}
	active(t, openQueue(t, db, succeed), tenant, want...)
}

func TestStopShutdownAndRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		db := database(t, dir)
		ctx := t.Context()
		a, b := task(7), task(5)
		b.Tenant = other
		var calls []Task
		q := openQueue(t, db, func(attempt context.Context, v Task) error {
			calls = append(calls, v)
			<-attempt.Done()
			return attempt.Err()
		})
		ok(t, q.Submit(ctx, a))
		ok(t, q.Submit(ctx, b))
		synctest.Wait()
		if len(calls) != 0 {
			t.Fatal("work before Run")
		}
		stop := start(t, q)
		defer stop()
		ok(t, q.Stop(ctx, other, a.ID))
		ok(t, q.Stop(ctx, tenant, 42))
		synctest.Wait()
		if !slices.Equal(calls, []Task{a}) {
			t.Fatal(calls)
		}
		active(t, q, tenant, a)
		active(t, q, other, b)
		ok(t, q.Stop(ctx, tenant, a.ID))
		ok(t, q.Stop(ctx, tenant, a.ID))
		synctest.Wait()
		if !slices.Equal(calls, []Task{a, b}) {
			t.Fatal("Stop did not interrupt the first attempt")
		}
		stop()
		ok(t, db.Close())

		db = database(t, dir)
		q = openQueue(t, db, func(_ context.Context, v Task) error {
			calls = append(calls, v)
			return nil
		})
		active(t, q, tenant)
		active(t, q, other, b)
		start(t, q)()
		if !slices.Equal(calls, []Task{a, b, b}) {
			t.Fatal(calls)
		}
		ok(t, db.Close())
		q = openQueue(t, database(t, dir), succeed)
		active(t, q, other)
		for _, v := range []Task{a, b} {
			if err := q.Submit(ctx, v); err != ErrConflict {
				t.Fatalf("replay after restart: %v", err)
			}
		}
		ok(t, q.Submit(ctx, task(4))) // concurrent submitters may arrive out of order
	})
}

func TestRetryDoesNotBlockAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		var calls []Task
		var times []time.Time
		q := openQueue(t, database(t, t.TempDir()), func(_ context.Context, v Task) error {
			calls = append(calls, v)
			times = append(times, time.Now())
			if v.ID == 1 {
				return fault
			}
			return nil
		})
		ok(t, q.Submit(ctx, task(1)))
		stop := start(t, q)
		defer stop()
		ok(t, q.Submit(ctx, task(2)))
		time.Sleep(retryDelay)
		synctest.Wait()
		ok(t, q.Stop(ctx, tenant, 1))
		time.Sleep(2 * retryDelay)
		stop()
		if !slices.Equal(calls, []Task{task(1), task(2), task(1)}) {
			t.Fatal(calls)
		}
		if !times[1].Equal(times[0]) || times[2].Sub(times[0]) != retryDelay {
			t.Fatal(times)
		}
		active(t, q, tenant)
	})
}

func TestWriteFailure(t *testing.T) {
	ctx := t.Context()
	db := database(t, t.TempDir())
	q := openQueue(t, db, succeed)
	var cleaned []Task
	q.SetCleanup(func(v Task) error { cleaned = append(cleaned, v); return nil })
	write := q.write
	fail := func([]byte, []byte) (bool, error) { return false, fault }
	q.write = fail
	if err := q.Submit(ctx, task(1)); err != fault {
		t.Fatal(err)
	}
	active(t, q, tenant)
	q.write = write
	ok(t, q.Submit(ctx, task(1)))
	q.write = fail
	if err := q.Stop(ctx, tenant, 1); err != fault {
		t.Fatal(err)
	}
	active(t, q, tenant, task(1))
	active(t, openQueue(t, db, succeed), tenant, task(1))

	// An error after rename means the cancellation is already visible,
	// but its caller cannot be promised durability until a sync succeeds.
	q.write = func(prev, data []byte) (bool, error) {
		installed, err := write(prev, data)
		ok(t, err)
		return installed, fault
	}
	if err := q.Stop(ctx, tenant, 1); err != fault {
		t.Fatal(err)
	}
	if got, err := q.Active(ctx, tenant); got != nil || !errors.Is(err, fault) {
		t.Fatalf("uncertain stop returned %v, %v", got, err)
	}
	if len(cleaned) != 0 {
		t.Fatal("cleanup before durable stop")
	}
	q.write = write
	ok(t, q.Stop(ctx, tenant, 1))
	ok(t, q.Err())
	if !slices.Equal(cleaned, []Task{task(1)}) {
		t.Fatal("missing cleanup after durable stop")
	}
	active(t, q, tenant)
	ok(t, q.Submit(ctx, task(2)))
	active(t, openQueue(t, db, succeed), tenant, task(2))
}

func TestCompletionRetriesOnlyPersistence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		db := database(t, t.TempDir())
		calls, writes := 0, 0
		q := openQueue(t, db, func(context.Context, Task) error { calls++; return nil })
		var cleaned []Task
		q.SetCleanup(func(v Task) error {
			if writes != 3 {
				t.Error("cleaned before completion synced")
			}
			cleaned = append(cleaned, v)
			return nil
		})
		ok(t, q.Submit(ctx, task(1)))
		write := q.write
		q.write = func(prev, data []byte) (bool, error) {
			writes++
			if writes <= 2 {
				return false, fault
			}
			return write(prev, data)
		}
		stop := start(t, q)
		defer stop()
		if err := q.Submit(ctx, task(1)); err != ErrConflict {
			t.Fatal(err)
		}
		time.Sleep(3 * retryDelay)
		synctest.Wait()
		if calls != 1 || writes != 3 {
			t.Fatalf("calls %d writes %d", calls, writes)
		}
		active(t, q, tenant)
		stop()
		ok(t, q.Err())
		if !slices.Equal(cleaned, []Task{task(1)}) {
			t.Fatal("expected one cleanup after completion")
		}
		q = openQueue(t, db, succeed)
		active(t, q, tenant)
		if err := q.Submit(ctx, task(1)); err != ErrConflict {
			t.Fatal(err)
		}
	})
}

func TestConcurrentSubmitStop(t *testing.T) {
	ctx := t.Context()
	db := database(t, t.TempDir())
	q := openQueue(t, db, succeed)
	var wg sync.WaitGroup
	for i := range maxActive {
		v := task(int64(i + 1))
		ok(t, q.Submit(ctx, v))
	}
	for i := range 8 * maxActive {
		v := task(int64(i%maxActive + 1))
		wg.Go(func() {
			if err := q.Submit(ctx, v); err != nil && err != ErrConflict {
				t.Error(err)
			}
			if err := q.Stop(ctx, tenant, v.ID); err != nil {
				t.Error(err)
			}
			if _, err := q.Active(ctx, tenant); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	active(t, q, tenant)
	q = openQueue(t, db, succeed)
	for i := range maxActive {
		if err := q.Submit(ctx, task(int64(i+1))); err != ErrConflict {
			t.Fatal(err)
		}
	}
}

func TestStopDuringValidation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := database(t, t.TempDir())
		ctx := t.Context()
		entered, release := make(chan struct{}), make(chan struct{})
		var calls []Task
		q, err := Open(db, func(Task) error {
			close(entered)
			<-release
			return nil
		}, func(_ context.Context, v Task) error {
			calls = append(calls, v)
			return nil
		})
		ok(t, err)
		stop := start(t, q)
		defer stop()
		v := task(123)
		result := make(chan error, 1)
		go func() { result <- q.Submit(ctx, v) }()
		<-entered
		ok(t, q.Stop(ctx, tenant, v.ID))
		ok(t, q.Stop(ctx, tenant, v.ID))
		close(release)
		if err := <-result; err != ErrConflict {
			t.Errorf("stopped submission returned %v", err)
		}
		synctest.Wait()
		stop()
		if len(calls) != 0 {
			t.Error("executed stopped task")
		}
		q = openQueue(t, db, succeed)
		if err := q.Submit(ctx, v); err != ErrConflict {
			t.Fatalf("stopped submission after restart returned %v", err)
		}
		v.Tenant = other
		ok(t, q.Submit(ctx, v))
		ok(t, q.Stop(ctx, tenant, v.ID))
		active(t, q, other, v)
	})
}

func TestUnsyncedCompletionAtShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := database(t, t.TempDir())
		calls, writes := 0, 0
		q := openQueue(t, db, func(context.Context, Task) error { calls++; return nil })
		q.SetCleanup(func(Task) error { t.Error("cleaned before durable completion"); return nil })
		ok(t, q.Submit(t.Context(), task(1)))
		q.write = func([]byte, []byte) (bool, error) {
			writes++
			return false, fault
		}
		stop := start(t, q)
		if got, err := q.Active(t.Context(), tenant); got != nil || !errors.Is(err, fault) {
			t.Errorf("uncertain list returned %v, %v", got, err)
		}
		stop()
		if !errors.Is(q.Err(), fault) {
			t.Fatalf("shutdown error %v", q.Err())
		}
		if calls != 1 || writes != 2 {
			t.Fatalf("executions %d, journal attempts %d", calls, writes)
		}
		active(t, openQueue(t, db, succeed), tenant, task(1))
	})
}

func TestMissingStopSync(t *testing.T) {
	db := database(t, t.TempDir())
	ctx := t.Context()
	q := openQueue(t, db, succeed)
	write := q.write
	const future = 1<<63 - 1
	q.write = func([]byte, []byte) (bool, error) { return false, fault }
	if err := q.Stop(ctx, tenant, future); err != fault || len(q.stops) != 0 {
		t.Fatalf("failed replacement: %v", err)
	}
	q.write = func(prev, data []byte) (bool, error) {
		installed, err := write(prev, data)
		ok(t, err)
		return installed, fault
	}
	for range 2 {
		if err := q.Stop(ctx, tenant, future); err != fault {
			t.Fatalf("unsynced stop acknowledged: %v", err)
		}
	}
	if err := q.Submit(ctx, task(future)); err != ErrConflict {
		t.Fatal(err)
	}
	q.write = write
	ok(t, q.Stop(ctx, tenant, future))
	ok(t, q.Err())
	q = openQueue(t, db, succeed)
	ok(t, q.Submit(ctx, task(1)))
	v := task(future)
	v.Tenant.Account++
	ok(t, q.Submit(ctx, v))
	q = openQueue(t, db, succeed)
	active(t, q, tenant, task(1))
	active(t, q, v.Tenant, v)
}

func TestPreparedSyncAndIdentity(t *testing.T) {
	db := database(t, t.TempDir())
	q := openQueue(t, db, succeed)
	v := task(1)
	ok(t, q.Submit(t.Context(), v))
	for _, bad := range []Task{task(2), {ID: 1, Tenant: other, Filter: v.Filter}, {ID: 1, Tenant: tenant, Filter: "*"}} {
		if _, err := q.Prepared(bad); err != ErrInvalid || q.MarkPrepared(bad) != ErrInvalid {
			t.Fatal("accepted mismatched preparation")
		}
	}
	write := q.write
	q.write = func([]byte, []byte) (bool, error) { return false, fault }
	if err := q.MarkPrepared(v); err != fault {
		t.Fatal(err)
	}
	if prepared, err := q.Prepared(v); err != nil || prepared {
		t.Fatal("published preparation before rename")
	}
	q.write = func(prev, data []byte) (bool, error) {
		installed, err := write(prev, data)
		ok(t, err)
		return installed, fault
	}
	for range 2 {
		if err := q.MarkPrepared(v); err != fault {
			t.Fatalf("unsynced preparation acknowledged: %v", err)
		}
	}
	if prepared, err := q.Prepared(v); err != fault || prepared {
		t.Fatal("unsynced preparation reported as ready")
	}
	q.write = write
	ok(t, q.MarkPrepared(v))
	ok(t, q.Err())
	q = openQueue(t, db, succeed)
	if prepared, err := q.Prepared(v); err != nil || !prepared {
		t.Fatal("lost preparation on restart")
	}
}

func TestPreparedSurvivesRetryAndShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := database(t, t.TempDir())
		a, b := task(1), task(2)
		b.Tenant = other
		var q *Queue
		q = openQueue(t, db, func(ctx context.Context, v Task) error {
			if v == a {
				if err := q.MarkPrepared(a); err != nil {
					t.Error(err)
				}
				return fault
			}
			<-ctx.Done()
			return ctx.Err()
		})
		q.SetCleanup(func(Task) error { t.Error("cleaned up unfinished task"); return nil })
		ok(t, q.Submit(t.Context(), a))
		ok(t, q.Submit(t.Context(), b))
		stop := start(t, q)
		defer stop()
		// Force persistence after a moves behind b, before retry.
		ok(t, q.Stop(t.Context(), tenant, 3))
		stop()
		ok(t, q.Err())
		q = openQueue(t, db, succeed)
		pending := q.Pending()
		if !slices.Equal(pending, []Task{b, a}) {
			t.Fatal("wrong pending jobs")
		}
		pending[0] = Task{}
		for _, v := range []Task{a, b} {
			if got, err := q.Prepared(v); err != nil || got != (v == a) {
				t.Fatalf("preparation for ID %d: %v, %v", v.ID, got, err)
			}
		}
	})
}

func TestStopRacingPreparation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := database(t, t.TempDir())
		v := task(1)
		release := make(chan struct{})
		var q *Queue
		var exited bool
		q = openQueue(t, db, func(ctx context.Context, v Task) error {
			<-ctx.Done()
			<-release
			if err := q.MarkPrepared(v); err != ErrInvalid {
				t.Errorf("marked a stopped task prepared: %v", err)
			}
			exited = true
			return ctx.Err()
		})
		var cleaned []Task
		q.SetCleanup(func(v Task) error {
			if !exited {
				t.Error("cleanup raced an executing task")
			}
			cleaned = append(cleaned, v)
			return fault
		})
		ok(t, q.Submit(t.Context(), v))
		stop := start(t, q)
		// Hold the worker just before its last publication. Neither the
		// original request nor a duplicate can acknowledge a stop yet.
		ack := make(chan error, 2)
		for range 2 {
			go func() { ack <- q.Stop(t.Context(), tenant, v.ID) }()
			synctest.Wait()
			if len(ack) != 0 {
				t.Fatal("confirmed cancellation while the worker could still publish")
			}
		}
		active(t, q, tenant, v)
		ok(t, q.Stop(t.Context(), other, v.ID))
		short, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		if err := q.Stop(short, tenant, v.ID); err != context.DeadlineExceeded {
			t.Fatalf("interrupted barrier: %v", err)
		}
		close(release)
		ok(t, <-ack)
		ok(t, <-ack)
		active(t, q, tenant)
		stop()
		ok(t, q.Err())
		if !slices.Equal(cleaned, []Task{v}) {
			t.Fatal("expected one cleanup")
		}
		active(t, openQueue(t, db, succeed), tenant)
	})
}
