// Package deletion owns the durable public deletion queue for one storage DB.
package deletion

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/logging"
	"github.com/louis-co/open-vlogs/internal/store"
)

const (
	maxActive      = 16
	MaxFilterBytes = 16 << 10
	retryDelay     = 5 * time.Second
)

var (
	ErrFull      = errors.New("too many active delete tasks")
	ErrInvalid   = errors.New("invalid delete task")
	ErrConflict  = errors.New("delete task ID already used")
	errStopsFull = errors.New("delete queue cancellation limit reached")
)

// ID is also the frozen Unix nanosecond cutoff for every execution attempt.
type Task struct {
	ID     int64          `json:"id"`
	Tenant logdata.Tenant `json:"tenant"`
	Filter string         `json:"filter"`
}

type Backend interface {
	Submit(context.Context, Task) error
	Active(context.Context, logdata.Tenant) ([]Task, error)
	Stop(context.Context, logdata.Tenant, int64) error
}

var _ Backend = (*Queue)(nil)

type Queue struct {
	validate func(Task) error
	execute  func(context.Context, Task) error
	cleanup  func(Task) error
	write    func(previous, data []byte) (bool, error)
	wake     chan struct{}

	mu sync.Mutex
	state
	installed []byte
	saveRetry time.Time
	saveErr   error
	removed   []Task
	done      bool
	running   Task
	exited    chan struct{}
	cancel    context.CancelFunc
}

// SetCleanup registers a resource cleanup callback before Run starts.
// It runs under the queue lock, after durable removal and after any
// executing attempt returns. It must not call back into the queue.
func (q *Queue) SetCleanup(fn func(Task) error) {
	q.cleanup = fn
}

// RequireLegacyInputs runs once during startup, before the first queue
// mutation. OVQ1 workers may already have rewritten some partitions without
// saving the original membership. Treat all such jobs as needing an existing
// snapshot. The next OVQ2 write carries every hold forward together.
func (q *Queue) RequireLegacyInputs(needs func(Task) bool) {
	if len(q.installed) < len(legacyMagic) || string(q.installed[:len(legacyMagic)]) != legacyMagic {
		return
	}
	for i, j := range q.active {
		if needs(j.Task) {
			q.active[i].Prepared = true
			logging.Warnf("legacy delete task %d lacks saved membership; inspect and stop the task before resubmitting", j.ID)
		}
	}
}

// Pending snapshots all admitted jobs for startup resource reconciliation.
func (q *Queue) Pending() []Task {
	q.mu.Lock()
	defer q.mu.Unlock()
	tasks := make([]Task, len(q.active))
	for i, j := range q.active {
		tasks[i] = j.Task
	}
	return tasks
}

// Err reports unresolved persistence errors. Check it after Run returns
// to determine whether the final journal sync succeeded.
func (q *Queue) Err() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.saveErr
}

// Prepared reports whether this exact job has durably frozen its inputs.
func (q *Queue) Prepared(t Task) (bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	i := q.index(t.ID)
	if i < 0 || q.active[i].Task != t {
		return false, ErrInvalid
	}
	if !q.active[i].Prepared {
		return false, nil
	}
	if err := q.flush(); err != nil {
		return false, err
	}
	return true, nil
}

// MarkPrepared must succeed before the first mutation using frozen inputs.
// Stop can retire the job while those inputs are being prepared.
func (q *Queue) MarkPrepared(t Task) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	i := q.index(t.ID)
	if i < 0 || q.active[i].Task != t {
		return ErrInvalid
	}
	if q.active[i].Prepared {
		return q.flush()
	}
	next := q.state
	next.active = slices.Clone(q.active)
	next.active[i].Prepared = true
	return q.commit(next, false)
}

// Open validates the entire journal without starting work. The caller owns
// one queue per DB and must wait for Run to exit before closing the DB.
func Open(db *store.DB, validate func(Task) error, execute func(context.Context, Task) error) (*Queue, error) {
	if db == nil || validate == nil || execute == nil {
		return nil, ErrInvalid
	}
	b, err := db.ReadDeleteQueue()
	if err != nil {
		return nil, err
	}
	s, err := decode(b, validate)
	if err != nil {
		return nil, err
	}
	return &Queue{
		validate: validate, execute: execute, write: db.WriteDeleteQueue,
		wake: make(chan struct{}, 1), state: s, installed: b,
	}, nil
}

func check(t Task, validate func(Task) error) error {
	if t.ID <= 0 || len(t.Filter) > MaxFilterBytes || !utf8.ValidString(t.Filter) ||
		strings.TrimSpace(t.Filter) == "" || validate(t) != nil {
		return ErrInvalid
	}
	return nil
}

func (s state) index(id int64) int {
	return slices.IndexFunc(s.active, func(j job) bool { return j.ID == id })
}

// commit publishes a mutation only once installed. Successful execution is
// irreversible, so even a pre-rename failure must leave that job retired in
// memory. Retry only the journal, never call execute again to save progress.
func (q *Queue) commit(next state, completed bool) error {
	if q.done {
		return store.ErrClosed
	}
	data := next.encode()
	installed, err := q.write(q.installed, data)
	if installed {
		q.installed = data
	} else if !completed {
		return err
	}
	if q.cleanup != nil && len(next.active) < len(q.active) {
		for _, j := range q.active {
			if next.index(j.ID) < 0 {
				q.removed = append(q.removed, j.Task)
			}
		}
	}
	q.state = next
	q.saveErr = err
	q.saveRetry = time.Time{}
	if err != nil {
		q.saveRetry = time.Now().Add(retryDelay)
		logging.Warnf("delete queue journal update failed; retrying persistence")
	} else {
		q.cleanupRemoved()
	}
	select {
	case q.wake <- struct{}{}:
	default:
	}
	return err
}

func (q *Queue) cleanupRemoved() {
	if q.saveErr != nil {
		return
	}
	q.removed = slices.DeleteFunc(q.removed, func(t Task) bool {
		if q.running.ID == t.ID {
			return false
		}
		if q.cleanup(t) != nil {
			logging.Warnf("delete task resource cleanup failed; leaving files for startup")
		}
		return true
	})
}

func (q *Queue) flush() error {
	if !q.saveRetry.IsZero() {
		return q.commit(q.state, true)
	}
	return nil
}

func (q *Queue) Submit(ctx context.Context, t Task) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := check(t, q.validate); err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if i := q.index(t.ID); i >= 0 {
		if q.active[i].Task == t {
			return q.flush()
		}
		return ErrConflict
	}
	if q.retired(t.ID) || slices.Contains(q.stops, cancellation{t.Tenant, t.ID}) {
		return ErrConflict
	}
	pending := len(q.active)
	if q.stopping() {
		pending++
	}
	if pending >= maxActive {
		return ErrFull
	}
	// Bound pending cleanups even if renames keep succeeding but syncs fail.
	if err := q.flush(); err != nil {
		return err
	}
	next := q.state
	next.active = append(slices.Clone(q.active), job{Task: t})
	return q.commit(next, false)
}

func (q *Queue) Active(ctx context.Context, tenant logdata.Tenant) ([]Task, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if q.saveErr != nil {
		return nil, q.saveErr
	}
	result := make([]Task, 0)
	for _, j := range q.active {
		if j.Tenant == tenant {
			result = append(result, j.Task)
		}
	}
	// A canceled attempt can still be publishing its final partition.
	// Keep it visible until the worker has left the storage transaction.
	if q.stopping() && q.running.Tenant == tenant {
		result = append(result, q.running)
	}
	return result, nil
}

func (q *Queue) stopping() bool {
	return q.exited != nil && q.index(q.running.ID) < 0
}

func (q *Queue) Stop(ctx context.Context, tenant logdata.Tenant, id int64) error {
	q.mu.Lock()
	err := q.stopLocked(ctx, tenant, id)
	var exited <-chan struct{}
	if err == nil && q.running.ID == id && q.running.Tenant == tenant {
		exited = q.exited
	}
	q.mu.Unlock()
	// Waiting under mu would deadlock MarkPrepared and worker teardown.
	// A repeated stop, including after an HTTP timeout, shares this barrier.
	if exited != nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-exited:
		}
	}
	return err
}

func (q *Queue) stopLocked(ctx context.Context, tenant logdata.Tenant, id int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if id <= 0 {
		return nil
	}
	i := q.index(id)
	if i < 0 {
		// A prior Stop may have installed the new state but failed to
		// sync the directory. Finish that sync before acknowledging it.
		c := cancellation{tenant, id}
		if q.retired(id) || slices.Contains(q.stops, c) {
			return q.flush()
		}
		// Never evict a successful stop to acknowledge a new one. Only
		// missing stops consume this budget, not cancellation of live jobs.
		if len(q.stops) >= maxStops {
			return errStopsFull
		}
		next := q.state
		next.stops = append(slices.Clone(q.stops), c)
		return q.commit(next, false)
	}
	if q.active[i].Tenant != tenant {
		// An admitted ID is globally unique and remains fenced on removal.
		return q.flush()
	}
	err := q.commit(q.remove(i), false)
	if q.running.ID == id && q.index(id) < 0 {
		q.cancel()
	}
	return err
}

// next returns the first eligible job or the earliest time to wake up.
// Failed jobs move to the back, so long attempts cannot starve other jobs.
func (q *Queue) next() (int, time.Time) {
	now := time.Now()
	if !q.saveRetry.IsZero() {
		if q.saveRetry.After(now) || q.flush() != nil {
			return -1, q.saveRetry
		}
	}
	var earliest time.Time
	for i, j := range q.active {
		if !j.retry.After(now) {
			return i, time.Time{}
		}
		if earliest.IsZero() || j.retry.Before(earliest) {
			earliest = j.retry
		}
	}
	return -1, earliest
}

// Run is called once. Cancellation interrupts the current attempt without
// withdrawing its durable admission. Only Stop withdraws unfinished work.
func (q *Queue) Run(ctx context.Context) {
	q.mu.Lock()
	for ctx.Err() == nil {
		i, deadline := q.next()
		if i < 0 {
			q.mu.Unlock()
			var timer <-chan time.Time
			if !deadline.IsZero() {
				timer = time.After(time.Until(deadline))
			}
			select {
			case <-ctx.Done():
			case <-q.wake:
			case <-timer:
			}
			q.mu.Lock()
			continue
		}

		t := q.active[i].Task
		attempt, cancel := context.WithCancel(ctx)
		q.running, q.cancel, q.exited = t, cancel, make(chan struct{})
		q.mu.Unlock()
		err := attempt.Err()
		if err == nil {
			err = q.execute(attempt, t)
		}
		cancel()
		q.mu.Lock()
		close(q.exited)
		q.running, q.cancel, q.exited = Task{}, nil, nil
		i = q.index(t.ID)
		if i < 0 {
			q.cleanupRemoved()
			continue // stopped during execution
		}
		if err == nil {
			_ = q.commit(q.remove(i), true)
		} else if ctx.Err() == nil {
			logging.Warnf("delete task %d failed; retrying", t.ID)
			j := q.active[i]
			j.retry = time.Now().Add(retryDelay)
			q.active = append(slices.Delete(q.active, i, i+1), j)
		}
	}
	if q.flush() != nil {
		logging.Warnf("delete queue journal is unsynced at shutdown; completed work may replay")
	}
	q.done = true
	q.mu.Unlock()
}
