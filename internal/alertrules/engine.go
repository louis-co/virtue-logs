package alertrules

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Engine serializes evaluations and configuration changes. Status reads use
// immutable snapshots and do not wait for the query or either network sink.
type Engine struct {
	cfg             Config
	op              sync.Mutex
	groups          []*group
	lastReload      time.Time
	lastReloadError string
	published       atomic.Pointer[Status]

	wake   chan struct{}
	life   sync.Mutex
	cancel context.CancelFunc
	closed bool
	done   sync.WaitGroup
}

func New(cfg Config) (*Engine, error) {
	if err := cfg.init(); err != nil {
		return nil, err
	}
	e := &Engine{cfg: cfg, wake: make(chan struct{}, 1)}
	if err := e.Reload(); err != nil {
		return nil, err
	}
	return e, nil
}

func (e *Engine) publish() {
	s := &Status{LastReload: e.lastReload, LastReloadError: e.lastReloadError}
	for _, g := range e.groups {
		item := GroupStatus{ID: g.id(), Name: g.name, File: g.file, Type: "vlogs", Tenant: g.tenant.String(), Interval: g.interval.Seconds(), Lookback: g.lookback.Seconds(), EvalDelay: g.delay.Seconds()}
		for _, r := range g.rules {
			item.Rules = append(item.Rules, r.status)
		}
		s.Groups = append(s.Groups, item)
	}
	e.published.Store(s)
}

// Snapshot returns a detached copy suitable for callers that modify labels.
func (e *Engine) Snapshot() Status {
	s := *e.published.Load()
	s.Groups = slices.Clone(s.Groups)
	for i := range s.Groups {
		g := &s.Groups[i]
		g.Rules = slices.Clone(g.Rules)
		for j := range g.Rules {
			r := &g.Rules[j]
			r.Labels = maps.Clone(r.Labels)
			r.Annotations = maps.Clone(r.Annotations)
			r.Alerts = slices.Clone(r.Alerts)
			r.Samples = slices.Clone(r.Samples)
			for k := range r.Alerts {
				a := &r.Alerts[k]
				a.Labels = maps.Clone(a.Labels)
				a.Annotations = maps.Clone(a.Annotations)
			}
			for k := range r.Samples {
				r.Samples[k].Labels = maps.Clone(r.Samples[k].Labels)
			}
		}
	}
	return s
}

// Reload installs all configured files as a unit. A failed reload leaves
// evaluations and notification timers running against the previous snapshot.
func (e *Engine) Reload() error {
	e.op.Lock()
	defer e.op.Unlock()
	groups, err := e.cfg.load()
	if err != nil {
		e.lastReloadError = err.Error()
		e.publish()
		return err
	}
	current := map[string]*rule{}
	for _, g := range e.groups {
		for _, r := range g.rules {
			current[r.identity] = r
		}
	}
	for _, g := range groups {
		var next time.Time
		changed := false
		for _, r := range g.rules {
			r.status.ID = id(r.identity)
			r.status.Samples = []Sample{}
			r.status.Alerts = []Alert{}
			if prev := current[r.identity]; prev != nil {
				r.instances = prev.instances
				annotations := r.status.Annotations
				r.status = prev.status
				r.status.Annotations = annotations
			} else {
				changed = true
			}
		}
		if !changed {
			for _, old := range e.groups {
				if old.name == g.name && old.tenant == g.tenant {
					next = old.next
					break
				}
			}
		}
		g.next = next
	}
	e.groups = groups
	e.lastReload = time.Now().UTC()
	e.lastReloadError = ""
	e.publish()
	select {
	case e.wake <- struct{}{}:
	default:
	}
	return nil
}

// Evaluate all groups once at the supplied wall clock, applying eval_delay.
// Explicit calls skip schedule alignment, useful for replaying a test window.
func (e *Engine) Evaluate(ctx context.Context, now time.Time) error {
	_, err := e.evaluate(ctx, now.UTC(), false)
	return err
}

func (g *group) boundary(t time.Time) time.Time {
	delta := (time.Duration(t.UnixNano())%g.interval - g.offset) % g.interval
	if delta < 0 {
		delta += g.interval
	}
	return t.Add(-delta)
}

func (e *Engine) evaluate(ctx context.Context, now time.Time, scheduled bool) (time.Time, error) {
	e.op.Lock()
	defer e.op.Unlock()
	var errs []error
	var next time.Time
	for _, g := range e.groups {
		if !scheduled || !g.next.After(now) {
			at := now
			if scheduled && g.align {
				at = g.boundary(now)
			}
			for _, r := range g.rules {
				if ctx.Err() != nil {
					e.publish()
					return time.Time{}, ctx.Err()
				}
				if err := r.evaluate(ctx, e.cfg, g, at.Add(-g.delay)); err != nil {
					errs = append(errs, err)
				}
			}
			if scheduled {
				finished := time.Now().UTC()
				if g.align {
					g.next = g.boundary(finished).Add(g.interval)
				} else {
					g.next = now.Add(g.interval)
					if !g.next.After(finished) {
						g.next = finished.Add(g.interval)
					}
				}
			}
			e.publish()
		}
		if next.IsZero() || g.next.Before(next) {
			next = g.next
		}
	}
	return next, errors.Join(errs...)
}

// Start runs one scheduler until the context is cancelled or Close is called.
// Missed intervals are skipped instead of queueing overlapping evaluations.
func (e *Engine) Start(parent context.Context) {
	e.life.Lock()
	defer e.life.Unlock()
	if e.cancel != nil || e.closed {
		return
	}
	ctx, cancel := context.WithCancel(parent)
	e.cancel = cancel
	e.done.Go(func() {
		for ctx.Err() == nil {
			next, _ := e.evaluate(ctx, time.Now().UTC(), true)
			timer := time.NewTimer(time.Until(next))
			select {
			case <-ctx.Done():
			case <-e.wake:
			case <-timer.C:
			}
			timer.Stop()
		}
	})
}

// Close cancels any scheduled evaluation and waits for the scheduler.
func (e *Engine) Close() error {
	e.life.Lock()
	e.closed = true
	if e.cancel != nil {
		e.cancel()
	}
	e.life.Unlock()
	e.done.Wait()
	return nil
}
