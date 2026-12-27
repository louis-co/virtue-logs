package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"sync"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/store"
)

// Start all scans concurrently, but do not publish any rows until every
// configured node has responded or failed. This permits a real HTTP 502 on
// startup failures even when the public response will be streamed.
func (c *Client) streams(ctx context.Context, method string, t logdata.Tenant, o store.ScanOptions, reduce *search.CountRequest) ([]*stream, error) {
	inputs := make([]*stream, len(c.nodes))
	errs := make([]error, len(c.nodes))
	var wg sync.WaitGroup
	for i, n := range c.nodes {
		wg.Go(func() { inputs[i], errs[i] = c.open(ctx, n, method, request{Tenant: t, Scan: o, Reduce: reduce}, nil) })
	}
	wg.Wait()
	connected := inputs[:0]
	var first error
	for i, s := range inputs {
		if s != nil {
			connected = append(connected, s)
		} else if first == nil {
			first = errs[i]
		}
	}
	if ctx.Err() != nil || len(connected) == 0 || first != nil && !o.AllowPartial {
		for _, s := range connected {
			s.close(nil)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if first != nil {
			return nil, first
		}
		return nil, unavailable()
	}
	if first != nil && o.Stats != nil {
		o.Stats.Partial = true
	}
	return connected, nil
}

type packet struct {
	rows     []logdata.Row
	counts   []ql.CountGroup
	found    int64
	stats    store.ScanStats
	err      error
	finished bool
}

func (s *stream) conflictingDurability() bool {
	return s.response != nil && len(s.response.Trailer.Values(search.DurabilityHeader)) > 0 && search.DurableRead(s.ctx)
}

// Consume one node's response serially so even a slow caller has bounded
// buffering. The callback hands owned batches to the coordinator.
func (s *stream) read(tailing bool, fn func(packet) error) (store.ScanStats, error) {
	if s.reduce != nil {
		return s.readCounts(fn)
	}
	var out completion
	for {
		kind, data, err := readFrame(s.rd)
		if err != nil {
			return out.Stats, unavailable()
		}
		switch kind {
		case msgRows:
			rows, err := decodeRows(data)
			if err != nil {
				return out.Stats, unavailable()
			}
			s.node.read.Add(uint64(len(rows)))
			if err = fn(packet{rows: rows}); err != nil {
				return out.Stats, err
			}
		case msgLive, msgEnd:
			if json.Unmarshal(data, &out) != nil || out.Error != "" || tailing != (kind == msgLive) {
				return out.Stats, unavailable()
			}
			if !tailing {
				if _, err = s.rd.ReadByte(); err != io.EOF || s.conflictingDurability() {
					return out.Stats, unavailable()
				}
			}
			return out.Stats, nil
		default:
			return out.Stats, unavailable()
		}
	}
}

func (c *Client) Scan(ctx context.Context, t logdata.Tenant, o store.ScanOptions, visit func([]logdata.Row) error) error {
	return c.scan(ctx, t, o, nil, visit, nil, nil)
}

// ScanCounts shares the ordinary scan's fanout, startup barrier, slot
// accounting and partial response policy. A mixed tree can deliver both
// inputs, but any single peer sends exactly one representation.
func (c *Client) ScanCounts(ctx context.Context, t logdata.Tenant, o store.ScanOptions, q search.CountRequest, visit func([]logdata.Row) error, merge func([]ql.CountGroup) error) (int64, error) {
	var found int64
	err := c.scan(ctx, t, o, &q, visit, merge, &found)
	return found, err
}

func (c *Client) scan(ctx context.Context, t logdata.Tenant, o store.ScanOptions, reduce *search.CountRequest, visit func([]logdata.Row) error, merge func([]ql.CountGroup) error, found *int64) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if search.DurableRead(ctx) {
		o.AllowPartial = false
	}
	inputs, err := c.streams(ctx, "select/scan", t, o, reduce)
	if err != nil {
		return err
	}
	packets := make(chan packet)
	send := func(p packet) error {
		select {
		case packets <- p:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	for _, s := range inputs {
		wg.Go(func() {
			stats, err := s.read(false, send)
			s.close(err)
			_ = send(packet{finished: true, stats: stats, err: err, found: s.found})
		})
	}
	successes := 0
	for remaining := len(inputs); remaining > 0; {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case p := <-packets:
			if !p.finished {
				if p.counts != nil {
					if err := merge(p.counts); err != nil {
						return err
					}
				} else if err := visit(p.rows); err != nil {
					return err
				}
				continue
			}
			remaining--
			if p.stats.Partial && !o.AllowPartial {
				return unavailable()
			}
			if p.err != nil {
				if !o.AllowPartial {
					return p.err
				}
				p.stats.Partial = true
			} else {
				successes++
				if found != nil {
					if p.found < 0 || *found+p.found < 0 {
						return unavailable()
					}
					*found += p.found
				}
			}
			if o.Stats != nil {
				o.Stats.Add(p.stats)
			}
		}
	}
	if successes == 0 {
		return unavailable()
	}
	return nil
}

type subscription struct {
	client  *Client
	tenant  logdata.Tenant
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	once    sync.Once
	updates chan []logdata.Row
	mu      sync.Mutex
	err     error
}

func (c *Client) Subscribe(ctx context.Context, t logdata.Tenant) (store.Subscription, error) {
	if c.victoriaInsert {
		return nil, errVictoriaInsertOnly
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	return &subscription{client: c, tenant: t, ctx: ctx, cancel: cancel, updates: make(chan []logdata.Row, 16)}, nil
}
func (sub *subscription) History(ctx context.Context, o store.ScanOptions, visit func([]logdata.Row) error) error {
	err := errors.New("history already requested")
	sub.once.Do(func() { err = sub.history(ctx, o, visit) })
	return err
}
func (sub *subscription) history(ctx context.Context, o store.ScanOptions, visit func([]logdata.Row) error) error {
	inputs, err := sub.client.streams(sub.ctx, "select/tail", sub.tenant, o, nil)
	if err != nil {
		return err
	}
	history := make(chan packet)
	send := func(p packet) error {
		select {
		case history <- p:
			return nil
		case <-sub.ctx.Done():
			return sub.ctx.Err()
		}
	}
	var readers sync.WaitGroup
	for _, s := range inputs {
		readers.Go(func() {
			stats, err := s.read(true, send)
			if err != nil {
				s.close(err)
				_ = send(packet{err: err})
				return
			}
			if send(packet{finished: true, stats: stats}) != nil {
				s.close(nil)
				return
			}
			err = sub.receive(s)
			s.close(err)
			// Dropping a live source creates an unknowable gap. Force the
			// caller to reconnect instead of silently showing a healthy tail.
			if sub.ctx.Err() == nil {
				sub.mu.Lock()
				if sub.err == nil {
					sub.err = err
				}
				sub.mu.Unlock()
				sub.cancel()
			}
		})
	}
	sub.wg.Go(func() { readers.Wait(); close(sub.updates) })
	for remaining := len(inputs); remaining > 0; {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-sub.ctx.Done():
			if e := sub.Err(); e != nil {
				return e
			}
			return sub.ctx.Err()
		case p := <-history:
			if p.err != nil {
				return p.err
			}
			if p.finished {
				remaining--
				if o.Stats != nil {
					o.Stats.Add(p.stats)
				}
				continue
			}
			if err := visit(p.rows); err != nil {
				return err
			}
		}
	}
	return nil
}
func (sub *subscription) receive(s *stream) error {
	for {
		kind, data, err := readFrame(s.rd)
		if err != nil {
			return unavailable()
		}
		switch kind {
		case msgHeartbeat:
			continue
		case msgRows:
			rows, err := decodeRows(data)
			if err != nil {
				return unavailable()
			}
			s.node.read.Add(uint64(len(rows)))
			select {
			case sub.updates <- rows:
			case <-sub.ctx.Done():
				return sub.ctx.Err()
			default:
				return store.ErrTailLag
			}
		default:
			return unavailable()
		}
	}
}
func (sub *subscription) Updates() <-chan []logdata.Row { return sub.updates }
func (sub *subscription) Err() error                    { sub.mu.Lock(); defer sub.mu.Unlock(); return sub.err }
func (sub *subscription) Close()                        { sub.cancel(); sub.wg.Wait() }
