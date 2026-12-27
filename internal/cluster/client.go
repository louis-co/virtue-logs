package cluster

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/store"
)

// Profile belongs to exactly one peer. The callback is evaluated on every
// request, including requests sent over an already authenticated connection.
type Profile struct {
	TLS           *tls.Config
	Authorization func() (string, error)
}

type Config struct {
	// VictoriaLogsInsert selects a write-only transport for every destination.
	// It is mutually exclusive with Open VLogs Nodes.
	VictoriaLogsInsert                                 []string
	Nodes                                              []string
	Profiles                                           []Profile
	MaxConcurrent                                      int
	InsertConcurrency                                  int
	DisableInsertCompression, DisableSelectCompression bool
	Timeout                                            time.Duration
}
type Client struct {
	victoriaInsert           bool
	nodes                    []*node
	next                     atomic.Uint64
	timeout                  time.Duration
	plainInsert, plainSelect bool
}
type node struct {
	root                                     string
	http                                     *http.Client
	auth                                     func() (string, error)
	slots, writes, tails                     chan struct{}
	lastOK, lastError                        atomic.Int64
	calls, failures, stored, read, reroutes  atomic.Uint64
	reducedScans, reducedGroups, reducedRows atomic.Uint64
	inflight                                 atomic.Int64
}
type NodeStatus struct {
	Address, State                               string
	Active                                       int64
	ActiveInserts, InsertLimit                   int
	Requests, Failures, Inserted, Read, Rerouted uint64
	ReducedScans, ReducedGroups, ReducedRows     uint64
	LastOK, LastError                            int64
}

func (c *Client) Nodes() []NodeStatus {
	out := make([]NodeStatus, len(c.nodes))
	for i, n := range c.nodes {
		a, b := n.lastOK.Load(), n.lastError.Load()
		state := "unknown"
		if b > a {
			state = "unavailable"
		} else if a != 0 {
			state = "reachable"
		}
		out[i] = NodeStatus{Address: n.root, State: state, Active: n.inflight.Load(), Requests: n.calls.Load(), Failures: n.failures.Load(), Inserted: n.stored.Load(), Read: n.read.Load(), Rerouted: n.reroutes.Load(), LastOK: a / 1e9, LastError: b / 1e9}
		out[i].ActiveInserts, out[i].InsertLimit = len(n.writes), cap(n.writes)
		out[i].ReducedScans, out[i].ReducedGroups, out[i].ReducedRows = n.reducedScans.Load(), n.reducedGroups.Load(), n.reducedRows.Load()
	}
	return out
}

type rpcError struct {
	detail    string
	retryable bool
}

func (e *rpcError) Error() string   { return e.detail }
func (e *rpcError) HTTPStatus() int { return http.StatusBadGateway }
func unavailable() error            { return &rpcError{detail: "one or more storage nodes unavailable"} }
func New(cfg Config) (*Client, error) {
	if cfg.VictoriaLogsInsert != nil {
		if len(cfg.Nodes) != 0 {
			return nil, errors.New("cannot mix Open VLogs storage nodes and VictoriaLogs insert destinations")
		}
		cfg.Nodes = cfg.VictoriaLogsInsert
	}
	if len(cfg.Nodes) == 0 {
		return nil, errors.New("no storage nodes configured")
	}
	if cfg.MaxConcurrent == 0 {
		cfg.MaxConcurrent = 64
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = 30 * time.Second
	}
	if cfg.InsertConcurrency == 0 {
		cfg.InsertConcurrency = min(cfg.MaxConcurrent, 2)
	}
	if cfg.MaxConcurrent < 1 || cfg.MaxConcurrent > 8192 || cfg.InsertConcurrency < 1 || cfg.InsertConcurrency > 8192 || len(cfg.Nodes) > 65535 || cfg.Timeout < 0 {
		return nil, errors.New("invalid storage node limit")
	}
	if len(cfg.Profiles) != 0 && len(cfg.Profiles) != len(cfg.Nodes) {
		return nil, errors.New("storage profile count must match the node count")
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = nil
	tr.MaxIdleConnsPerHost = cfg.MaxConcurrent
	tr.MaxIdleConns = cfg.MaxConcurrent
	tr.ResponseHeaderTimeout = cfg.Timeout
	tr.DisableCompression = true // Compression is negotiated at the frame level.
	tr.DialContext = (&net.Dialer{Timeout: min(cfg.Timeout, 4*time.Second), KeepAlive: 30 * time.Second}).DialContext
	c := &Client{timeout: cfg.Timeout, victoriaInsert: cfg.VictoriaLogsInsert != nil}
	c.plainInsert = cfg.DisableInsertCompression
	c.plainSelect = cfg.DisableSelectCompression
	seen := map[string]bool{}
	for i, s := range cfg.Nodes {
		var profile Profile
		if len(cfg.Profiles) > 0 {
			profile = cfg.Profiles[i]
		}
		s = strings.TrimSpace(s)
		bare := !strings.Contains(s, "://")
		if bare {
			if profile.TLS != nil {
				s = "https://" + s
			} else {
				s = "http://" + s
			}
		}
		u, err := url.Parse(s)
		if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.Scheme != "http" && u.Scheme != "https" {
			return nil, errors.New("storageNode expects host:port or an HTTP(S) base URL without credentials, query or fragment")
		}
		if profile.TLS != nil && u.Scheme != "https" {
			return nil, errors.New("explicit HTTP storage node cannot use storage TLS")
		}
		if c.victoriaInsert {
			if err := validateVictoriaURL(s, u, bare, profile); err != nil {
				return nil, err
			}
		}
		u.Host = strings.ToLower(u.Host)
		if bare && u.Port() == "" {
			u.Host = net.JoinHostPort(u.Hostname(), "9428")
		}
		root := strings.TrimRight(u.String(), "/")
		if seen[root] {
			return nil, errors.New("duplicate storage node")
		}
		seen[root] = true
		// Distinct connection pools keep private roots and client certificates
		// isolated even for two prefixes hosted on the same authority.
		transport := tr.Clone()
		transport.TLSClientConfig = profile.TLS
		client := &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		c.nodes = append(c.nodes, &node{root: root, http: client, auth: profile.Authorization, slots: make(chan struct{}, cfg.MaxConcurrent), writes: make(chan struct{}, cfg.InsertConcurrency), tails: make(chan struct{}, cfg.MaxConcurrent)})
	}
	return c, nil
}
func (c *Client) SupportsDurableReads() bool { return !c.victoriaInsert }

func (c *Client) Close() {
	for _, n := range c.nodes {
		n.http.CloseIdleConnections()
	}
}

type stream struct {
	victoriaInsert bool
	reduce         *search.CountRequest
	allowPartial   bool
	found          int64
	node           *node
	slots          chan struct{}
	body           io.ReadCloser
	response       *http.Response
	rd             *bufio.Reader
	ctx            context.Context
}

func (s *stream) close(err error) {
	s.body.Close()
	s.node.inflight.Add(-1)
	<-s.slots
	if s.ctx.Err() == nil {
		if err != nil {
			s.node.failed()
		} else {
			s.node.lastOK.Store(time.Now().UnixNano())
		}
	}
}
func (n *node) failed() { n.failures.Add(1); n.lastError.Store(time.Now().UnixNano()) }
func (c *Client) open(ctx context.Context, n *node, method string, q request, rows []logdata.Row) (*stream, error) {
	if c.victoriaInsert && method != "insert" && method != "force_flush" {
		return nil, errVictoriaInsertOnly
	}
	slots := n.slots
	switch method {
	case "insert", insertStrict, "force_flush":
		slots = n.writes
	case "select/tail":
		slots = n.tails
	}
	timer := time.NewTimer(c.timeout)
	defer timer.Stop()
	select {
	case slots <- struct{}{}:
	case <-timer.C:
		return nil, &rpcError{detail: "storage request queue timed out", retryable: true}
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return c.send(ctx, n, slots, method, q, rows)
}

// send takes ownership of a previously acquired slot even on early failure.
func (c *Client) send(ctx context.Context, n *node, slots chan struct{}, method string, q request, rows []logdata.Row) (*stream, error) {
	hops, _ := ctx.Value(hopKey{}).(int)
	if hops >= maxHops {
		<-slots
		return nil, &rpcError{detail: "storage hop limit exceeded"}
	}
	n.inflight.Add(1)
	n.calls.Add(1)
	sent := false
	defer func() {
		if !sent {
			n.inflight.Add(-1)
			<-slots
			if ctx.Err() == nil {
				n.failed()
			}
		}
	}()
	req, err := c.newRequest(ctx, n, method, &q, rows, hops)
	if err != nil {
		return nil, err
	}
	if n.auth != nil {
		auth, err := n.auth()
		if err != nil || auth == "" {
			return nil, &rpcError{detail: "storage credentials unavailable"}
		}
		req.Header.Set("Authorization", auth)
	}
	res, err := n.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var op *net.OpError
		// A connection failure *after* a write may mean it was already
		// committed. Never transparently replay an ambiguous result.
		safe := errors.As(err, &op) && op.Op == "dial"
		// The HTTP header timer can fire just before the write context.
		// Preserve dial failover, but never replay a response timeout.
		if c.victoriaInsert && !safe && errors.Is(err, context.DeadlineExceeded) {
			return nil, context.DeadlineExceeded
		}
		return nil, &rpcError{detail: "storage connection failed", retryable: safe}
	}
	if c.victoriaInsert {
		if err := checkVictoriaResponse(res, method); err != nil {
			res.Body.Close()
			return nil, err
		}
	} else if res.Header.Get(versionHeader) != wireVersion || res.StatusCode != 200 || res.Header.Get("Content-Type") != mime {
		res.Body.Close()
		retry := res.Header.Get(versionHeader) == wireVersion && res.Header.Get("X-Open-VLogs-Retryable") == "1" && (res.StatusCode == 429 || res.StatusCode == 503 || res.StatusCode == 502)
		return nil, &rpcError{detail: fmt.Sprintf("storage refused %s (HTTP %d, check RPC version and access policy)", method, res.StatusCode), retryable: retry}
	}
	// An old peer ignores Reduce and returns the ordinary raw scan.
	// A recognized reduction requires both the explicit header and
	// distinct frame kinds, including on an empty response.
	if method == "select/scan" {
		if search.DurableRead(ctx) && !search.ConfirmedSync(res.Header) {
			res.Body.Close()
			return nil, &rpcError{detail: "storage did not confirm synced reads, check storage mode and peer versions"}
		}
		mode := res.Header.Values(reductionHeader)
		if len(mode) == 0 {
			q.Reduce = nil
		} else if len(mode) != 1 || mode[0] != countVersion || q.Reduce == nil {
			res.Body.Close()
			return nil, unavailable()
		}
	}
	sent = true
	n.lastOK.Store(time.Now().UnixNano())
	return &stream{victoriaInsert: c.victoriaInsert, node: n, slots: slots, ctx: ctx, body: res.Body, response: res, rd: bufio.NewReaderSize(res.Body, 32<<10), reduce: q.Reduce, allowPartial: q.Scan.AllowPartial}, nil
}

func (c *Client) newRequest(ctx context.Context, n *node, method string, q *request, rows []logdata.Row, hops int) (*http.Request, error) {
	if c.victoriaInsert {
		return victoriaRequest(ctx, n.root, method, q.Tenant, rows, c.plainInsert)
	}
	var buf bytes.Buffer
	var frames io.Writer = &buf
	if (method == "insert" || method == insertStrict) && c.plainInsert {
		frames = uncompressed{&buf}
	}
	q.Scan.Stats = nil
	// Reader counts are hints. Bound them before sending so a large
	// permissible LogsQL hint cannot turn into an incompatible request.
	q.Scan.Parallelism = min(q.Scan.Parallelism, maxRPCReaders)
	if method == insertStrict {
		if err := writeJSON(frames, msgStrictRequest, strictRequest{Tenant: q.Tenant, Rows: len(rows)}); err != nil {
			return nil, err
		}
	} else if err := writeRequest(frames, q); err != nil {
		return nil, err
	}
	if len(rows) > 0 {
		if err := writeRows(frames, rows); err != nil {
			return nil, err
		}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, n.root+rpcRoot+method, &buf)
	if err != nil {
		return nil, unavailable()
	}
	req.Header.Set("Content-Type", mime)
	req.Header.Set(versionHeader, wireVersion)
	if method == "select/scan" && search.DurableRead(ctx) {
		req.Header.Set(search.RequireDurableRead, "sync")
	}
	req.Header.Set(hopHeader, strconv.Itoa(hops+1))
	if q.Reduce != nil {
		req.Header.Set(reductionHeader, countVersion)
	}
	if c.plainSelect && strings.HasPrefix(method, "select/") {
		req.Header.Set(responseEncoding, "identity")
	}
	return req, nil
}

func (c *Client) operation(ctx context.Context, n *node, method string, q request, rows []logdata.Row) (out completion, err error) {
	s, err := c.open(ctx, n, method, q, rows)
	if err != nil {
		return out, err
	}
	if q.deletes != nil {
		out.tasks, err = s.readDeletes(*q.deletes)
		s.close(err)
		return out, err
	}
	return s.finish(len(rows), method == insertStrict)
}

func (s *stream) finish(expected int, strict bool) (out completion, err error) {
	defer func() { s.close(err) }()
	if strict {
		kind, buf, err := readBoundedFrame(s.rd, 16) // decimal stored count
		if err != nil || kind != msgStrictEnd || string(buf) != strconv.Itoa(expected) {
			return out, unavailable()
		}
		out.Stored = int64(expected)
	} else if !s.victoriaInsert {
		kind, buf, err := readFrame(s.rd)
		if err != nil || kind != msgEnd || json.Unmarshal(buf, &out) != nil || out.Error != "" || expected > 0 && out.Stored != int64(expected) {
			return out, unavailable()
		}
	}
	if _, err = s.rd.ReadByte(); err != io.EOF {
		return out, unavailable()
	}
	return out, nil
}

// reserve tries all eligible nodes before blocking. If all of them are
// saturated, the first free slot on any eligible node wakes this writer.
func (c *Client) reserve(ctx context.Context, first int, tried []bool) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	for k := range c.nodes {
		i := (first + k) % len(c.nodes)
		if !tried[i] {
			select {
			case c.nodes[i].writes <- struct{}{}:
				return i, nil
			default:
			}
		}
	}
	cases := make([]reflect.SelectCase, len(c.nodes)+1)
	cases[len(c.nodes)] = reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(ctx.Done())}
	for i, n := range c.nodes {
		cases[i].Dir = reflect.SelectSend
		if !tried[i] {
			cases[i].Chan = reflect.ValueOf(n.writes)
			cases[i].Send = reflect.ValueOf(struct{}{})
		}
	}
	i, _, _ := reflect.Select(cases)
	if i == len(c.nodes) {
		return 0, ctx.Err()
	}
	return i, nil
}

func (c *Client) insert(ctx context.Context, first int, t logdata.Tenant, batch []logdata.Row) error {
	tried := make([]bool, len(c.nodes))
	for attempt := range c.nodes {
		i, err := c.reserve(ctx, first, tried)
		if err != nil {
			return err
		}
		if first != i {
			c.nodes[first].reroutes.Add(uint64(len(batch)))
		}
		target := c.nodes[i]
		s, err := c.send(ctx, target, target.writes, "insert", request{Tenant: t}, batch)
		if err == nil {
			if _, err = s.finish(len(batch), false); err == nil {
				target.stored.Add(uint64(len(batch)))
			}
			return err
		}
		var problem *rpcError
		if !errors.As(err, &problem) || !problem.retryable || attempt == len(c.nodes)-1 {
			return err
		}
		tried[i] = true
		first = i
	}
	return unavailable()
}

func (c *Client) Write(ctx context.Context, t logdata.Tenant, rows []logdata.Row) error {
	return c.write(ctx, t, rows, false)
}

// WriteStrict requires a strict receipt from every shard, including a
// capability probe for shards without rows. Never reroute or replay a failed
// strict operation. Other shards or earlier batches may already have synced.
func (c *Client) WriteStrict(ctx context.Context, t logdata.Tenant, rows []logdata.Row) error {
	if c.victoriaInsert {
		return errors.New("VictoriaLogs insert destinations cannot confirm strict writes")
	}
	return c.write(ctx, t, rows, true)
}

func (c *Client) write(ctx context.Context, t logdata.Tenant, rows []logdata.Row, strict bool) error {
	if len(rows) == 0 && !strict {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	if c.victoriaInsert {
		if err := validateVictoriaRows(ctx, t, rows); err != nil {
			return err
		}
	}
	n := len(c.nodes)
	start := (c.next.Add(uint64(len(rows))) - uint64(len(rows))) % uint64(n)
	shards := make([][]logdata.Row, n)
	for i, r := range rows {
		j := (int(start) + i) % n
		shards[j] = append(shards[j], r)
	}
	failures := make(chan error, n)
	var wg sync.WaitGroup
	for i, batch := range shards {
		if len(batch) == 0 && !strict {
			continue
		}
		wg.Go(func() {
			for {
				_, count := batchSize(batch)
				if count == 0 && len(batch) > 0 {
					failures <- errors.New("RPC row too large")
					return
				}
				var err error
				if strict {
					target := c.nodes[i]
					_, err = c.operation(ctx, target, insertStrict, request{Tenant: t}, batch[:count])
					if err == nil {
						target.stored.Add(uint64(count))
					}
				} else {
					err = c.insert(ctx, i, t, batch[:count])
				}
				if err != nil {
					failures <- err
					return
				}
				batch = batch[count:]
				if len(batch) == 0 {
					return
				}
			}
		})
	}
	wg.Wait()
	close(failures)
	return <-failures
}

func (c *Client) all(ctx context.Context, method string, q request) ([]completion, error) {
	if method != "delete/run_task" {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.timeout)
		defer cancel()
	}
	replies := make([]completion, len(c.nodes))
	errs := make([]error, len(c.nodes))
	var wg sync.WaitGroup
	for i, n := range c.nodes {
		wg.Go(func() { replies[i], errs[i] = c.operation(ctx, n, method, q, nil) })
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}
	return replies, nil
}
func (c *Client) Flush(ctx context.Context) error {
	_, err := c.all(ctx, "force_flush", request{})
	return err
}
func (c *Client) Delete(ctx context.Context, t logdata.Tenant, filter string, now time.Time) (int64, error) {
	out, err := c.all(ctx, "delete/run_task", request{Tenant: t, Filter: filter, Now: now.UnixNano()})
	var n int64
	for _, reply := range out {
		n += reply.Deleted
	}
	return n, err
}
func (c *Client) Tenants(ctx context.Context, start, end int64) ([]logdata.Tenant, error) {
	out, err := c.all(ctx, "select/tenant_ids", request{Scan: store.ScanOptions{Start: start, End: end}})
	if err != nil {
		return nil, err
	}
	ids := []logdata.Tenant{}
	for _, reply := range out {
		ids = append(ids, reply.Tenants...)
	}
	slices.SortFunc(ids, func(a, b logdata.Tenant) int {
		if a.Account != b.Account {
			return cmp.Compare(a.Account, b.Account)
		}
		return cmp.Compare(a.Project, b.Project)
	})
	return slices.Compact(ids), nil
}
func (c *Client) Probe(ctx context.Context) error {
	method := "health"
	if c.victoriaInsert {
		// An empty insert exercises write permissions without storing a row.
		method = "insert"
	}
	_, err := c.all(ctx, method, request{})
	return err
}
