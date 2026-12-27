package cluster

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	mediatype "mime"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/store"
)

// BridgeConfig names disjoint public query endpoints. Profiles apply to
// VictoriaLogs addresses first, then Open VLogs addresses, in list order.
type BridgeConfig struct {
	VictoriaLogs, OpenVLogs []string
	Profiles                []Profile
	Timeout                 time.Duration
}

// ReadBridge intentionally implements only search.Source. Never embed Client:
// its optional count, subscription and mutation methods are not supported.
type ReadBridge struct {
	transport *Client
	victoria  int
	slots     chan struct{}
}

const (
	bridgeMaxRows   = 50_000
	bridgeMaxBytes  = 32 << 20
	bridgeMaxLine   = 4 << 20
	bridgeMaxFields = 500_000
	bridgeCount     = "* | stats count() as bridge_count"
)

var (
	errBridgeLimit    = errors.New("read bridge scan limit exceeded, narrow the time range")
	errBridgeResponse = &rpcError{detail: "read bridge could not confirm a complete tenant response"}
)

func NewReadBridge(cfg BridgeConfig) (*ReadBridge, error) {
	roots := slices.Concat(cfg.VictoriaLogs, cfg.OpenVLogs)
	if len(roots) == 0 || len(roots) > 16 {
		return nil, errors.New("read bridge requires 1 to 16 sources")
	}
	for i, root := range roots {
		u, err := url.Parse(root)
		if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || strings.Contains(root, ",") {
			return nil, errors.New("read bridge requires one explicit HTTP(S) base URL per flag")
		}
		if i < len(cfg.Profiles) {
			p := cfg.Profiles[i]
			if p.TLS != nil && p.TLS.InsecureSkipVerify {
				return nil, errors.New("read bridge requires TLS certificate verification")
			}
			if p.Authorization != nil && u.Scheme == "http" && !net.ParseIP(u.Hostname()).IsLoopback() && !strings.EqualFold(u.Hostname(), "localhost") {
				return nil, errors.New("read bridge credentials require HTTPS outside loopback")
			}
		}
	}
	// Reuse endpoint validation, connection isolation and credential reload.
	// The only request constructed for these transports is a public query.
	c, err := New(Config{Nodes: roots, Profiles: cfg.Profiles, Timeout: cfg.Timeout, MaxConcurrent: 2})
	if err != nil {
		return nil, err
	}
	return &ReadBridge{transport: c, victoria: len(cfg.VictoriaLogs), slots: make(chan struct{}, 2)}, nil
}

// A bridge cannot attest to an unmarked VictoriaLogs source. Compare each
// such source directly instead of promoting it to a verified Open VLogs read.
func (b *ReadBridge) SupportsDurableReads() bool { return b.victoria == 0 }

func (b *ReadBridge) Close() { b.transport.Close() }

func (*ReadBridge) Tenants(context.Context, int64, int64) ([]logdata.Tenant, error) {
	return nil, errors.New("tenant enumeration is unavailable on a read bridge")
}

// Verify every source before the first callback. Even a limit pipe that
// stops the scan early must not conceal a missing shard or a late error.
func (b *ReadBridge) Scan(ctx context.Context, t logdata.Tenant, o store.ScanOptions, visit func([]logdata.Row) error) error {
	if o.Start == 0 || o.End == 0 {
		return errors.New("read bridge requires both start and end bounds")
	}
	if o.Start >= o.End {
		return nil
	}
	if o.Details {
		return errors.New("physical block details are unavailable on a read bridge")
	}
	remote, cancel := context.WithTimeout(ctx, b.transport.timeout)
	defer cancel()
	select {
	case b.slots <- struct{}{}:
		defer func() { <-b.slots }()
	case <-remote.Done():
		return remote.Err()
	}

	buf := bridgeBuffer{
		ctx: remote, timeout: b.transport.timeout, tenant: t, scan: o,
		prefix: fmt.Sprintf("%08x%08x", t.Account, t.Project),
	}
	for i, n := range b.transport.nodes {
		open := i >= b.victoria
		if err := buf.query(n, open, bridgeCount, 4096, buf.readCount); err != nil {
			return err
		}
		if err := buf.query(n, open, "*", bridgeMaxBytes-buf.size, buf.readRows); err != nil {
			return err
		}
	}
	if err := remote.Err(); err != nil {
		return err
	}
	// Do not publish pre-policy totals through the query_stats pipe.
	for batch := range slices.Chunk(buf.rows, 512) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := visit(batch); err != nil {
			return err
		}
	}
	return nil
}

type bridgeBuffer struct {
	ctx              context.Context
	timeout          time.Duration
	tenant           logdata.Tenant
	prefix           string
	scan             store.ScanOptions
	rows             []logdata.Row
	size             int64
	fields, expected int
}

// The count checks transport completeness only. Never use it to answer a
// user query or send any part of a caller's predicate.
func (b *bridgeBuffer) readCount(r io.Reader) error {
	d := json.NewDecoder(r)
	if tok, _ := d.Token(); tok != json.Delim('{') {
		return errBridgeResponse
	}
	if tok, _ := d.Token(); tok != "bridge_count" {
		return errBridgeResponse
	}
	var v string
	if d.Decode(&v) != nil {
		return errBridgeResponse
	}
	if tok, _ := d.Token(); tok != json.Delim('}') {
		return errBridgeResponse
	}
	if _, err := d.Token(); err != io.EOF {
		return errBridgeResponse
	}
	num, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		return errBridgeResponse
	}
	if num > uint64(bridgeMaxRows-len(b.rows)) {
		return errBridgeLimit
	}
	b.expected = len(b.rows) + int(num)
	return nil
}

func (b *bridgeBuffer) readRows(r io.Reader) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), bridgeMaxLine)
	sc.Split(bridgeLine)
	for sc.Scan() {
		if err := b.ctx.Err(); err != nil {
			return err
		}
		if len(b.rows) >= b.expected {
			return errBridgeResponse
		}
		row, err := b.parseRow(sc.Bytes())
		if err != nil {
			return err
		}
		b.fields += len(row.Fields)
		if b.fields > bridgeMaxFields {
			return errBridgeLimit
		}
		b.size += int64(len(sc.Bytes()) + 1)
		b.rows = append(b.rows, row)
	}
	if sc.Err() != nil || len(b.rows) != b.expected {
		return errBridgeResponse
	}
	return nil
}

// Keep the original line length (including any CR), and require a final LF.
func bridgeLine(data []byte, atEOF bool) (int, []byte, error) {
	if i := bytes.IndexByte(data, '\n'); i >= 0 {
		return i + 1, data[:i], nil
	}
	if atEOF && len(data) != 0 {
		return 0, nil, errBridgeResponse
	}
	return 0, nil, nil
}

func (b *bridgeBuffer) query(n *node, open bool, q string, limit int64, read func(io.Reader) error) error {
	ctx, o, t := b.ctx, b.scan, b.tenant
	form := url.Values{
		"query": {q}, "start": {logdata.FormatTime(o.Start)}, "end": {logdata.FormatTime(o.End)},
		"allow_partial_response": {"0"}, "timeout": {b.timeout.String()},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, n.root+"/select/logsql/query", strings.NewReader(form.Encode()))
	if err != nil {
		return errBridgeResponse
	}
	t.SetHeaders(req.Header)
	if search.DurableRead(ctx) {
		req.Header.Set(search.RequireDurableRead, "sync")
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Cache-Control", "no-cache, no-store")
	if n.auth != nil {
		auth, err := n.auth()
		if err != nil || auth == "" {
			return &rpcError{detail: "read bridge credentials unavailable"}
		}
		req.Header.Set("Authorization", auth)
	}
	res, err := n.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return context.DeadlineExceeded
		}
		return errBridgeResponse
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusGatewayTimeout || res.StatusCode == http.StatusRequestTimeout {
		return context.DeadlineExceeded
	}
	h := res.Header
	if search.DurableRead(ctx) && (!open || !search.ConfirmedSync(h)) {
		return errBridgeResponse
	}
	ct, _, err := mediatype.ParseMediaType(h.Get("Content-Type"))
	if err != nil || len(h.Values("Content-Type")) != 1 || ct != "application/stream+json" || res.StatusCode != http.StatusOK ||
		!slices.Equal(h.Values("AccountID"), req.Header.Values("AccountID")) ||
		!slices.Equal(h.Values("ProjectID"), req.Header.Values("ProjectID")) ||
		!slices.Equal(h.Values("VL-Partial-Response"), []string{"false"}) ||
		h.Values("X-Open-VLogs-Error") != nil || h.Values("Content-Range") != nil {
		return errBridgeResponse
	}
	scope, tenant := h.Values("X-Open-VLogs-Query-Scope"), h.Values("X-Open-VLogs-Tenant")
	if open || len(scope)+len(tenant) > 0 {
		if !slices.Equal(scope, []string{"full"}) || !slices.Equal(tenant, []string{t.String()}) {
			return errBridgeResponse
		}
	}
	r := &io.LimitedReader{R: res.Body, N: limit + 1}
	err = read(r)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if r.N == 0 {
		return errBridgeLimit
	}
	if err != nil {
		return err
	}
	for _, key := range []string{"X-Open-VLogs-Error", "Content-Range", "VL-Partial-Response", "AccountID", "ProjectID", search.DurabilityHeader, "X-Open-VLogs-Query-Scope", "X-Open-VLogs-Tenant"} {
		if len(res.Trailer.Values(key)) != 0 {
			return errBridgeResponse
		}
	}
	return nil
}

// A resource label and a record attribute can share a name in VictoriaLogs
// output. A map unmarshal alone would silently discard duplicate keys.
func (b *bridgeBuffer) parseRow(line []byte) (logdata.Row, error) {
	var zero logdata.Row
	if !utf8.Valid(line) {
		return zero, errBridgeResponse
	}
	d := json.NewDecoder(bytes.NewReader(line))
	if tok, _ := d.Token(); tok != json.Delim('{') {
		return zero, errBridgeResponse
	}
	fields := make(map[string]string)
	var shadow map[string]string
	for d.More() {
		tok, err := d.Token()
		k, ok := tok.(string)
		var v string
		if err != nil || !ok || k == "" || len(k) > 128 || d.Decode(&v) != nil || v == "" {
			return zero, errBridgeResponse
		}
		if old, exists := fields[k]; exists {
			if shadow[k] != "" || k == "_time" || k == "_msg" || k == "_stream" || k == "_stream_id" {
				return zero, errBridgeResponse
			}
			if shadow == nil {
				shadow = make(map[string]string)
			}
			shadow[k] = old
		}
		fields[k] = v
		if len(fields) > 2004 {
			return zero, errBridgeResponse
		}
	}
	if tok, _ := d.Token(); tok != json.Delim('}') || len(bytes.TrimSpace(line[d.InputOffset():])) != 0 || fields["_msg"] == "" {
		return zero, errBridgeResponse
	}
	id := fields["_stream_id"]
	if len(id) != logdata.StreamIDLen || !strings.HasPrefix(id, b.prefix) {
		return zero, errBridgeResponse
	}
	if _, err := hex.DecodeString(id); err != nil {
		return zero, errBridgeResponse
	}
	raw := fields["_time"]
	// Both public query APIs emit UTC. time.Parse would silently truncate
	// fractional seconds after nine digits.
	if len(raw) > len("2006-01-02T15:04:05.000000000Z") || !strings.HasSuffix(raw, "Z") {
		return zero, errBridgeResponse
	}
	if len(raw) < 20 || raw[13] != ':' || raw[16] != ':' || (len(raw) > 20 && raw[19] != '.') {
		return zero, errBridgeResponse
	}
	stamp, err := time.Parse(time.RFC3339Nano, raw)
	ns := stamp.UnixNano()
	if err != nil || !time.Unix(0, ns).Equal(stamp) || ns < b.scan.Start || ns >= b.scan.End {
		return zero, errBridgeResponse
	}
	labels, err := logdata.ParseStream(fields["_stream"])
	if err != nil {
		return zero, errBridgeResponse
	}
	for k, v := range shadow {
		if labels[k] != v {
			return zero, errBridgeResponse
		}
	}
	for k, v := range labels {
		if v == "" || !utf8.ValidString(k) || !utf8.ValidString(v) {
			return zero, errBridgeResponse
		}
	}
	fields["_time"] = logdata.FormatTime(ns)
	fields["_stream"] = logdata.Stream(labels, slices.Collect(maps.Keys(labels)))
	fields["_stream_id"] = logdata.StreamID(b.tenant, fields["_stream"])
	return logdata.Row{Time: ns, Fields: fields}, nil
}
