package migrate

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/mirror"
)

// MirrorCheck compares one tenant on two backends fed by one durable relay.
// It never copies events, changes routing, or implies distributed transactions.
type MirrorCheck struct {
	RelayURL string
	Hold     time.Duration
}

type MirrorReport struct {
	Draining int    `json:"initial_pending_packets"`
	Buffered uint64 `json:"buffered_rows"`
	Released bool   `json:"released"`
}

type controller struct {
	*endpoint
	req   mirror.Request
	state mirror.State
}

func (m MirrorCheck) Run(ctx context.Context, c Config, get func(string) string, report func(Report) error) (Summary, error) {
	if c.AllowDeletionMarkers || c.Write || c.Resume || c.Reconcile || c.RequireSourceScope || c.SourceTenant != c.DestinationTenant {
		return Summary{}, errors.New("a live mirror check requires the same tenant, no write, reconciliation, deletion marker or resume options")
	}
	if m.Hold < time.Second || m.Hold > mirror.MaxHold || m.Hold%time.Millisecond != 0 {
		return Summary{}, errors.New("mirror hold must be 1s to 5m at millisecond precision")
	}
	return run(ctx, c, get, report, &m)
}

func (m MirrorCheck) open(c Config, get func(string) string) (*controller, error) {
	targets, err := mirror.Targets(c.SourceURL, c.DestinationURL)
	if err != nil {
		return nil, err
	}
	e, err := connect(m.RelayURL, logdata.Tenant{}, min(c.Timeout, m.Hold), "OVMIGRATE_RELAY_", get)
	if err != nil {
		return nil, fmt.Errorf("relay configuration: %w", err)
	}
	if !strings.HasPrefix(e.auth, "Bearer ") {
		return nil, errors.New("set a separate OVMIGRATE_RELAY_BEARER_TOKEN")
	}
	for _, server := range []string{c.SourceURL, c.DestinationURL} {
		if _, err := mirror.Targets(e.url, server); err != nil {
			return nil, errors.New("mirror requires a distinct relay URL")
		}
	}
	return &controller{endpoint: e, req: mirror.Request{Version: mirror.Version, Targets: targets}}, nil
}

func (c *controller) step(ctx context.Context, action string, d time.Duration) error {
	req := c.req
	req.Action = action
	req.HoldMillis = d.Milliseconds()
	data, err := json.Marshal(req)
	if err != nil {
		return err
	}
	res, err := c.do(ctx, mirror.Path, "application/json", c.auth, bytes.NewReader(data), adminRequest)
	if err != nil {
		return fmt.Errorf("relay %s: %w", action, err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(io.LimitReader(res.Body, 2049))
	ct, _, _ := mime.ParseMediaType(res.Header.Get("Content-Type"))
	if err != nil || res.StatusCode != 200 || len(body) > 2048 || ct != "application/json" || len(res.Header.Values("Content-Type")) != 1 || !queryFinished(res) {
		return errors.New("invalid or incomplete mirror response")
	}
	state, ok := decodeState(body)
	if !ok || state.Version != mirror.Version || state.Targets != req.Targets || len(state.ID) < 16 || state.Pending < 0 || state.Released != (action == "release") {
		return errors.New("relay did not confirm the requested mirror boundary")
	}
	if action != "begin" && (state.ID != req.ID || state.Pending > c.state.Pending || state.Buffered < c.state.Buffered) {
		return errors.New("relay mirror boundary changed during comparison")
	}
	c.req.ID = state.ID
	c.state = state
	return nil
}

// Missing pending_packets must never be mistaken for zero. Check the
// complete schema, including duplicate keys and null field values.
func decodeState(body []byte) (mirror.State, bool) {
	var s mirror.State
	var targets []string
	fields := map[string]any{
		"version": &s.Version, "targets": &targets, "id": &s.ID,
		"pending_packets": &s.Pending, "buffered_rows": &s.Buffered,
		"healthy": &s.Healthy, "released": &s.Released,
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return s, false
	}
	for dec.More() {
		k, err := dec.Token()
		key, ok := k.(string)
		dest, known := fields[key]
		if err != nil || !ok || !known {
			return s, false
		}
		var value json.RawMessage
		if dec.Decode(&value) != nil || string(value) == "null" || json.Unmarshal(value, dest) != nil {
			return s, false
		}
		delete(fields, key)
	}
	if tok, err := dec.Token(); err != nil || tok != json.Delim('}') || len(fields) != 0 || len(targets) != 2 {
		return s, false
	}
	copy(s.Targets[:], targets)
	_, err := dec.Token()
	return s, err == io.EOF
}

func (c *controller) begin(ctx context.Context, d time.Duration, r *MirrorReport) error {
	if err := c.step(ctx, "begin", d); err != nil {
		return err
	}
	r.Draining = c.state.Pending
	return nil
}

func (c *controller) drain(ctx context.Context) error {
	tick := time.NewTicker(40 * time.Millisecond)
	defer tick.Stop()
	for {
		if !c.state.Healthy {
			return errors.New("relay reports a queue error, rejected writes or skipped rows")
		}
		if c.state.Pending == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
			if err := c.step(ctx, "status", 0); err != nil {
				return err
			}
		}
	}
}

// Always try to resume even on SIGINT, errors, or a caller timeout. If the
// client disappears or a response is lost, the agent's own timer releases it.
func (c *controller) release(parent context.Context, r *MirrorReport) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), 3*time.Second)
	defer cancel()
	if err := c.step(ctx, "release", 0); err != nil {
		return fmt.Errorf("mirror release unconfirmed, wait for automatic expiry: %w", err)
	}
	r.Released = true
	r.Buffered = c.state.Buffered
	if !c.state.Healthy || c.state.Pending != 0 {
		return errors.New("mirror check incomplete: queue unhealthy or earlier packets still pending")
	}
	return parent.Err()
}

func (e *endpoint) forceVisibility(ctx context.Context) error {
	res, err := e.do(ctx, "/internal/force_flush", "application/x-www-form-urlencoded", e.auth, nil, adminRequest)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	// Both supported servers return HTTP 200 with an empty body. Never
	// treat an HTML landing page or an API error envelope as a flush.
	n, err := io.Copy(io.Discard, io.LimitReader(res.Body, 1))
	if err != nil || n != 0 || res.StatusCode != 200 || !queryFinished(res) {
		return errors.New("unexpected or incomplete force flush response")
	}
	return nil
}
