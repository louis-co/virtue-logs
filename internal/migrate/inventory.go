package migrate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

const (
	maxInventoryTenants = 65536
	maxInventoryWindows = 100000
	maxInventoryRows    = 10000000 // per endpoint across the entire job, including duplicates
)

type InventoryReport struct {
	Tenant string `json:"tenant"`
	Report
}

// Candidates includes day-wide VictoriaLogs matches. Tenant counters refer
// only to tenants with at least one row inside the requested interval.
type InventorySummary struct {
	Summary
	Candidates         int `json:"candidates"`
	SourceTenants      int `json:"source_tenants"`
	DestinationTenants int `json:"destination_tenants"`
	MissingTenants     int `json:"missing_tenants"`
	ExcessTenants      int `json:"excess_tenants"`
}

// VerifyInventory compares identical tenant IDs without writes or checkpoints.
// A non-nil error invalidates all results, including previously reported windows.
// With a nil error, Equal distinguishes a match from a completed comparison
// with differences. Both readers must have unrestricted tenant discovery.
func VerifyInventory(ctx context.Context, c Config, get func(string) string, report func(InventoryReport) error) (s InventorySummary, err error) {
	if err := ctx.Err(); err != nil {
		return s, err
	}
	if c.Write || c.Resume || c.Reconcile || c.AllowDeletionMarkers || c.SourceTenant != (logdata.Tenant{}) || c.DestinationTenant != (logdata.Tenant{}) {
		return s, errors.New("tenant inventory requires read-only, exact verification without tenant selection or remapping")
	}
	if err := c.validate(); err != nil {
		return s, err
	}
	if strings.TrimRight(c.SourceURL, "/") == strings.TrimRight(c.DestinationURL, "/") {
		return s, errors.New("tenant inventory requires separate source and destination URLs")
	}
	if c.End.Sub(c.Start) > 31*24*time.Hour {
		return s, errors.New("tenant inventory spans more than 31 days, split the interval")
	}
	bounds := interval{c.Start.UnixNano(), c.End.UnixNano()}
	windows := (bounds.end-bounds.start-1)/int64(c.Window) + 1
	if windows > maxInventoryWindows {
		return s, errors.New("too many inventory windows, increase -window or split the interval")
	}
	reader := func(key string) string {
		if get == nil || strings.HasPrefix(key, destinationEnv+"WRITE_") {
			return ""
		}
		return get(key)
	}
	src, err := connect(c.SourceURL, logdata.Tenant{}, c.Timeout, sourceEnv, reader)
	if err != nil {
		return s, fmt.Errorf("source configuration: %w", err)
	}
	defer src.http.CloseIdleConnections()
	dst, err := connect(c.DestinationURL, logdata.Tenant{}, c.Timeout, destinationEnv, reader)
	if err != nil {
		return s, fmt.Errorf("destination configuration: %w", err)
	}
	defer dst.http.CloseIdleConnections()
	src.requireScope, dst.requireScope = c.RequireSourceScope, true
	defer func() {
		if ctx.Err() != nil {
			err = ctx.Err()
		}
	}()

	discover := func() ([]logdata.Tenant, []logdata.Tenant, error) {
		a, err := src.inventoryIDs(ctx, bounds)
		if err != nil {
			return nil, nil, fmt.Errorf("source tenant discovery: %w", err)
		}
		b, err := dst.inventoryIDs(ctx, bounds)
		if err != nil {
			return nil, nil, fmt.Errorf("destination tenant discovery: %w", err)
		}
		return a, b, nil
	}
	a, b, err := discover()
	if err != nil {
		return s, err
	}
	ids := append(slices.Clone(a), b...)
	slices.SortFunc(ids, compareTenants)
	ids = slices.Compact(ids)
	s.Candidates = len(ids)
	if len(ids) > maxInventoryTenants || int64(len(ids))*windows > maxInventoryWindows {
		return s, errors.New("too many inventory tenants or tenant windows, split the interval")
	}

	for _, id := range ids {
		src.tenant, dst.tenant = id, id
		beforeSource, beforeDestination := s.Source, s.Destination
		for start := bounds.start; start < bounds.end; {
			if err := ctx.Err(); err != nil {
				return s, err
			}
			w := interval{start, start + min(bounds.end-start, int64(c.Window))}
			d, err := s.inventoryWindow(ctx, c, w, src, dst)
			s.SourceScope, s.DestinationScope = src.scopeType, dst.scopeType
			if err != nil {
				return s, fmt.Errorf("tenant %s %s: %w", id, w, err)
			}
			status := "equal"
			if !d.Equal() {
				status = "different"
			}
			r := rebalanceWindow(w, d, status)
			s.add(r)
			if report != nil {
				if err := report(InventoryReport{id.String(), r}); err != nil {
					return s, err
				}
			}
			start = w.end
		}

		hasSource, hasDestination := s.Source > beforeSource, s.Destination > beforeDestination
		_, listedSource := slices.BinarySearchFunc(a, id, compareTenants)
		_, listedDestination := slices.BinarySearchFunc(b, id, compareTenants)
		// VictoriaLogs can list a tenant with events only outside this range.
		// The converse (rows for an unlisted tenant) is always inconsistent.
		if hasSource != listedSource && (hasSource || src.scopeType != "unmarked") {
			return s, fmt.Errorf("tenant %s: source discovery disagrees with export", id)
		}
		if hasDestination != listedDestination {
			return s, fmt.Errorf("tenant %s: destination discovery disagrees with export", id)
		}
		if hasSource {
			s.SourceTenants++
			if !hasDestination {
				s.MissingTenants++
			}
		}
		if hasDestination {
			s.DestinationTenants++
			if !hasSource {
				s.ExcessTenants++
			}
		}
	}
	// Compare each list independently, including day-only candidates. A
	// stable union alone would miss an ID disappearing from one endpoint.
	againA, againB, err := discover()
	if err != nil {
		return s, err
	}
	if !slices.Equal(a, againA) || !slices.Equal(b, againB) {
		return s, errors.New("tenant discovery changed during verification")
	}
	if s.Source == 0 {
		return s, errors.New("tenant inventory is inconclusive: no source rows in the requested interval")
	}
	return s, nil
}

// Keep the normal migration scan, count and spill checks. Charge occurrences
// while streaming so a run of identical events cannot bypass the row budget.
func (s *InventorySummary) inventoryWindow(ctx context.Context, c Config, w interval, src, dst *endpoint) (Diff, error) {
	index := newInventory(c.IndexRows, c.TempDir)
	defer index.close()
	scratch := errors.New("cannot build tenant comparison index, check temporary storage")
	read := func(e *endpoint, used uint64) (scanStats, error) {
		return e.read(ctx, w, e.tenant, func(row record) error {
			if used >= maxInventoryRows {
				return errors.New("inventory row limit exceeded, split the interval")
			}
			used++
			if err := index.add(ctx, row.key, e == src); err != nil {
				return scratch
			}
			return nil
		})
	}
	a, err := read(src, s.Source)
	if err != nil {
		return Diff{}, fmt.Errorf("source query: %w", err)
	}
	b, err := read(dst, s.Destination)
	if err != nil {
		return Diff{}, fmt.Errorf("destination query: %w", err)
	}
	if err := index.finish(ctx); err != nil {
		return Diff{}, scratch
	}
	d, err := index.inspect(ctx, c.Examples)
	if err != nil {
		return Diff{}, scratch
	}
	d.Source.Shadows, d.Target.Shadows = a.shadows, b.shadows
	return d, nil
}

// Unlike a single-tenant comparison, a duplicate JSON key or a scoped
// discovery response could conceal an entire tenant on both sides.
func (e *endpoint) inventoryIDs(ctx context.Context, w interval) ([]logdata.Tenant, error) {
	form := url.Values{"start": {logdata.FormatTime(w.start)}, "end": {logdata.FormatTime(w.end)}, "allow_partial_response": {"0"}, "timeout": {e.timeout.String()}}
	res, err := e.do(ctx, "/select/tenant_ids", "application/x-www-form-urlencoded", e.auth, strings.NewReader(form.Encode()), adminRequest)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	media, _, err := mime.ParseMediaType(res.Header.Get("Content-Type"))
	if err != nil || media != "application/json" || res.StatusCode != http.StatusOK || incomplete(res.Header) {
		return nil, errors.New("expected complete HTTP 200 JSON tenant list")
	}
	for _, key := range []string{"AccountID", "ProjectID", "X-Open-VLogs-Tenant", "X-Open-VLogs-Query-Scope"} {
		if len(res.Header.Values(key)) != 0 {
			return nil, errors.New("unexpected tenant scope on discovery response")
		}
	}
	body := &io.LimitedReader{R: res.Body, N: (8 << 20) + 1}
	dec := json.NewDecoder(body)
	dec.UseNumber()
	bad := errors.New("invalid, incomplete or oversized tenant list")
	if t, err := dec.Token(); err != nil || t != json.Delim('[') {
		return nil, bad
	}
	var ids []logdata.Tenant
	for dec.More() {
		if len(ids) >= maxInventoryTenants {
			return nil, bad
		}
		v, err := (&replayDecoder{ctx, 3}).value(dec, 0)
		obj, ok := v.(map[string]any)
		if err != nil || !ok || len(obj) != 2 {
			return nil, bad
		}
		account, a := obj["account_id"].(json.Number)
		project, p := obj["project_id"].(json.Number)
		id, err := logdata.ParseTenant(account.String(), project.String())
		if !a || !p || err != nil {
			return nil, bad
		}
		ids = append(ids, id)
	}
	if t, err := dec.Token(); err != nil || t != json.Delim(']') {
		return nil, bad
	}
	if _, err := dec.Token(); err != io.EOF || body.N == 0 || !queryFinished(res) {
		return nil, bad
	}
	slices.SortFunc(ids, compareTenants)
	if len(slices.Compact(ids)) != len(ids) {
		return nil, errors.New("duplicate tenant identity")
	}
	return ids, nil
}
