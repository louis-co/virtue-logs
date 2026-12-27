package migrate

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// RebalanceConfig binds the same tenants on both independent Open VLogs
// clusters. No destination selection, deletion or cutover is implicit.
type RebalanceConfig struct {
	Config
	All        bool
	Tenants    []logdata.Tenant
	PlanSHA256 string
	Quiesced   bool
}

type RebalanceReport struct {
	Tenant string `json:"tenant"`
	Report
}

type RebalanceSummary struct {
	Summary
	PlanSHA256       string `json:"plan_sha256,omitempty"`
	Tenants          int    `json:"tenants"`
	SourceNodes      int    `json:"source_nodes"`
	DestinationNodes int    `json:"destination_nodes"`
}

// The manifest retains only a 32-byte comparison per tenant/window during
// writes. Bound both scratch memory and the number of HTTP requests implied
// by a typo such as a nanosecond grid across several years.
const maxRebalanceWindows = 1_000_000

type relocation struct {
	job
	topology topology
	tenants  []logdata.Tenant
	all      bool
	total    int
	expected []digest
	needs    map[logdata.Tenant]bool
	result   RebalanceSummary
	report   func(RebalanceReport) error
}

func (c *RebalanceConfig) prepare() error {
	if c.All && len(c.Tenants) > 0 || !c.All && len(c.Tenants) == 0 {
		return errors.New("select either all tenants or explicit tenants")
	}
	if c.AllowDeletionMarkers || c.Reconcile || c.SourceTenant != (logdata.Tenant{}) || c.DestinationTenant != (logdata.Tenant{}) {
		return errors.New("rebalancing preserves tenant identities and requires an exact destination")
	}
	if c.Write && (!c.Quiesced || c.PlanSHA256 == "") {
		return errors.New("a rebalance write requires -quiesced and the reviewed -plan digest")
	}
	if c.PlanSHA256 != "" {
		if len(c.PlanSHA256) != 64 {
			return errors.New("expected a SHA-256 plan digest")
		}
		if _, err := hex.DecodeString(c.PlanSHA256); err != nil {
			return errors.New("invalid plan digest")
		}
		c.PlanSHA256 = strings.ToLower(c.PlanSHA256)
	}
	c.Tenants = slices.Clone(c.Tenants)
	slices.SortFunc(c.Tenants, compareTenants)
	if len(c.Tenants) > 65536 || len(slices.Compact(c.Tenants)) != len(c.Tenants) {
		return errors.New("duplicate or excessive tenant selection")
	}
	c.SourceURL = strings.TrimRight(c.SourceURL, "/")
	c.DestinationURL = strings.TrimRight(c.DestinationURL, "/")
	if c.SourceURL == c.DestinationURL {
		return errors.New("rebalance needs separate source and destination clusters")
	}
	// Enable the recovery transport's strict scope and exact-write contract.
	// The relocation preflight separately forbids all destination excesses.
	c.Reconcile, c.RequireSourceScope = true, true
	return c.Config.validate()
}

func (r *relocation) fullRange() interval {
	return interval{r.config.Start.UnixNano(), r.config.End.UnixNano()}
}

func (r *relocation) discover(ctx context.Context) error {
	var err error
	r.topology, err = r.inspectPools(ctx)
	if err != nil {
		return err
	}
	r.result.SourceNodes = len(r.topology.Source)
	r.result.DestinationNodes = len(r.topology.Destination)
	ids, err := r.source.tenants(ctx, r.fullRange())
	if err != nil {
		return fmt.Errorf("source tenant discovery: %w", err)
	}
	if r.all {
		r.tenants = ids
	}
	if len(r.tenants) == 0 {
		return errors.New("source has no tenants in this interval")
	}
	for _, t := range r.tenants {
		if _, ok := slices.BinarySearchFunc(ids, t, compareTenants); !ok {
			return fmt.Errorf("source tenant %s is absent in the selected interval", t)
		}
	}
	r.result.Tenants = len(r.tenants)
	bounds := r.fullRange()
	perTenant := (bounds.end-bounds.start-1)/int64(r.config.Window) + 1
	if perTenant > int64(maxRebalanceWindows/len(r.tenants)) {
		return fmt.Errorf("more than %d tenant windows, increase -window or split the job", maxRebalanceWindows)
	}
	r.total = int(perTenant) * len(r.tenants)
	if r.config.Write {
		r.expected = make([]digest, r.total)
		r.needs = make(map[logdata.Tenant]bool)
	}
	return nil
}

// Re-enumeration catches newly appearing tenants in an all-tenant job,
// disappeared tenants, and an inconsistent tenant list versus export.
func (r *relocation) confirmTenants(ctx context.Context, e *endpoint, seen map[logdata.Tenant]bool) error {
	ids, err := e.tenants(ctx, r.fullRange())
	if err != nil {
		return err
	}
	for _, id := range ids {
		_, selected := slices.BinarySearchFunc(r.tenants, id, compareTenants)
		if r.all && !selected {
			return errors.New("unexpected tenant in the selected range")
		}
		if selected && !seen[id] {
			return errors.New("listed tenant missing from export")
		}
	}
	for _, id := range r.tenants {
		_, listed := slices.BinarySearchFunc(ids, id, compareTenants)
		if seen[id] != listed || (e == r.source && !listed) {
			return errors.New("tenant list changed or disagrees with the export")
		}
	}
	return nil
}

func (r *relocation) each(ctx context.Context, visit func(int, logdata.Tenant, interval) error) error {
	bounds := r.fullRange()
	ordinal := 0
	for _, tenant := range r.tenants {
		r.source.tenant, r.target.tenant = tenant, tenant
		for start := bounds.start; start < bounds.end; {
			if err := ctx.Err(); err != nil {
				return err
			}
			w := interval{start, start + min(bounds.end-start, int64(r.config.Window))}
			if err := visit(ordinal, tenant, w); err != nil {
				return fmt.Errorf("tenant %s %s: %w", tenant, w, err)
			}
			ordinal++
			start = w.end
		}
	}
	return nil
}

func rebalanceWindow(w interval, d Diff, status string) Report {
	return Report{Start: logdata.FormatTime(w.start), End: logdata.FormatTime(w.end), Status: status, Before: d}
}

func (r *relocation) emit(tenant logdata.Tenant, window Report) error {
	r.result.add(window)
	if r.report != nil {
		return r.report(RebalanceReport{tenant.String(), window})
	}
	return nil
}

func comparisonID(d Diff) digest {
	b, _ := json.Marshal([2]Side{d.Source, d.Target})
	return sha256.Sum256(b)
}

// A resume validates every past, uncertain and untouched window before any
// new data is sent. The ordinal and fingerprint chain cover the tenant-major
// grid. The cursor is the next start instant and resets at a tenant boundary.
func (r *relocation) checkWindow(i int, w interval, d Diff) (completed bool, err error) {
	if d.Excess != 0 {
		return false, errors.New("destination has excess occurrences")
	}
	s := r.state
	if s != nil && uint64(i) < s.Completed {
		if !d.Equal() {
			return false, errors.New("previously verified window changed")
		}
		r.checked++
		r.chain = verifiedChain(r.chain, w, d)
		return true, nil
	}
	if s != nil && uint64(i) == s.Completed {
		if err := r.checkResume(w, d); err != nil {
			return false, err
		}
		if s.Pending != nil {
			return false, nil
		}
	}
	if d.Target.Count != 0 {
		return false, errors.New("destination window is populated outside this checkpoint, use a fresh pool or resume the matching job")
	}
	return false, nil
}

// scan performs the complete, read-only plan pass, or the independent
// full-range verification after applying it. The source plan deliberately
// excludes live destination data so it survives progress and lost replies.
func (r *relocation) scan(ctx context.Context, final bool) (string, error) {
	source, target := make(map[logdata.Tenant]bool), make(map[logdata.Tenant]bool)
	h := sha256.New()
	enc := json.NewEncoder(h)
	if err := enc.Encode([]any{"ovmigrate-rebalance-v1", r.config.job(), r.topology, r.all, r.tenants}); err != nil {
		return "", err
	}
	err := r.each(ctx, func(i int, t logdata.Tenant, w interval) error {
		index, d, err := r.inventory(ctx, w)
		if err != nil {
			return err
		}
		index.close()
		if d.Source.Count > 0 {
			source[t] = true
		}
		if d.Target.Count > 0 {
			target[t] = true
		}
		if err := enc.Encode([]any{t, w.start, w.end, d.Source}); err != nil {
			return err
		}
		if final {
			if !d.Equal() {
				return errors.New("final verification differs from source")
			}
			return nil
		}
		if !r.config.Write {
			status := "equal"
			if !d.Equal() {
				status = "different"
			}
			return r.emit(t, rebalanceWindow(w, d, status))
		}
		done, err := r.checkWindow(i, w, d)
		if err != nil {
			return err
		}
		if done {
			return r.emit(t, rebalanceWindow(w, d, "rechecked"))
		}
		r.expected[i] = comparisonID(d)
		if d.Missing > 0 {
			r.needs[t] = true
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	if s := r.state; !final && s != nil {
		if s.Completed != r.checked || s.Chain != r.chain || (s.Completed == uint64(r.total) && (s.Cursor != r.fullRange().end || s.Pending != nil)) {
			return "", errors.New("checkpoint does not match verified history")
		}
	}
	if err := r.confirmTenants(ctx, r.source, source); err != nil {
		return "", fmt.Errorf("source tenant inventory: %w", err)
	}
	if err := r.confirmTenants(ctx, r.target, target); err != nil {
		return "", fmt.Errorf("destination tenant inventory: %w", err)
	}
	if err := r.topology.check(ctx, &r.job); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func (r *relocation) apply(ctx context.Context) error {
	// Confirm the writer covers every needed tenant before the first batch.
	for _, t := range r.tenants {
		if r.needs[t] {
			r.target.tenant = t
			if err := r.target.send(ctx, nil, 0); err != nil {
				return fmt.Errorf("tenant %s writer preflight: %w", t, err)
			}
		}
	}
	r.preflight = true
	return r.each(ctx, func(i int, t logdata.Tenant, w interval) error {
		if uint64(i) < r.state.Completed {
			return nil
		}
		index, d, err := r.inventory(ctx, w)
		if err != nil {
			return err
		}
		defer index.close()
		if comparisonID(d) != r.expected[i] {
			return errors.New("source or destination changed after preflight")
		}
		if err := r.checkResume(w, d); err != nil {
			return err
		}
		result := rebalanceWindow(w, d, "equal")
		if d.Missing > 0 {
			if err := r.topology.check(ctx, &r.job); err != nil {
				return err
			}
			if err := r.transfer(ctx, w, index, &result); err != nil {
				result.Status = "failed"
				return errors.Join(err, r.emit(t, result))
			}
			result.Status = "copied"
		}
		next := w.end
		if next == r.fullRange().end && i+1 < r.total {
			next = r.fullRange().start
		}
		if err := r.state.advance(w, d, next); err != nil {
			return fmt.Errorf("checkpoint completion: %w", err)
		}
		r.chain = verifiedChain(r.chain, w, d)
		r.checked++
		return r.emit(t, result)
	})
}

// Rebalance reads the requested historical range through the two frontends.
// A fresh write requires a reviewed source plan and empty target scope.
// A resume rechecks the whole plan and reconciles any in-flight batch.
// Neither operation changes the old cluster or switches consumers.
func Rebalance(ctx context.Context, c RebalanceConfig, get func(string) string, report func(RebalanceReport) error) (RebalanceSummary, error) {
	var r relocation
	if err := c.prepare(); err != nil {
		return r.result, err
	}
	if get == nil {
		get = func(string) string { return "" }
	}
	r.config, r.report, r.all, r.tenants = c.Config, report, c.All, c.Tenants
	source, err := connect(c.SourceURL, logdata.Tenant{}, c.Timeout, sourceEnv, get)
	if err != nil {
		return r.result, fmt.Errorf("source configuration: %w", err)
	}
	defer source.http.CloseIdleConnections()
	target, err := connect(c.DestinationURL, logdata.Tenant{}, c.Timeout, destinationEnv, get)
	if err != nil {
		return r.result, fmt.Errorf("destination configuration: %w", err)
	}
	defer target.http.CloseIdleConnections()
	source.requireScope = true
	target.requireScope = true
	r.source, r.target = source, target
	if c.Resume {
		r.state, err = openBoundJournal(c.Config, c.PlanSHA256)
		if err != nil {
			return r.result, err
		}
		defer r.state.close()
	}
	if err := r.discover(ctx); err != nil {
		return r.result, err
	}
	plan, err := r.scan(ctx, false)
	r.result.SourceScope, r.result.DestinationScope = source.scopeType, target.scopeType
	if err != nil {
		return r.result, err
	}
	if c.PlanSHA256 != "" && c.PlanSHA256 != plan {
		return r.result, errors.New("source history, tenant selection, topology or settings differ from the reviewed plan")
	}
	r.result.PlanSHA256 = plan
	if !c.Write {
		return r.result, nil
	}
	if !c.Resume {
		r.state, err = openBoundJournal(c.Config, plan)
		if err != nil {
			return r.result, err
		}
		defer r.state.close()
	}
	if r.state.Completed < uint64(r.total) {
		if err := r.apply(ctx); err != nil {
			return r.result, err
		}
		after, err := r.scan(ctx, true)
		if err != nil {
			return r.result, fmt.Errorf("verify all tenant windows: %w", err)
		}
		if after != plan {
			return r.result, errors.New("source history changed during relocation")
		}
	}
	if r.state.Completed != uint64(r.total) || r.state.Cursor != c.End.UnixNano() || r.state.Pending != nil || r.state.Chain != r.chain || !r.result.Equal() {
		return r.result, errors.New("relocation did not reach a verified end state")
	}
	return r.result, nil
}
