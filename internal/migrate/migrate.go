package migrate

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

const (
	sourceEnv      = "OVMIGRATE_SOURCE_"
	destinationEnv = "OVMIGRATE_DESTINATION_"
	maxBatchBytes  = 2 << 20
)

// Config identifies exactly one tenant pair and a fixed [start,end) range.
// Passwords and bearer credentials are only read via the lookup passed to Run.
type Config struct {
	SourceURL, DestinationURL       string
	SourceTenant, DestinationTenant logdata.Tenant
	Start, End                      time.Time
	Window, Timeout                 time.Duration
	IndexRows, BatchRows, Examples  int
	StatePath, TempDir              string
	Write, Resume                   bool
	Reconcile, RequireSourceScope   bool
	AllowDeletionMarkers            bool
	StageLimit                      int64
}

func Defaults() Config {
	return Config{Window: 5 * time.Minute, Timeout: 2 * time.Minute, IndexRows: 65536, BatchRows: 512, Examples: 3, StatePath: "ovmigrate-state.json", StageLimit: 1 << 30}
}

func (c Config) validate() error {
	if !validInstant(c.Start) || !validInstant(c.End) || !c.Start.Before(c.End) {
		return errors.New("supply a valid, nonempty [start,end) interval in nanosecond timestamp range")
	}
	if c.Start.UnixNano() <= 0 && c.End.UnixNano() >= 0 {
		return errors.New("split around Unix epoch zero, which some query endpoints treat as an open boundary")
	}
	if c.Window <= 0 || c.Timeout <= 0 {
		return errors.New("window and timeout must be positive")
	}
	if c.Write && c.StageLimit <= 0 {
		return errors.New("staged writes require a positive staging byte limit")
	}
	if c.AllowDeletionMarkers && c.RequireSourceScope {
		return errors.New("-allow-deletion-markers requires an unmarked VictoriaLogs source and cannot be combined with -require-source-scope")
	}
	if c.End.After(time.Now()) {
		return errors.New("this mode requires a historical window ending in the past")
	}
	if c.BatchRows < 1 || c.BatchRows > 1000 || c.IndexRows < 1 || c.IndexRows > 1<<22 || c.Examples < 0 || c.Examples > 100 {
		return errors.New("batch rows must be 1..1000, index rows 1..4194304 and examples 0..100")
	}
	if c.Resume && !c.Write {
		return errors.New("-resume requires -write")
	}
	if c.Write && c.StatePath == "" {
		return errors.New("write mode requires a checkpoint path")
	}
	if c.Write && c.SourceURL == c.DestinationURL && c.SourceTenant == c.DestinationTenant {
		return errors.New("refusing to copy a tenant into itself")
	}
	return nil
}

func validInstant(t time.Time) bool { return !t.IsZero() && time.Unix(0, t.UnixNano()).Equal(t) }

type Report struct {
	Start        string `json:"start"`
	End          string `json:"end"`
	Status       string `json:"status"`
	Before       Diff   `json:"before"`
	Acknowledged uint64 `json:"acknowledged"`
	After        *Diff  `json:"after,omitempty"`
	StagedBytes  uint64 `json:"staged_native_bytes,omitempty"`
}

type Summary struct {
	SourceTenant      string        `json:"source_tenant,omitempty"`
	DestinationTenant string        `json:"destination_tenant,omitempty"`
	SourceScope       string        `json:"source_scope,omitempty"`
	DestinationScope  string        `json:"destination_scope,omitempty"`
	Windows           uint64        `json:"windows"`
	Source            uint64        `json:"source_rows"`
	Markers           uint64        `json:"source_deletion_markers,omitempty"`
	Destination       uint64        `json:"destination_rows"`
	Missing           uint64        `json:"missing"`
	Excess            uint64        `json:"excess"`
	Acknowledged      uint64        `json:"acknowledged"`
	Mirror            *MirrorReport `json:"mirror,omitempty"`
}

func (s Summary) Equal() bool   { return s.Missing == 0 && s.Excess == 0 }
func (s Summary) Covered() bool { return s.Missing == 0 }
func (s *Summary) add(r Report) {
	s.Windows++
	d := r.Before
	if r.After != nil {
		d = *r.After
	}
	s.Source += d.Source.Count
	s.Markers += d.Source.Markers
	s.Destination += d.Target.Count
	s.Missing += d.Missing
	s.Excess += d.Excess
	s.Acknowledged += r.Acknowledged
}

type job struct {
	config         Config
	source, target *endpoint
	state          *journal
	preflight      bool
	checked        uint64
	chain          string
}

func (j *job) inventory(ctx context.Context, w interval) (*inventory, Diff, error) {
	index := newInventory(j.config.IndexRows, j.config.TempDir)
	fail := func(err error) (*inventory, Diff, error) { index.close(); return nil, Diff{}, err }
	read := func(e *endpoint, source bool) (scanStats, error) {
		return e.read(ctx, w, j.target.tenant, func(row record) error { return index.add(ctx, row.key, source) })
	}
	a, err := read(j.source, true)
	if err != nil {
		return fail(fmt.Errorf("source query: %w", err))
	}
	b, err := read(j.target, false)
	if err != nil {
		return fail(fmt.Errorf("destination query: %w", err))
	}
	if err = index.finish(ctx); err != nil {
		return fail(err)
	}
	d, err := index.compare(ctx, j.config.Examples, j.config.Reconcile)
	if err != nil {
		return fail(err)
	}
	d.Source.Shadows = a.shadows
	d.Source.Markers, d.Source.MarkerDigest = a.markers, a.markerDigest
	d.Target.Shadows = b.shadows
	return index, d, nil
}

func (j *job) submit(ctx context.Context, report *Report, batch []byte, n int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	j.state.Pending.InFlight = uint64(n)
	if err := j.state.save(); err != nil {
		return fmt.Errorf("checkpoint before batch: %w", err)
	}
	if err := j.target.send(ctx, batch, n); err != nil {
		return fmt.Errorf("uncertain batch outcome, reconcile before retry: %w", err)
	}
	report.Acknowledged += uint64(n)
	j.state.Pending.Confirmed += uint64(n)
	j.state.Pending.InFlight = 0
	// The next saved state is the next batch's intent, or completion.
	// A crash in between leaves this last batch marked in flight.
	return nil
}

func (j *job) batches(ctx context.Context, w interval, index *inventory, report *Report, consume func([]byte, int) error) error {
	batch := make([]byte, 0, maxBatchBytes)
	n := 0
	var read, selected uint64
	flush := func() error {
		if n == 0 {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := consume(batch, n); err != nil {
			return err
		}
		selected += uint64(n)
		batch = batch[:0]
		n = 0
		return nil
	}
	stats, err := j.source.read(ctx, w, j.target.tenant, func(row record) error {
		read++
		send, err := index.consume(row.key)
		if err != nil {
			return err
		}
		if !send {
			return nil
		}
		if len(row.payload) > maxBatchBytes {
			return errors.New("encoded record exceeds the native batch limit")
		}
		if n >= j.config.BatchRows || len(batch)+len(row.payload) > maxBatchBytes {
			if err := flush(); err != nil {
				return err
			}
		}
		batch = append(batch, row.payload...)
		n++
		return nil
	})
	if err != nil {
		return err
	}
	if read != report.Before.Source.Count || stats.markers != report.Before.Source.Markers || stats.markerDigest != report.Before.Source.MarkerDigest {
		return errChanged
	}
	if err := flush(); err != nil {
		return err
	}
	if selected != report.Before.Missing {
		return errors.New("selected occurrence count differs from planned copies")
	}
	return nil
}

func (j *job) checkResume(w interval, d Diff) error {
	p := j.state.Pending
	if w.start != j.state.Cursor {
		return errors.New("checkpoint cursor is off the configured window grid")
	}
	if j.checked != j.state.Completed || j.chain != j.state.Chain {
		return errors.New("previously verified history changed or checkpoint is corrupt")
	}
	if p == nil {
		return nil
	}
	if p.Source != d.Source {
		return errors.New("source changed in the interrupted window")
	}
	if p.Recovery != nil && *p.Recovery != d.Recovery.identity() {
		return errors.New("expected content or destination-only occurrences changed in the interrupted window")
	}
	minimum := p.Initial.Count + p.Confirmed
	if d.Target.Count < minimum || d.Target.Count > minimum+p.InFlight {
		return errors.New("destination changed outside the interrupted batch")
	}
	if d.Target.Count == p.Initial.Count && d.Target.Digest != p.Initial.Digest {
		return errors.New("initial destination contents changed")
	}
	return nil
}

func (j *job) reconcile(ctx context.Context, w interval, r *Report) error {
	index, d, err := j.inventory(ctx, w)
	if err != nil {
		return err
	}
	defer index.close()
	r.Before = d
	if j.state == nil {
		if d.Recovery != nil && d.Missing > 0 {
			r.Status = "planned"
		} else if d.Recovery != nil && d.Excess > 0 {
			r.Status = "covered_with_excess"
		} else if d.Equal() {
			r.Status = "equal"
		} else {
			r.Status = "different"
		}
		return nil
	}
	// Re-read even completed windows. An old checkpoint copied next to an
	// empty or altered destination can never be mistaken for verification.
	if w.start < j.state.Cursor {
		if w.end > j.state.Cursor || d.Missing != 0 || d.Excess > 0 && !j.config.Reconcile {
			return errors.New("previously verified window changed, refusing to write")
		}
		j.checked++
		j.chain = verifiedChain(j.chain, w, d)
		r.Status = "rechecked"
		return nil
	}
	if err := j.checkResume(w, d); err != nil {
		return err
	}
	if d.Excess > 0 && !j.config.Reconcile {
		return errors.New("destination contains rows absent from source, refusing to write into this window")
	}
	if err := j.transfer(ctx, w, index, r); err != nil {
		return err
	}
	switch {
	case j.config.Reconcile && d.Missing > 0:
		r.Status = "repaired"
	case j.config.Reconcile && d.Excess > 0:
		r.Status = "covered_with_excess"
	case d.Missing > 0:
		r.Status = "copied"
	default:
		r.Status = "equal"
	}
	if err := j.state.complete(w, d); err != nil {
		return fmt.Errorf("checkpoint completion: %w", err)
	}
	j.checked++
	j.chain = verifiedChain(j.chain, w, d)
	return nil
}

// transfer assumes the caller has validated the checkpoint and allowed
// destination contents. All write modes stage, recheck,
// submit and read back the exact missing occurrences through this path.
func (j *job) transfer(ctx context.Context, w interval, index *inventory, r *Report) error {
	d := r.Before
	recheck := d.Missing > 0 || d.Recovery != nil || j.config.AllowDeletionMarkers
	// Pin the inventory only after checkResume has validated any earlier
	// intent. Staging and final comparison can fail before submit ever runs.
	if recheck {
		j.state.Pending = &pending{Source: d.Source, Initial: d.Target}
		if d.Recovery != nil {
			id := d.Recovery.identity()
			j.state.Pending.Recovery = &id
		}
		if err := j.state.save(); err != nil {
			return fmt.Errorf("checkpoint before staging: %w", err)
		}
	}
	if d.Missing > 0 {
		if !j.preflight {
			if err := j.target.send(ctx, nil, 0); err != nil {
				return fmt.Errorf("destination writer preflight: %w", err)
			}
			j.preflight = true
		}
		submit := func(batch []byte, n int) error { return j.submit(ctx, r, batch, n) }
		if err := j.repair(ctx, w, index, r, submit); err != nil {
			return err
		}
		if r.Acknowledged != d.Missing {
			return errors.New("acknowledged occurrence count differs from planned copies")
		}
	}
	if recheck {
		index.close()
		final, after, err := j.inventory(ctx, w)
		if err != nil {
			return fmt.Errorf("post-write comparison: %w", err)
		}
		final.close()
		r.After = &after
		if after.Source != d.Source {
			return errChanged
		}
		if d.Recovery != nil {
			if err := confirmRecovery(d, after); err != nil {
				return err
			}
		} else if !after.Equal() {
			return errors.New("readback differs from source, check retention, ingest limits and write policies")
		}
	}
	return nil
}

// Run returns a summary of inspected windows. Any error means the summary
// is incomplete. A dry run with differences is successful, and sends no
// ingest requests, including preflights.
func Run(ctx context.Context, c Config, get func(string) string, report func(Report) error) (Summary, error) {
	return run(ctx, c, get, report, nil)
}

func run(ctx context.Context, c Config, get func(string) string, report func(Report) error, live *MirrorCheck) (summary Summary, err error) {
	summary = Summary{SourceTenant: c.SourceTenant.String(), DestinationTenant: c.DestinationTenant.String()}
	c.SourceURL = strings.TrimRight(c.SourceURL, "/")
	c.DestinationURL = strings.TrimRight(c.DestinationURL, "/")
	if err := c.validate(); err != nil {
		return summary, err
	}
	if get == nil {
		get = func(string) string { return "" }
	}
	source, err := connect(c.SourceURL, c.SourceTenant, c.Timeout, sourceEnv, get)
	if err != nil {
		return summary, fmt.Errorf("source configuration: %w", err)
	}
	defer source.http.CloseIdleConnections()
	target, err := connect(c.DestinationURL, c.DestinationTenant, c.Timeout, destinationEnv, get)
	if err != nil {
		return summary, fmt.Errorf("destination configuration: %w", err)
	}
	defer target.http.CloseIdleConnections()
	source.allowDeletionMarkers = c.AllowDeletionMarkers
	source.requireScope = c.RequireSourceScope
	target.requireScope = true
	if live != nil {
		control, openErr := live.open(c, get)
		if openErr != nil {
			return summary, openErr
		}
		defer control.http.CloseIdleConnections()
		if control.auth == source.auth || control.auth == target.auth || control.auth == source.writer || control.auth == target.writer {
			return summary, errors.New("mirror control requires a separate credential from both receivers")
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, live.Hold)
		defer cancel()
		summary.Mirror = &MirrorReport{}
		if err = control.begin(ctx, live.Hold, summary.Mirror); err != nil {
			return summary, err
		}
		defer func() {
			err = errors.Join(err, control.release(ctx, summary.Mirror))
		}()
		if err = control.drain(ctx); err != nil {
			return summary, err
		}
		if err = source.forceVisibility(ctx); err != nil {
			return summary, fmt.Errorf("source flush: %w", err)
		}
		if err = target.forceVisibility(ctx); err != nil {
			return summary, fmt.Errorf("destination flush: %w", err)
		}
	}
	job := job{config: c, source: source, target: target}
	if c.Write {
		job.state, err = openJournal(c)
		if err != nil {
			return summary, err
		}
		defer job.state.close()
	}
	end := c.End.UnixNano()
	for start := c.Start.UnixNano(); start < end; {
		if err := ctx.Err(); err != nil {
			return summary, err
		}
		// The interval never crosses epoch zero. Subtraction is safe even
		// at the signed-nanosecond boundary, addition uses a clamped span.
		w := interval{start, start + min(end-start, int64(c.Window))}
		r := Report{Start: logdata.FormatTime(start), End: logdata.FormatTime(w.end)}
		err := job.reconcile(ctx, w, &r)
		summary.SourceScope, summary.DestinationScope = source.scopeType, target.scopeType
		if err != nil {
			r.Status = "failed"
		}
		if r.Before.Source.Digest != "" {
			summary.add(r)
			if report != nil {
				if outErr := report(r); outErr != nil {
					return summary, errors.Join(err, outErr)
				}
			}
		}
		if err != nil {
			return summary, fmt.Errorf("%s: %w", w, err)
		}
		start = w.end
	}
	if live != nil && summary.Source == 0 && summary.Destination == 0 {
		return summary, errors.New("mirror check is inconclusive: both sides were empty")
	}
	if s := job.state; s != nil && (s.Completed != job.checked || s.Chain != job.chain || s.Pending != nil || s.Cursor != end) {
		return summary, errors.New("checkpoint does not match the verified history")
	}
	return summary, nil
}
