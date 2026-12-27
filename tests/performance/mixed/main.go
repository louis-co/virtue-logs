// Command mixed runs a disposable paired HTTP benchmark.
// See docs/mixed-benchmark.md before interpreting results.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"syscall"
	"time"

	"github.com/louis-co/open-vlogs/tests/performance/internal/benchserver"
)

type config struct {
	Binary          string        `json:"-"`
	Reference       string        `json:"-"`
	Rows            int           `json:"live_rows"`
	Batch           int           `json:"batch_rows"`
	Writers         int           `json:"writers"`
	Readers         int           `json:"readers"`
	Queries         int           `json:"queries"`
	CPUs            int           `json:"gomaxprocs"`
	Duration        time.Duration `json:"offered_interval_ns"`
	Seed            uint64        `json:"seed"`
	Start           time.Time     `json:"event_start"`
	Step            time.Duration `json:"event_spacing_ns"`
	IncludeBuffered bool          `json:"include_buffered"`
	ReferenceFirst  bool          `json:"reference_first"`
	RequireLive     bool          `json:"require_live"`
}

func options(args []string) (config, error) {
	var c config
	fs := flag.NewFlagSet("mixed", flag.ContinueOnError)
	fs.StringVar(&c.Binary, "binary", "bin/open-vlogs", "trusted local Open VLogs executable")
	fs.StringVar(&c.Reference, "reference", os.Getenv("OPEN_VLOGS_TEST_REFERENCE_BINARY"), "trusted local VictoriaLogs v1.56.0 or v1.57.0 executable")
	fs.IntVar(&c.Rows, "rows", 12000, "measured events after a fixed 256-row baseline")
	fs.IntVar(&c.Batch, "batch", 250, "JSON Lines per write POST")
	fs.IntVar(&c.Writers, "writers", 2, "simultaneous write workers")
	fs.IntVar(&c.Readers, "readers", 2, "simultaneous query workers")
	fs.IntVar(&c.Queries, "queries", 200, "total query requests across the five families")
	fs.IntVar(&c.CPUs, "cpus", 2, "GOMAXPROCS per server and driver")
	fs.DurationVar(&c.Duration, "duration", 2*time.Second, "offered interval from the first wave to the last (0 for unpaced)")
	fs.Uint64Var(&c.Seed, "seed", 20261225, "synthetic workload seed")
	start := fs.String("start", "2024-01-02T00:00:00.000123Z", "first event time (RFC3339Nano)")
	fs.DurationVar(&c.Step, "event-step", 10*time.Millisecond, "event timestamp spacing")
	fs.BoolVar(&c.IncludeBuffered, "include-buffered", false, "add a separate Open VLogs arm with lossy RAM acknowledgments")
	fs.BoolVar(&c.ReferenceFirst, "reference-first", false, "measure VictoriaLogs first")
	fs.BoolVar(&c.RequireLive, "require-live", false, "require a query to observe new rows before the last write response")
	if err := fs.Parse(args); err != nil {
		return c, err
	}
	if fs.NArg() != 0 || c.Binary == "" || c.Reference == "" {
		return c, errors.New("supply -binary and -reference local executable paths")
	}
	stamp, err := time.Parse(time.RFC3339Nano, *start)
	if err != nil {
		return c, err
	}
	c.Start = stamp.UTC()
	if c.Rows < 1 || c.Rows > 500000 || c.Batch < 16 || c.Batch > 8192 ||
		c.Writers < 1 || c.Writers > 32 || c.Readers < 1 || c.Readers > 32 ||
		c.Queries < 2*len(families) || c.Queries > 100000 || c.CPUs < 1 || c.CPUs > 128 ||
		c.Duration < 0 || c.Duration > time.Hour || c.Step <= 0 || c.Step > time.Minute {
		return c, errors.New("parameter outside supported limits, see docs/mixed-benchmark.md")
	}
	if (c.Rows+c.Batch-1)/c.Batch < 2*c.Writers || c.Queries < 2*c.Readers {
		return c, errors.New("supply at least two waves for each worker pool")
	}
	span := time.Duration(c.Rows+baseline-1) * c.Step
	now := time.Now()
	if span > 7*24*time.Hour || c.Start.Before(now.AddDate(-19, 0, 0)) || c.Start.Add(span).After(now) {
		return c, errors.New("use up to seven days of timestamps within the last 19 years")
	}
	return c, nil
}

type arm struct {
	Target          benchserver.Target `json:"target"`
	Valid           bool               `json:"valid"`
	Errors          []string           `json:"errors,omitempty"`
	Warnings        []string           `json:"warnings,omitempty"`
	Mixed           mixedReport        `json:"mixed"`
	FlushedRows     int                `json:"count_after_flush"`
	VerifiedQueries int                `json:"exact_queries_after_flush"`
	RestoredRows    int                `json:"verified_rows_after_restart"`
	AuditMS         float64            `json:"restart_audit_ms"`
	DataBytes       int64              `json:"data_bytes_after_shutdown"`
	Server          benchserver.Usage  `json:"mixed_process"`
	Restart         benchserver.Usage  `json:"restart_process"`
}

type report struct {
	Schema string    `json:"schema"`
	Go     string    `json:"go"`
	OS     string    `json:"os"`
	Arch   string    `json:"arch"`
	Config config    `json:"config"`
	Input  inputInfo `json:"input"`
	Arms   []arm     `json:"arms"`
	Valid  bool      `json:"valid"`
}

func (a *arm) fail(step string, err error) {
	a.Errors = append(a.Errors, step+": "+err.Error())
}

func count(s *benchserver.Server, ctx context.Context, expected int) (int, error) {
	_, raw, err := s.Call(ctx, queryPath, benchserver.Form("* | stats count() n"))
	if err != nil {
		return 0, err
	}
	var result row
	if err = json.Unmarshal(raw, &result); err != nil {
		return 0, errors.New("expected a single count row")
	}
	got := number(result, "n")
	if got != expected {
		return got, fmt.Errorf("got %d rows, expected %d", got, expected)
	}
	return got, nil
}

func (f *fixture) warm(ctx context.Context, s *benchserver.Server) error {
	if _, _, err := s.Call(ctx, insertPath, f.seedBody); err != nil {
		return err
	}
	if _, _, err := s.Call(ctx, "/internal/force_flush", []byte{}); err != nil {
		return err
	}
	if _, err := count(s, ctx, baseline); err != nil {
		return err
	}
	_, raw, err := s.Call(ctx, queryPath, benchserver.Form(f.info.Queries["trace"]))
	if err != nil {
		return err
	}
	_, err = f.validate("trace", raw, nil)
	return err
}

func (f *fixture) measure(ctx context.Context, t benchserver.Target, root string) arm {
	// Keep stalled workers and cleanup bounded even at the maximum
	// request count. Each HTTP call has its own shorter deadline.
	ctx, cancel := context.WithTimeout(ctx, f.cfg.Duration+5*time.Minute)
	defer cancel()
	a := arm{Target: t}
	dir, err := os.MkdirTemp(root, "server-")
	if err != nil {
		a.fail("create store", err)
		return a
	}
	defer os.RemoveAll(dir)
	s, err := benchserver.Start(ctx, t, dir, f.cfg.CPUs, f.cfg.Writers+f.cfg.Readers, time.Second)
	if err != nil {
		a.fail("start", err)
		return a
	}
	if err := f.warm(ctx, s); err != nil {
		a.fail("baseline", err)
		a.Server, _ = s.Stop()
		return a
	}
	a.Mixed, err = f.mix(ctx, s)
	if err != nil {
		a.fail("mixed replay", err)
	}
	if a.Mixed.VisibleDuring == 0 {
		a.Warnings = append(a.Warnings, "no live rows observed by a population query before the last write response")
	}
	a.FlushedRows, err = count(s, ctx, f.upper.n)
	if err != nil {
		a.fail("flushed count", err)
	}
	for _, name := range families {
		_, raw, err := s.Call(ctx, queryPath, benchserver.Form(f.info.Queries[name]))
		if err == nil {
			_, err = f.validate(name, raw, nil)
		}
		if err != nil {
			a.fail("flushed "+name, err)
		} else {
			a.VerifiedQueries++
		}
	}
	a.Server, err = s.Stop()
	if err != nil {
		a.fail("stop", err)
		return a
	}
	err = filepath.WalkDir(filepath.Join(dir, "data"), func(_ string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.Type().IsRegular() {
			st, err := d.Info()
			if err != nil {
				return err
			}
			a.DataBytes += st.Size()
		}
		return nil
	})
	if err != nil {
		a.fail("store size", err)
	} else if a.DataBytes == 0 {
		a.fail("store size", errors.New("empty store after shutdown"))
	}
	restart := time.Now()
	s, err = benchserver.Start(ctx, t, dir, f.cfg.CPUs, f.cfg.Writers+f.cfg.Readers, time.Second)
	if err != nil {
		a.fail("restart", err)
		return a
	}
	_, err = s.Request(ctx, queryPath, benchserver.Form("*"), func(r io.Reader) error {
		var err error
		a.RestoredRows, err = f.audit(r)
		return err
	})
	a.AuditMS = ms(time.Since(restart))
	if err != nil {
		a.fail("restart audit", err)
	}
	a.Restart, err = s.Stop()
	if err != nil {
		a.fail("stop after audit", err)
	}
	a.Valid = len(a.Errors) == 0
	return a
}

func run(ctx context.Context, c config) (report, error) {
	root, err := os.MkdirTemp("", "ov-mixed-")
	if err != nil {
		return report{}, err
	}
	defer os.RemoveAll(root)
	candidate, err := benchserver.Identify(ctx, root, c.Binary, false)
	if err != nil {
		return report{}, err
	}
	reference, err := benchserver.Identify(ctx, root, c.Reference, true)
	if err != nil {
		return report{}, err
	}
	targets := []benchserver.Target{candidate, reference}
	if c.ReferenceFirst {
		targets[0], targets[1] = targets[1], targets[0]
	}
	if c.IncludeBuffered {
		candidate.Label, candidate.Durability = "open-vlogs-buffered", "buffered"
		targets = append(targets, candidate)
	}
	f, err := generate(c)
	if err != nil {
		return report{}, err
	}
	out := report{Schema: "open-vlogs-mixed-v1", Go: runtime.Version(), OS: runtime.GOOS, Arch: runtime.GOARCH, Config: c, Input: f.info, Valid: true}
	for _, t := range targets {
		fmt.Fprintln(os.Stderr, "Replaying", t.Label)
		a := f.measure(ctx, t, root)
		out.Arms = append(out.Arms, a)
		out.Valid = out.Valid && a.Valid
		if ctx.Err() != nil {
			out.Valid = false
			break
		}
	}
	return out, nil
}

func main() {
	cfg, err := options(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	runtime.GOMAXPROCS(cfg.CPUs)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	out, err := run(ctx, cfg)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(out); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if !out.Valid {
		fmt.Fprintln(os.Stderr, "invalid run, inspect each arm's errors")
		os.Exit(1)
	}
}
