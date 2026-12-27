// Command steady measures paired paced or unpaced ingestion into fresh
// local stores. See docs/steady-benchmark.md for the measurement boundaries.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"syscall"
	"time"

	"github.com/louis-co/open-vlogs/tests/performance/internal/benchserver"
)

type config struct {
	Corpus          string        `json:"-"`
	QueryRuns       int           `json:"query_runs,omitempty"`
	Binary          string        `json:"-"`
	Reference       string        `json:"-"`
	Rows            int           `json:"rows"`
	Batch           int           `json:"batch"`
	Rate            int           `json:"offered_rows_per_second"`
	Writers         int           `json:"writers"`
	CPUs            int           `json:"gomaxprocs"`
	Seed            uint64        `json:"seed"`
	Start           time.Time     `json:"first_event"`
	Step            time.Duration `json:"event_spacing_ns"`
	IncludeBuffered bool          `json:"include_buffered"`
	ReferenceFirst  bool          `json:"reference_first"`
	MinFree         uint64        `json:"min_free_bytes"`
}

func options(args []string) (config, error) {
	var c config
	fs := flag.NewFlagSet("steady", flag.ContinueOnError)
	fs.StringVar(&c.Binary, "binary", "bin/open-vlogs", "trusted local Open VLogs executable")
	fs.StringVar(&c.Reference, "reference", os.Getenv("OPEN_VLOGS_TEST_REFERENCE_BINARY"), "trusted local VictoriaLogs v1.57.0 or v1.56.0 executable")
	fs.StringVar(&c.Corpus, "upstream", "", "NDJSON fixture file (same or longer prefix), or - to stage exactly -rows lines from stdin")
	fs.IntVar(&c.QueryRuns, "query-runs", 0, "warm repetitions per upstream query (default 11 for upstream only)")
	fs.IntVar(&c.Rows, "rows", 1200000, "events per server")
	fs.IntVar(&c.Batch, "batch", 1000, "events per POST")
	fs.IntVar(&c.Rate, "rate", 120000, "offered rows/s, zero runs without pacing")
	fs.IntVar(&c.Writers, "writers", 8, "concurrent HTTP senders")
	fs.IntVar(&c.CPUs, "cpus", 8, "GOMAXPROCS for each server and the driver")
	fs.Uint64Var(&c.Seed, "seed", 20261225, "workload seed")
	fs.DurationVar(&c.Step, "event-step", 10*time.Microsecond, "event-time spacing independent of pacing")
	fs.BoolVar(&c.IncludeBuffered, "include-buffered", false, "measure a separate volatile Open VLogs arm")
	fs.BoolVar(&c.ReferenceFirst, "reference-first", false, "measure VictoriaLogs first")
	guard := fs.Uint64("min-free-gib", 3, "abort if disk headroom falls below this many GiB (minimum 3)")
	if err := fs.Parse(args); err != nil {
		return c, err
	}
	if fs.NArg() != 0 || c.Binary == "" || c.Reference == "" {
		return c, errors.New("provide trusted local -binary and -reference executables")
	}
	if c.Rows < totalStreams || c.Rows > 25000000 || c.Batch < 32 || c.Batch > 8192 || c.Rate < 0 || c.Rate > 10000000 || c.Writers < 1 || c.Writers > 64 || c.CPUs < 1 || c.CPUs > 128 || *guard < 3 || *guard > 1<<20 {
		return c, errors.New("argument outside supported range, see docs/steady-benchmark.md")
	}
	buffers := queueDepthLimit + 2
	if c.Corpus != "" {
		buffers = 2
		if c.QueryRuns == 0 {
			c.QueryRuns = 11
		}
		if c.QueryRuns < 1 || c.QueryRuns > 101 {
			return c, errors.New("query runs must be between 1 and 101")
		}
		var overridden string
		fs.Visit(func(f *flag.Flag) {
			if f.Name == "seed" || f.Name == "event-step" {
				overridden = f.Name
			}
		})
		if overridden != "" {
			return c, fmt.Errorf("-%s is fixed for the upstream fixture", overridden)
		}
		c.Seed, c.Step = 1, time.Millisecond
	} else if c.QueryRuns != 0 {
		return c, errors.New("-query-runs needs -upstream")
	}
	if c.Rows < c.Writers*c.Batch || int64(c.Writers)*int64(buffers)*int64(c.Batch)*maxRowBuffer > 256<<20 {
		return c, errors.New("allow at least one full batch per writer and at most 256 MiB for producer buffers")
	}
	if c.Step < time.Nanosecond || c.Step > 24*time.Hour/time.Duration(c.Rows) || (c.Rate > 0 && float64(c.Rows)/float64(c.Rate) > 3600) {
		return c, errors.New("allow up to 24 hours of event time and one hour of paced writes")
	}
	c.Start = time.Date(2024, 1, 2, 0, 0, 0, 123000, time.UTC)
	c.MinFree = *guard << 30
	return c, nil
}

type arm struct {
	Target        benchserver.Target      `json:"target"`
	Writes        writeReport             `json:"writes"`
	Meter         liveDiskReport          `json:"during_ingest"`
	AfterStop     diskSnapshot            `json:"after_shutdown"`
	Process       benchserver.Usage       `json:"ingest_process"`
	VerifyProcess benchserver.Usage       `json:"verification_process"`
	Queries       map[string]*queryTiming `json:"queries,omitempty"`
	Verification  audit                   `json:"after_restart"`
}

type report struct {
	Source *sourceInfo `json:"input,omitempty"`
	Schema string      `json:"schema"`
	OS     string      `json:"os"`
	Arch   string      `json:"arch"`
	Go     string      `json:"go"`
	Config config      `json:"config"`
	Arms   []arm       `json:"arms"`
	Valid  bool        `json:"valid"`
	Error  string      `json:"error,omitempty"`
}

func (a *arm) measure(parent context.Context, root string, c config, w *workloadSpec) (err error) {
	dir, err := os.MkdirTemp(root, "store-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(dir)) }()
	if _, err = checkMinFreeSpace(dir, c.MinFree, freeDiskBytes); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	start := func() (*benchserver.Server, error) {
		return benchserver.Start(ctx, a.Target, dir, c.CPUs, c.Writers, 5*time.Second)
	}
	s, err := start()
	if err != nil {
		return err
	}
	data := filepath.Join(dir, "data")
	meter := startDiskMonitor(ctx, cancel, dir, data, c.MinFree, 250*time.Millisecond, freeDiskBytes)
	a.Writes, err = send(ctx, s, w, c)
	var stopErr, diskErr error
	a.Process, stopErr = s.Stop()
	a.Writes.finish()
	a.Meter, diskErr = meter.stop()
	if err = errors.Join(err, stopErr, diskErr); err != nil {
		return err
	}
	a.AfterStop, err = snapshotDir(data, false)
	if err != nil {
		return err
	}
	if a.AfterStop.DataBytes <= 0 {
		return errors.New("shutdown left no data")
	}
	a.AfterStop.annotate(c.Rows, a.Writes.InputBytes)
	if _, err = checkMinFreeSpace(dir, c.MinFree, freeDiskBytes); err != nil {
		return err
	}
	s, err = start()
	if err != nil {
		return err
	}
	meter = startDiskMonitor(ctx, cancel, dir, data, c.MinFree, 250*time.Millisecond, freeDiskBytes)
	if w.corpus != nil {
		err = a.verifyCorpus(ctx, s, w, c.QueryRuns)
	} else {
		a.Verification, err = verify(ctx, s, w)
	}
	a.VerifyProcess, stopErr = s.Stop()
	_, diskErr = meter.stop()
	return errors.Join(err, stopErr, diskErr)
}

func (r *report) run(ctx context.Context) (err error) {
	c := r.Config
	root, err := os.MkdirTemp("", "open-vlogs-steady-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(root)) }()
	candidate, err := benchserver.Identify(ctx, root, c.Binary, false)
	if err != nil {
		return err
	}
	ref, err := benchserver.Identify(ctx, root, c.Reference, true)
	if err != nil {
		return err
	}
	targets := []benchserver.Target{candidate, ref}
	if c.ReferenceFirst {
		targets[0], targets[1] = targets[1], targets[0]
	}
	if c.IncludeBuffered {
		candidate.Label, candidate.Durability = "open-vlogs-buffered", "buffered"
		targets = append(targets, candidate)
	}
	spec := newWorkload(c)
	if c.Corpus != "" {
		var f *os.File
		if c.Corpus == "-" {
			f, err = os.CreateTemp(root, "replay-*")
		} else {
			f, err = os.Open(c.Corpus)
		}
		if err != nil {
			return err
		}
		defer f.Close()
		if c.Corpus == "-" {
			cancelRead := context.AfterFunc(ctx, func() { _ = os.Stdin.Close() })
			err = spec.indexCorpus(ctx, os.Stdin, f, c.MinFree)
			cancelRead()
		} else {
			err = spec.loadCorpus(ctx, f)
		}
		if err != nil {
			return err
		}
		r.Schema = "open-vlogs-upstream-v1"
		r.Source = &spec.corpus.info
	}
	for _, target := range targets {
		fmt.Fprintln(os.Stderr, "Replaying", target.Label, c.Rows, "rows")
		a := arm{Target: target}
		err = a.measure(ctx, root, c, spec)
		r.Arms = append(r.Arms, a)
		if err != nil {
			return fmt.Errorf("%s: %w", target.Label, err)
		}
		first := &r.Arms[0].Writes
		if a.Writes.Fingerprint != first.Fingerprint || a.Writes.InputBytes != first.InputBytes {
			return errors.New("input bytes differed between servers")
		}
		fmt.Fprintf(os.Stderr, "Verified %d rows, %.0f acknowledged/s, %.0f through shutdown/s, %.2f× compression\n", a.Verification.Rows+a.Verification.Timestamps, a.Writes.AckRate, a.Writes.ExitRate, a.AfterStop.CompressionRatio)
	}
	return nil
}

func execute() int {
	c, err := options(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	runtime.GOMAXPROCS(c.CPUs)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	r := report{Schema: "open-vlogs-steady-v1", Config: c, OS: runtime.GOOS, Arch: runtime.GOARCH, Go: runtime.Version()}
	err = r.run(ctx)
	r.Valid = err == nil
	if err != nil {
		r.Error = err.Error()
		fmt.Fprintln(os.Stderr, err)
	}
	if err := json.NewEncoder(os.Stdout).Encode(r); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if !r.Valid {
		return 1
	}
	return 0
}
func main() { os.Exit(execute()) }
