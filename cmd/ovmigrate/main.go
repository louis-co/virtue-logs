// ovmigrate previews and reconciles immutable log windows.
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
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/louis-co/open-vlogs/internal/buildinfo"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/migrate"
	"github.com/louis-co/open-vlogs/internal/ql"
)

type options struct {
	migrate.Config
	live migrate.MirrorCheck
	rebalanceOptions
	replayOptions
	streamMapOptions
	verify, json, version bool
}

func tenant(raw string) (logdata.Tenant, error) {
	account, project, sep := strings.Cut(raw, ":")
	if account == "" || sep && project == "" {
		return logdata.Tenant{}, errors.New("expected a numeric account or account:project")
	}
	return logdata.ParseTenant(account, project)
}

func timestamp(raw string) (time.Time, error) {
	if v, ok := strings.CutSuffix(raw, "ns"); ok {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			return time.Unix(0, n).UTC(), nil
		}
	}
	if i := strings.IndexAny(raw, ".,"); i >= 0 {
		digits := 0
		for _, c := range raw[i+1:] {
			if c < '0' || c > '9' {
				break
			}
			digits++
		}
		if digits > 9 {
			return time.Time{}, errors.New("timestamp exceeds nanosecond precision")
		}
	}
	if v, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return v.UTC(), nil
	}
	return time.Time{}, errors.New("expected an RFC3339 timestamp or an integer with ns suffix")
}

func parse(args []string, get func(string) string, usage io.Writer) (options, error) {
	c := options{Config: migrate.Defaults()}
	fs := flag.NewFlagSet("ovmigrate", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.BoolVar(&c.version, "version", false, "print the build version")
	var a, b, from, to, window string
	fs.StringVar(&c.SourceURL, "source", "", "VictoriaLogs or Open VLogs base URL (or OVMIGRATE_SOURCE_URL)")
	fs.StringVar(&c.DestinationURL, "destination", "", "Open VLogs base URL (or OVMIGRATE_DESTINATION_URL)")
	fs.StringVar(&a, "source-tenant", "0:0", "source account:project")
	fs.StringVar(&b, "destination-tenant", "", "target account:project, defaults to source tenant")
	fs.StringVar(&from, "start", "", "inclusive RFC3339 timestamp or Unix nanoseconds with ns suffix")
	fs.StringVar(&to, "end", "", "exclusive RFC3339 timestamp or Unix nanoseconds with ns suffix")
	fs.StringVar(&window, "window", c.Window.String(), "maximum interval per independent comparison")
	fs.DurationVar(&c.Timeout, "timeout", c.Timeout, "per-request timeout, including streaming reads")
	fs.IntVar(&c.IndexRows, "index-rows", c.IndexRows, "distinct hashes per in-memory run before spill")
	fs.IntVar(&c.BatchRows, "batch-rows", c.BatchRows, "maximum rows per POST, 1..1000")
	fs.IntVar(&c.Examples, "examples", c.Examples, "maximum mismatched hash examples per window, 0..100")
	fs.StringVar(&c.TempDir, "temp-dir", "", "scratch directory for anonymous fingerprint files")
	fs.StringVar(&c.StatePath, "state", c.StatePath, "durable checkpoint path for write mode")
	fs.BoolVar(&c.Write, "write", false, "copy missing rows after per-window checks, then verify")
	fs.BoolVar(&c.Resume, "resume", false, "reconcile and continue an existing write checkpoint")
	fs.BoolVar(&c.Reconcile, "reconcile", false, "recover a quiet historical window while retaining destination-only rows (read-only unless -write)")
	fs.BoolVar(&c.RequireSourceScope, "require-source-scope", false, "require Open VLogs full-tenant scope confirmation on the source")
	fs.BoolVar(&c.AllowDeletionMarkers, "allow-deletion-markers", false, "accept verified VictoriaLogs v1.57.0 source markers in quiet historical windows with full message visibility, see docs/deletion-markers.md")
	fs.Int64Var(&c.StageLimit, "stage-limit", c.StageLimit, "maximum encrypted scratch bytes per write window")
	fs.StringVar(&c.live.RelayURL, "check-mirror", "", "ovagent base URL for a bounded dual-write check, flushes receivers and temporarily holds delivery of new packets")
	fs.DurationVar(&c.live.Hold, "mirror-hold", 45*time.Second, "automatic delivery resume deadline for -check-mirror, 1s to 5m")
	c.rebalanceOptions.register(fs)
	c.replayOptions.register(fs)
	c.streamMapOptions.register(fs)
	fs.BoolVar(&c.verify, "verify", false, "read-only comparison, exit 2 on differences or, with -reconcile, missing source rows")
	fs.BoolVar(&c.json, "json", false, "emit one JSON report per window, replay request or stream lookup and a final summary")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(usage, "Usage: ovmigrate -source URL -destination URL -start UTC -end UTC [options]")
			fmt.Fprintln(usage, "       ovmigrate -source URL -destination URL -start UTC -end UTC -verify -tenants all [-json]")
			fmt.Fprintln(usage, "       ovmigrate -source URL -destination URL -replay-queries FILE [-timeout DURATION] [-json]")
			fmt.Fprintln(usage, "       ovmigrate -source URL -destination URL -source-tenant A:P [-destination-tenant A:P] -start UTC -end UTC -map-stream-id ID [-map-stream-id ID ...] [-json]")
			fmt.Fprintln(usage, "Default mode is read-only. Supply credentials through the environment. See docs/migration.md.")
			fs.SetOutput(usage)
			fs.PrintDefaults()
			return c, flag.ErrHelp
		}
		return c, errors.New("invalid flag or value, see -help")
	}
	if fs.NArg() != 0 {
		return c, errors.New("unexpected positional arguments")
	}
	if err := c.replayOptions.validate(fs); err != nil {
		return c, err
	}
	if err := c.streamMapOptions.validate(fs, a); err != nil {
		return c, err
	}
	if c.version && c.selection == "" {
		return c, nil
	}
	if err := c.rebalanceOptions.validate(fs, c.verify); err != nil {
		return c, err
	}
	if c.AllowDeletionMarkers && (c.live.RelayURL != "" || c.rebalance || c.RequireSourceScope) {
		return c, errors.New("-allow-deletion-markers cannot be combined with -check-mirror, -rebalance or -require-source-scope")
	}
	if c.live.RelayURL != "" && (c.rebalance || c.verify || c.Write || c.Resume || c.Reconcile || c.RequireSourceScope) {
		return c, errors.New("-check-mirror cannot be combined with -verify, -write, -resume, -reconcile or -rebalance")
	}
	if c.verify && (c.Write || c.Resume) {
		return c, errors.New("-verify is read-only and cannot be combined with -write or -resume")
	}
	if c.SourceURL == "" {
		c.SourceURL = get("OVMIGRATE_SOURCE_URL")
	}
	if c.DestinationURL == "" {
		c.DestinationURL = get("OVMIGRATE_DESTINATION_URL")
	}
	timeoutFlag, holdFlag, mirrorFlag := false, false, false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "mirror-hold" {
			holdFlag = true
		}
		if f.Name == "check-mirror" {
			mirrorFlag = true
		}
		if f.Name == "timeout" {
			timeoutFlag = true
		}
	})
	if (holdFlag || mirrorFlag) && c.live.RelayURL == "" {
		return c, errors.New("specify -check-mirror with a relay URL")
	}
	if raw := get("OVMIGRATE_TIMEOUT"); !timeoutFlag && raw != "" {
		timeout, err := time.ParseDuration(raw)
		if err != nil {
			return c, errors.New("invalid OVMIGRATE_TIMEOUT duration")
		}
		c.Timeout = timeout
	}
	if c.SourceURL == "" || c.DestinationURL == "" {
		return c, errors.New("set both source and destination URLs")
	}
	if c.manifest != "" {
		return c, nil
	}
	var err error
	if c.SourceTenant, err = tenant(a); err != nil {
		return c, fmt.Errorf("source tenant: %w", err)
	}
	if b == "" {
		b = a
	}
	if c.DestinationTenant, err = tenant(b); err != nil {
		return c, fmt.Errorf("destination tenant: %w", err)
	}
	if c.Start, err = timestamp(from); err != nil {
		return c, fmt.Errorf("start: %w", err)
	}
	if c.End, err = timestamp(to); err != nil {
		return c, fmt.Errorf("end: %w", err)
	}
	if len(c.streamIDs) > 0 {
		return c, validateStreamWindow(c)
	}
	if c.Window, err = ql.Duration(window); err != nil {
		return c, errors.New("invalid window duration")
	}
	return c, nil
}

func execute(ctx context.Context, args []string, get func(string) string, out, diagnostic io.Writer) int {
	c, err := parse(args, get, diagnostic)
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		fmt.Fprintln(diagnostic, "ovmigrate:", err)
		return 1
	}
	if c.version {
		fmt.Fprintln(out, "ovmigrate", buildinfo.Version)
		return 0
	}
	if c.manifest != "" {
		return runReplay(ctx, c, get, out, diagnostic)
	}
	if len(c.streamIDs) > 0 {
		return runStreamMap(ctx, c, get, out, diagnostic)
	}
	if c.rebalance {
		return runRebalance(ctx, c, get, out, diagnostic)
	}
	if c.inventory {
		return runInventory(ctx, c, get, out, diagnostic)
	}
	mode := "preview"
	if c.live.RelayURL != "" {
		mode = "mirror"
	} else if c.Write {
		mode = "write"
	} else if c.verify {
		mode = "verify"
	}
	if c.Reconcile {
		mode = "reconcile-" + mode
	}
	enc := json.NewEncoder(out)
	report := func(r migrate.Report) error {
		if c.json {
			return enc.Encode(struct {
				Type string `json:"type"`
				migrate.Report
			}{"window", r})
		}
		d := r.Before
		if _, err := fmt.Fprintf(out, "[%s, %s) %s  source=%d destination=%d missing=%d excess=%d shadowed=%d\n", r.Start, r.End, r.Status, d.Source.Count, d.Target.Count, d.Missing, d.Excess, d.Source.Shadows); err != nil {
			return err
		}
		if c.AllowDeletionMarkers {
			if _, err := fmt.Fprintf(out, "  source_deletion_markers=%d\n", d.Source.Markers); err != nil {
				return err
			}
		}
		for _, gap := range d.Gaps {
			if _, err := fmt.Fprintf(out, "  row %s  source=%d destination=%d\n", gap.Hash, gap.Source, gap.Target); err != nil {
				return err
			}
		}
		if plan := d.Recovery; plan != nil {
			if _, err := fmt.Fprintf(out, "  present=%d expected_destination=%d expected_sha256=%s excess_sha256=%s\n", plan.Present, plan.Expected, plan.ExpectedSHA256, plan.ExcessSHA256); err != nil {
				return err
			}
			for _, group := range []struct {
				name string
				gaps []migrate.Gap
			}{{"missing", plan.MissingExamples}, {"excess", plan.ExcessExamples}} {
				for _, gap := range group.gaps {
					if _, err := fmt.Fprintf(out, "  %s row %s  source=%d destination=%d\n", group.name, gap.Hash, gap.Source, gap.Target); err != nil {
						return err
					}
				}
			}
		}
		if d := r.After; d != nil {
			_, err := fmt.Fprintf(out, "  acknowledged=%d readback=%d missing=%d excess=%d\n", r.Acknowledged, d.Target.Count, d.Missing, d.Excess)
			return err
		}
		return nil
	}
	run := migrate.Run
	if c.live.RelayURL != "" {
		run = c.live.Run
	}
	summary, err := run(ctx, c.Config, get, report)
	var outputErr error
	if c.json {
		outputErr = enc.Encode(struct {
			Type     string `json:"type"`
			Mode     string `json:"mode"`
			Complete bool   `json:"complete"`
			Equal    bool   `json:"equal"`
			Covered  bool   `json:"covered"`
			migrate.Summary
		}{"summary", mode, err == nil, err == nil && summary.Equal(), err == nil && summary.Covered(), summary})
	} else {
		status := "equal"
		if err != nil {
			status = "incomplete"
		} else if c.Reconcile && summary.Covered() && summary.Excess > 0 {
			status = "covered_with_excess"
		} else if !summary.Equal() {
			status = "different"
		}
		_, outputErr = fmt.Fprintf(out, "%s %s -> %s  %s  windows=%d source=%d destination=%d missing=%d excess=%d acknowledged=%d\n", mode, summary.SourceTenant, summary.DestinationTenant, status, summary.Windows, summary.Source, summary.Destination, summary.Missing, summary.Excess, summary.Acknowledged)
		if c.AllowDeletionMarkers && outputErr == nil {
			_, outputErr = fmt.Fprintf(out, "  source_deletion_markers=%d\n", summary.Markers)
		}
		if m := summary.Mirror; m != nil && outputErr == nil {
			_, outputErr = fmt.Fprintf(out, "  initial_pending_packets=%d buffered_rows=%d released=%t source_scope=%s destination_scope=%s\n", m.Draining, m.Buffered, m.Released, summary.SourceScope, summary.DestinationScope)
		}
		if summary.Mirror == nil && outputErr == nil {
			_, outputErr = fmt.Fprintf(out, "  covered=%t equal=%t source_scope=%s destination_scope=%s\n", err == nil && summary.Covered(), err == nil && summary.Equal(), summary.SourceScope, summary.DestinationScope)
		}
	}
	if err := errors.Join(err, outputErr); err != nil {
		fmt.Fprintln(diagnostic, "ovmigrate:", err)
		return 1
	}
	if (c.verify || c.live.RelayURL != "") && (!summary.Covered() || !c.Reconcile && !summary.Equal()) {
		return 2
	}
	return 0
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := execute(ctx, os.Args[1:], os.Getenv, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}
