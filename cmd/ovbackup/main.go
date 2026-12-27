// Command ovbackup archives and restores immutable Open VLogs partitions.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"os/signal"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/louis-co/open-vlogs/internal/backup"
	"github.com/louis-co/open-vlogs/internal/buildinfo"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/retention"
)

const usage = `ovbackup create  -archive FILE [-snapshot DIR ... | -server URL -storageDataPath DIR]
ovbackup list    -archive FILE
ovbackup verify  -archive FILE [-sha256 HEX]
ovbackup restore -archive FILE -storageDataPath NEW-DIR [-dry-run] [-sha256 HEX]

Use COMMAND -help to see its flags. Existing destinations are never overwritten.
`

var byteLimit = regexp.MustCompile(`^[0-9]+(?:\.[0-9]+)?(?:B|[KMGT]i?B?)?$`)

func run(ctx context.Context, args []string, out, diagnostics io.Writer) error {
	if len(args) == 0 {
		fmt.Fprint(diagnostics, usage)
		return errors.New("expected a command")
	}
	cmd := args[0]
	switch cmd {
	case "-help", "--help", "help", "-h":
		_, err := fmt.Fprint(out, usage)
		return err
	case "version", "-version", "--version":
		_, err := fmt.Fprintln(out, "ovbackup", buildinfo.Version)
		return err
	case "create", "list", "verify", "restore":
	default:
		return errors.New("expected create, list, verify or restore")
	}
	fs := flag.NewFlagSet("ovbackup "+cmd, flag.ContinueOnError)
	fs.SetOutput(diagnostics)
	fs.Usage = func() { fmt.Fprint(diagnostics, usage); fs.PrintDefaults() }
	var opt backup.Options
	var source backup.Source
	var snapshots []string
	var useJSON bool
	fs.StringVar(&opt.Archive, "archive", "", "path to a local backup tar file")
	fs.StringVar(&opt.Prefix, "partitionPrefix", "", "select YYYY, YYYYMM or YYYYMMDD UTC")
	fs.BoolVar(&useJSON, "json", false, "write a JSON report")
	fs.Func("maxBytes", "cap selected payload size in bytes or units such as 20GiB", func(s string) error {
		if exact, err := strconv.ParseInt(s, 10, 64); err == nil && exact > 0 {
			opt.MaxBytes = exact
			return nil
		}
		n, ok := ql.Number(s)
		if !ok || !byteLimit.MatchString(s) || n < 1 || n > 1<<53 || math.Trunc(n) != n {
			return errors.New("expected a positive byte limit")
		}
		opt.MaxBytes = int64(n)
		return nil
	})
	fs.Func("retentionPeriod", "planned server retention for warnings only, default 7d (bare numbers and M are 31-day months)", retention.Set(&opt.Retention))
	if cmd == "restore" || cmd == "verify" {
		fs.StringVar(&opt.ExpectedSHA256, "sha256", "", "trusted whole-archive SHA-256 in lowercase hexadecimal")
	}
	if cmd == "create" || cmd == "restore" {
		fs.BoolVar(&opt.DryRun, "dry-run", false, "plan the operation without creating files or requesting new snapshots")
		fs.StringVar(&source.StorageDataPath, "storageDataPath", "", "local server storage root for create or nonexistent target for restore")
	}
	if cmd == "create" {
		fs.Func("snapshot", "existing snapshot directory, repeat once per day", func(s string) error {
			if s == "" {
				return errors.New("empty snapshot directory")
			}
			snapshots = append(snapshots, s)
			return nil
		})
		fs.StringVar(&source.URL, "server", "", "HTTP(S) origin of the local storage node")
		fs.StringVar(&source.BearerTokenEnv, "httpAuth.bearerTokenEnv", "", "environment variable supplying the server bearer token")
		fs.StringVar(&source.UsernameEnv, "httpAuth.usernameEnv", "", "environment variable supplying a Basic username")
		fs.StringVar(&source.PasswordEnv, "httpAuth.passwordEnv", "", "environment variable supplying a Basic password")
		fs.StringVar(&source.CAFile, "tlsCAFile", "", "trusted local server CA bundle")
		fs.StringVar(&source.ClientCertEnv, "tlsClientCertEnv", "", "environment variable supplying the PEM client certificate chain")
		fs.StringVar(&source.ClientKeyEnv, "tlsClientKeyEnv", "", "environment variable supplying the PEM client key")
		fs.DurationVar(&source.Timeout, "timeout", 2*time.Minute, "snapshot request timeout")
	}
	if err := fs.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}
	if opt.Archive == "" {
		return errors.New("-archive is required")
	}
	var report backup.Report
	var err error
	switch cmd {
	case "create":
		cfg := backup.CreateOptions{Options: opt, Snapshots: snapshots}
		if source.URL != "" {
			if source.StorageDataPath == "" {
				return errors.New("-server requires the server's local -storageDataPath")
			}
			if source.Timeout <= 0 {
				return errors.New("-timeout must be positive")
			}
			cfg.Source = &source
		} else if source != (backup.Source{Timeout: 2 * time.Minute}) {
			return errors.New("server connection options require -server")
		}
		report, err = backup.Create(ctx, cfg)
	case "list":
		report, err = backup.List(ctx, opt)
	case "verify":
		report, err = backup.Verify(ctx, opt)
	case "restore":
		report, err = backup.Restore(ctx, opt, source.StorageDataPath)
	}
	if err != nil {
		return err
	}
	if useJSON {
		return json.NewEncoder(out).Encode(report)
	}
	var text strings.Builder
	fmt.Fprintf(&text, "Open VLogs backup v%d", report.Version)
	if report.DryRun {
		text.WriteString("  dry run")
	}
	if report.Verified {
		text.WriteString("  payload verified")
	}
	if cmd == "list" {
		text.WriteString("  inventory only")
	}
	if !report.Created.IsZero() {
		fmt.Fprintf(&text, "  %s", report.Created.UTC().Format(time.RFC3339Nano))
	}
	text.WriteString("\n")
	if report.Created.IsZero() {
		for _, day := range report.Partitions {
			fmt.Fprintf(&text, "%s  pending snapshot\n", day.Day)
		}
	} else {
		for _, day := range report.Partitions {
			fmt.Fprintf(&text, "%s  rows=%d  files=%d  bytes=%d  snapshot=%s\n", day.Day, day.Rows, day.Files, day.Bytes, day.Snapshot)
			writeTenants(&text, day.Tenants)
		}
		fmt.Fprintf(&text, "Selected days=%d  rows=%d  bytes=%d  archive_bytes=%d\n", len(report.Partitions), report.Rows, report.Bytes, report.ArchiveBytes)
		writeTenants(&text, report.Tenants)
	}
	if report.SHA256 != "" {
		fmt.Fprintf(&text, "SHA256  %s\n", report.SHA256)
	}
	for _, warning := range report.Warnings {
		fmt.Fprintln(diagnostics, "Warning:", warning)
	}
	_, err = io.WriteString(out, text.String())
	return err
}

func writeTenants(out *strings.Builder, tenants []backup.TenantSummary) {
	if tenants != nil && len(tenants) == 0 {
		out.WriteString("  tenants=0\n")
	}
	for _, t := range tenants {
		fmt.Fprintf(out, "  tenant=%s  rows=%d\n", t.Tenant, t.Rows)
	}
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	cancel()
	if err != nil {
		fmt.Fprintln(os.Stderr, "ovbackup:", err)
		os.Exit(1)
	}
}
