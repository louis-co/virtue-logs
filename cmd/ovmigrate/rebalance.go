package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/migrate"
)

type rebalanceOptions struct {
	rebalance, quiesced, inventory bool
	plan, selection                string
	all                            bool
	tenants                        []logdata.Tenant
}

func (o *rebalanceOptions) register(fs *flag.FlagSet) {
	fs.BoolVar(&o.rebalance, "rebalance", false, "plan historical relocation between independent Open VLogs pools, see docs/rebalancing.md")
	fs.Func("tenants", "all for read-only -verify, or all or a comma-separated list of account:project pairs for -rebalance", func(v string) error {
		if o.selection != "" || v == "" {
			return errors.New("supply one explicit tenant selection")
		}
		o.selection = v
		return nil
	})
	fs.StringVar(&o.plan, "plan", "", "reviewed rebalance plan SHA-256, required for every rebalance write")
	fs.BoolVar(&o.quiesced, "quiesced", false, "confirm the rebalance source interval is frozen and this job is the only destination writer")
}

func (o *rebalanceOptions) validate(fs *flag.FlagSet, verify bool) error {
	set := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { set[f.Name] = true })
	if !o.rebalance {
		if verify && o.selection == "all" {
			o.inventory = true
			return validateInventoryFlags(set)
		}
		if set["tenants"] || set["plan"] || set["quiesced"] {
			return errors.New("use -verify -tenants all for read-only inventory or -rebalance for tenant selection, plans and quiescence")
		}
		return nil
	}
	if set["source-tenant"] || set["destination-tenant"] || set["reconcile"] {
		return errors.New("-rebalance uses -tenants and cannot be combined with tenant remapping or -reconcile")
	}
	if o.selection == "all" {
		o.all = true
		return nil
	}
	for part := range strings.SplitSeq(o.selection, ",") {
		id, err := tenant(strings.TrimSpace(part))
		if err != nil {
			return errors.New("-rebalance requires -tenants all or a list of numeric account:project pairs")
		}
		o.tenants = append(o.tenants, id)
	}
	return nil
}

func runRebalance(ctx context.Context, c options, get func(string) string, out, diagnostic io.Writer) int {
	mode := "rebalance-preview"
	if c.Write {
		mode = "rebalance-write"
	} else if c.verify {
		mode = "rebalance-verify"
	}
	enc := json.NewEncoder(out)
	report := func(w migrate.RebalanceReport) error {
		if c.json {
			return enc.Encode(struct {
				Type string `json:"type"`
				migrate.RebalanceReport
			}{"window", w})
		}
		d := w.Before
		_, err := fmt.Fprintf(out, "tenant=%s [%s, %s) %s source=%d destination=%d missing=%d excess=%d shadowed=%d acknowledged=%d\n",
			w.Tenant, w.Start, w.End, w.Status, d.Source.Count, d.Target.Count, d.Missing, d.Excess, d.Source.Shadows, w.Acknowledged)
		return err
	}
	summary, err := migrate.Rebalance(ctx, migrate.RebalanceConfig{
		Config: c.Config, All: c.all, Tenants: c.tenants, PlanSHA256: c.plan, Quiesced: c.quiesced,
	}, get, report)
	var outputErr error
	if c.json {
		outputErr = enc.Encode(struct {
			Type     string `json:"type"`
			Mode     string `json:"mode"`
			Complete bool   `json:"complete"`
			Equal    bool   `json:"equal"`
			migrate.RebalanceSummary
		}{"summary", mode, err == nil, err == nil && summary.Equal(), summary})
	} else {
		status := "equal"
		if err != nil {
			status = "incomplete"
		} else if !summary.Equal() {
			status = "different"
		}
		_, outputErr = fmt.Fprintf(out, "%s %s source_nodes=%d destination_nodes=%d tenants=%d windows=%d source=%d destination=%d missing=%d excess=%d acknowledged=%d\n",
			mode, status, summary.SourceNodes, summary.DestinationNodes, summary.Tenants, summary.Windows, summary.Source, summary.Destination, summary.Missing, summary.Excess, summary.Acknowledged)
		if err == nil && outputErr == nil {
			_, outputErr = fmt.Fprintln(out, "plan_sha256="+summary.PlanSHA256)
		}
	}
	if err = errors.Join(err, outputErr); err != nil {
		fmt.Fprintln(diagnostic, "ovmigrate:", err)
		return 1
	}
	if c.verify && !summary.Equal() {
		return 2
	}
	return 0
}
