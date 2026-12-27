package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/louis-co/open-vlogs/internal/migrate"
)

// Require explicit read-only mode. Even a false write flag or an explicit
// zero tenant is ambiguous when verifying a complete inventory.
func validateInventoryFlags(set map[string]bool) error {
	for k := range set {
		switch k {
		case "source", "destination", "start", "end", "verify", "tenants", "require-source-scope", "window", "timeout", "index-rows", "examples", "temp-dir", "json":
		default:
			return errors.New("-verify -tenants all accepts only read-only comparison options and no tenant overrides")
		}
	}
	return nil
}

func runInventory(ctx context.Context, c options, get func(string) string, out, diag io.Writer) int {
	enc := json.NewEncoder(out)
	report := func(w migrate.InventoryReport) error {
		if c.json {
			return enc.Encode(struct {
				Type string `json:"type"`
				migrate.InventoryReport
			}{"window", w})
		}
		d := w.Before
		_, err := fmt.Fprintf(out, "tenant=%s [%s, %s) %s source=%d destination=%d missing=%d excess=%d shadowed=%d\n", w.Tenant, w.Start, w.End, w.Status, d.Source.Count, d.Target.Count, d.Missing, d.Excess, d.Source.Shadows)
		if err != nil {
			return err
		}
		for _, gap := range d.Gaps {
			if _, err := fmt.Fprintf(out, "  row %s source=%d destination=%d\n", gap.Hash, gap.Source, gap.Target); err != nil {
				return err
			}
		}
		return nil
	}
	s, err := migrate.VerifyInventory(ctx, c.Config, get, report)
	equal := err == nil && s.Equal()
	var writeErr error
	if c.json {
		writeErr = enc.Encode(struct {
			Type     string `json:"type"`
			Mode     string `json:"mode"`
			Complete bool   `json:"complete"`
			Equal    bool   `json:"equal"`
			migrate.InventorySummary
		}{"summary", "inventory", err == nil, equal, s})
	} else {
		_, writeErr = fmt.Fprintf(out, "inventory complete=%t equal=%t candidates=%d source_tenants=%d destination_tenants=%d missing_tenants=%d excess_tenants=%d windows=%d source=%d destination=%d missing=%d excess=%d\n", err == nil, equal, s.Candidates, s.SourceTenants, s.DestinationTenants, s.MissingTenants, s.ExcessTenants, s.Windows, s.Source, s.Destination, s.Missing, s.Excess)
	}
	if writeErr != nil {
		fmt.Fprintln(diag, "ovmigrate: cannot write inventory summary")
		return 1
	}
	if err != nil {
		fmt.Fprintln(diag, "ovmigrate:", err)
		return 1
	}
	if !equal {
		return 2
	}
	return 0
}
