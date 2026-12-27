package migrate

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/search"
)

const inventoryZeroID = `{"account_id":0,"project_id":0}`

func TestInventoryDiscoveryFailures(t *testing.T) {
	for name, body := range map[string]string{
		"null":            "null",
		"truncated":       "[" + inventoryZeroID,
		"trailing":        "[] []",
		"duplicate":       "[" + inventoryZeroID + "," + inventoryZeroID + "]",
		"missing project": `[{"account_id":0}]`,
		"null account":    `[{"account_id":null,"project_id":0}]`,
		"negative":        `[{"account_id":-1,"project_id":0}]`,
		"overflow":        `[{"account_id":0,"project_id":4294967296}]`,
		"ambiguous":       `[{"account_id":1,"account_id":0,"project_id":0}]`,
		"unknown field":   `[{"account_id":1,"project_id":0,"error":"sensitive"}]`,
		"partial":         "[]",
		"scoped":          "[]",
		"late error":      "[]",
		"oversize":        "[]" + strings.Repeat(" ", 8<<20),
		"too many":        "[" + strings.Repeat(inventoryZeroID+",", maxInventoryTenants) + inventoryZeroID + "]",
	} {
		t.Run(name, func(t *testing.T) {
			c := inventoryConfig(t)
			c.SourceURL = migrationServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch name {
				case "partial":
					w.Header().Set("VL-Partial-Response", "true")
				case "scoped":
					w.Header().Set("X-Open-VLogs-Query-Scope", "restricted")
				case "late error":
					w.Header().Set("Trailer", "X-Open-VLogs-Error")
				}
				io.WriteString(w, body)
				if name == "late error" {
					w.Header().Set("X-Open-VLogs-Error", "sensitive")
				}
			}))
			c.DestinationURL = migrationServer(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("continued after bad source discovery") }))
			if _, err := VerifyInventory(t.Context(), c, nil, nil); err == nil || !strings.Contains(err.Error(), "source tenant discovery") || strings.Contains(err.Error(), "sensitive") || strings.Contains(err.Error(), "127.0.0.1") {
				t.Fatal(err)
			}
		})
	}
}

func TestInventoryInconsistentReads(t *testing.T) {
	for _, tc := range []struct{ name, want string }{
		{"source changed", "discovery changed"},
		{"destination changed", "discovery changed"},
		{"unlisted source", "source discovery disagrees"},
		{"unlisted destination", "destination discovery disagrees"},
		{"empty listed source", "source discovery disagrees"},
		{"empty listed destination", "destination discovery disagrees"},
		{"truncated export", "independent event count"},
		{"partial count", "incomplete query data"},
		{"restricted", "full visibility"},
		{"unmarked", "full visibility"},
		{"wrong tenant", "expected tenant"},
		{"buffered", "durability"},
		{"missing count receipt", "durability"},
		{"late error", "server error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := inventoryConfig(t)
			c.End = c.Start.Add(c.Window)
			var calls atomic.Int32
			hook := func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch r.URL.Path {
					case "/select/tenant_ids":
						n := calls.Add(1)
						if strings.HasPrefix(tc.name, "unlisted") || strings.HasSuffix(tc.name, "changed") && n == 2 {
							w.Header().Set("Content-Type", "application/json")
							io.WriteString(w, "[]")
							return
						}
						if strings.HasPrefix(tc.name, "empty listed") {
							w.Header().Set("Content-Type", "application/json")
							io.WriteString(w, "["+inventoryZeroID+"]")
							return
						}
					case "/select/logsql/query":
						if strings.Contains(tc.name, "changed") || strings.Contains(tc.name, "unlisted") {
							next.ServeHTTP(w, r)
							return
						}
						h := w.Header()
						h.Set("Content-Type", "application/stream+json")
						h.Set("AccountID", "0")
						h.Set("ProjectID", "0")
						h.Set("X-Open-VLogs-Query-Scope", "full")
						h.Set("X-Open-VLogs-Tenant", "0:0")
						h.Set("VL-Partial-Response", "false")
						h.Set(search.DurabilityHeader, "sync")
						count := r.FormValue("query") != "*"
						switch tc.name {
						case "restricted":
							h.Set("X-Open-VLogs-Query-Scope", "restricted")
						case "unmarked":
							h.Del("X-Open-VLogs-Query-Scope")
							h.Del("X-Open-VLogs-Tenant")
							h.Del(search.DurabilityHeader)
						case "wrong tenant":
							h.Set("ProjectID", "1")
						case "buffered":
							h.Set(search.DurabilityHeader, "buffered")
						case "late error":
							h.Set("Trailer", "X-Open-VLogs-Error")
							w.WriteHeader(200)
							h.Set("X-Open-VLogs-Error", "sensitive")
							return
						case "partial count":
							if count {
								h.Set("VL-Partial-Response", "unknown")
							}
						case "missing count receipt":
							if count {
								h.Del(search.DurabilityHeader)
							}
						case "truncated export":
							if count {
								io.WriteString(w, `{"ovmigrate_count":"1"}`)
							}
							return
						}
						if count {
							io.WriteString(w, `{"ovmigrate_count":"0"}`)
						}
						return
					}
					next.ServeHTTP(w, r)
				})
			}
			c.SourceURL = database(t, nil).URL
			c.DestinationURL = database(t, hook).URL
			if strings.Contains(tc.name, "source") {
				c.SourceURL, c.DestinationURL = c.DestinationURL, c.SourceURL
			}
			events(t, c, false, 0)
			events(t, c, true, 0)
			if _, err := VerifyInventory(t.Context(), c, nil, nil); err == nil || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), "sensitive") {
				t.Fatal(err)
			}
		})
	}
}

func TestInventoryGuards(t *testing.T) {
	c := inventoryConfig(t)
	c.SourceURL = database(t, nil).URL
	c.DestinationURL = database(t, nil).URL
	for name, change := range map[string]func(*Config){
		"write":              func(c *Config) { c.Write = true },
		"resume":             func(c *Config) { c.Resume = true },
		"reconcile":          func(c *Config) { c.Reconcile = true },
		"markers":            func(c *Config) { c.AllowDeletionMarkers = true },
		"source tenant":      func(c *Config) { c.SourceTenant.Account = 1 },
		"destination tenant": func(c *Config) { c.DestinationTenant.Project = 1 },
		"same":               func(c *Config) { c.SourceURL = c.DestinationURL + "/" },
		"future":             func(c *Config) { c.End = time.Now().Add(time.Hour); c.Window = time.Hour },
		"empty":              func(c *Config) { c.Start = c.End },
		"range":              func(c *Config) { c.Start = c.End.Add(-32 * 24 * time.Hour); c.Window = time.Hour },
		"windows":            func(c *Config) { c.Start = c.End.Add(-time.Second) },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := c
			change(&cfg)
			if _, err := VerifyInventory(t.Context(), cfg, func(string) string { t.Fatal("reached connection setup"); return "" }, nil); err == nil {
				t.Fatal("accepted invalid configuration")
			}
		})
	}
	if _, err := VerifyInventory(t.Context(), c, nil, nil); err == nil || !strings.Contains(err.Error(), "no source rows") {
		t.Fatal(err)
	}
	events(t, c, true, 0, 0)
	if s, err := VerifyInventory(t.Context(), c, nil, nil); err == nil || s.ExcessTenants != 1 || s.Excess != 2 || !strings.Contains(err.Error(), "no source rows") {
		t.Fatal(s, err)
	}
	events(t, c, false, 0, 0, 1, 2)
	inventoryEvents(t, c, false, logdata.Tenant{Account: 1}, 0)
	grid := c
	grid.End = c.Start.Add(c.Window * (maxInventoryWindows/2 + 1))
	if _, err := VerifyInventory(t.Context(), grid, nil, nil); err == nil || !strings.Contains(err.Error(), "tenant windows") {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	n := 0
	_, err := VerifyInventory(ctx, c, nil, func(InventoryReport) error { n++; cancel(); return nil })
	if !errors.Is(err, context.Canceled) || n != 1 {
		t.Fatal(n, err)
	}
	fail := errors.New("report failed")
	if _, err := VerifyInventory(t.Context(), c, nil, func(InventoryReport) error { return fail }); !errors.Is(err, fail) {
		t.Fatal(err)
	}
	scratch := c
	scratch.TempDir = filepath.Join(c.TempDir, "sensitive")
	if _, err := VerifyInventory(t.Context(), scratch, nil, nil); err == nil || strings.Contains(err.Error(), "sensitive") || !strings.Contains(err.Error(), "temporary storage") {
		t.Fatal(err)
	}

	open := func(base string) *endpoint {
		e, err := connect(base, logdata.Tenant{}, c.Timeout, sourceEnv, func(string) string { return "" })
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(e.http.CloseIdleConnections)
		e.requireScope = true
		return e
	}
	src, dst := open(c.SourceURL), open(c.DestinationURL)
	for _, source := range []bool{true, false} {
		t.Run(fmt.Sprintf("row limit source=%t", source), func(t *testing.T) {
			var s InventorySummary
			if source {
				s.Source = maxInventoryRows - 1
			} else {
				s.Destination = maxInventoryRows - 1
			}
			if _, err := s.inventoryWindow(t.Context(), c, interval{c.Start.UnixNano(), c.End.UnixNano()}, src, dst); err == nil || !strings.Contains(err.Error(), "row limit") {
				t.Fatal(err)
			}
		})
	}
}
