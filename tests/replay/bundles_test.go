package replay_test

import (
	"encoding/json"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"
)

type request struct {
	Name   string `json:"name"`
	API    string `json:"api"`
	Query  string `json:"query"`
	Start  string `json:"start"`
	End    string `json:"end"`
	Order  string `json:"order"`
	Step   string `json:"step,omitempty"`
	Offset string `json:"offset,omitempty"`
	Limit  int    `json:"limit,omitempty"`

	// Independent expectations for the synthetic data, never in the manifest.
	metric  string
	want    map[string]float64
	focused bool
	raw     bool
}

const (
	end   = "2026-06-01T13:00:00Z"
	quiet = "2026-06-01T12:50:00Z"
)

func read(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func files(t *testing.T, pattern string) []string {
	t.Helper()
	paths, err := filepath.Glob("../../" + pattern)
	if err != nil || len(paths) == 0 {
		t.Fatalf("%s: %v, files %v", pattern, err, paths)
	}
	return paths
}

func dashboards(t *testing.T) []request {
	var cases []request
	for _, path := range files(t, "integrations/grafana/dashboards/*.json") {
		var dash struct {
			Panels []struct {
				Title, Interval string
				Targets         []struct {
					Expr, QueryType string
					MaxLines        int
				}
			}
		}
		if err := json.Unmarshal(read(t, path), &dash); err != nil {
			t.Fatal(err)
		}
		if len(dash.Panels) != 9 {
			t.Fatalf("%s: review panel coverage (%d panels)", path, len(dash.Panels))
		}
		for _, p := range dash.Panels {
			if len(p.Targets) != 1 {
				t.Fatalf("%s: expected one target for %s", path, p.Title)
			}
			q := p.Targets[0]
			api := map[string]string{"stats": "stats_query", "statsRange": "stats_query_range", "range": "query"}[q.QueryType]
			r := request{API: api, Query: q.Expr, Limit: q.MaxLines}
			if api == "stats_query_range" {
				r.Step = p.Interval
				r.Offset = "1h"
			}
			cases = append(cases, panel(t, "Grafana", p.Title, r)...)
		}
	}
	for _, path := range files(t, "integrations/perses/*.json") {
		var dash struct {
			Kind string
			Spec struct {
				Panels map[string]struct {
					Spec struct {
						Display struct{ Name string }
						Queries []struct {
							Spec struct {
								Plugin struct {
									Kind string
									Spec struct{ Query string }
								}
							}
						}
					}
				}
			}
		}
		if err := json.Unmarshal(read(t, path), &dash); err != nil {
			t.Fatal(err)
		}
		if dash.Kind == "Datasource" || dash.Kind == "Project" {
			continue
		}
		if dash.Kind != "Dashboard" || len(dash.Spec.Panels) != 9 {
			t.Fatalf("%s: unexpected %q with %d panels", path, dash.Kind, len(dash.Spec.Panels))
		}
		for _, key := range slices.Sorted(maps.Keys(dash.Spec.Panels)) {
			p := dash.Spec.Panels[key].Spec
			if len(p.Queries) != 1 {
				t.Fatalf("%s: expected one query for %s", path, key)
			}
			q := p.Queries[0].Spec.Plugin
			r := request{Query: q.Spec.Query}
			switch q.Kind {
			case "VictoriaLogsTimeSeriesQuery":
				r.API = "stats_query_range"
				r.Step = "15s"
			case "VictoriaLogsLogQuery":
				r.API = "query"
				r.Order = "ordered"
			default:
				t.Fatalf("%s: unknown plugin %s", key, q.Kind)
			}
			cases = append(cases, panel(t, "Perses", p.Display.Name, r)...)
		}
	}
	return cases
}

func panel(t *testing.T, client, title string, template request) []request {
	var cases []request
	for _, focus := range []bool{false, true} {
		r := template
		r.Start, r.End = "2026-06-01T12:00:00Z", end
		if r.Order == "" {
			r.Order = "unordered"
		}
		r.Name = client + "/" + title + "/all"
		r.focused = focus
		service, region, severity := `"checkout","worker.api"`, `"east","west"`, `"error","info","warn"`
		if focus {
			r.Name = client + "/" + title + "/focused"
			service, region, severity = `"checkout"`, `"east"`, `"error"`
		} else if client == "Grafana" {
			service, region, severity = "*", "*", "*"
		}
		if client == "Grafana" {
			r.Query = strings.NewReplacer("$service", "in("+service+")", "$region", "in("+region+")", "$severity", "in("+severity+")").Replace(r.Query)
		} else {
			r.Query = strings.NewReplacer("${service:doublequote}", service, "${region:doublequote}", region, "${severity:doublequote}", severity).Replace(r.Query)
		}
		if r.API == "" || r.Query == "" || strings.Contains(r.Query, "$") {
			t.Fatalf("%s: unresolved target %q", r.Name, r.Query)
		}
		scalar := func(metric string, all, selected float64) {
			if focus {
				all = selected
			}
			r.metric, r.want = metric, map[string]float64{"": all}
		}
		switch title {
		case "Events":
			scalar("events", 12, 8)
		case "Errors", "Errors over time":
			scalar("errors", 4, 3)
		case "Warnings":
			scalar("warnings", 2, 1)
		case "Over 500 ms":
			scalar("slow", 4, 3)
		case "Top services", "Event volume by service":
			r.metric, r.want = "events", map[string]float64{"checkout": 9, "worker.api": 3}
			if focus {
				r.want = map[string]float64{"checkout": 8}
			}
		case "95th percentile duration":
			r.metric, r.want = "p95", map[string]float64{"checkout": 900, "worker.api": 510}
			if focus {
				delete(r.want, "worker.api")
			}
		case "Latest events":
			if r.API != "query" {
				t.Fatalf("%s: expected query", r.Name)
			}
			// Keep the actual expression as a separate negative control.
			raw := r
			raw.Name += "/raw"
			raw.raw = true
			cases = append(cases, raw)
			r.Query += " | delete _stream_id"
		default:
			t.Fatalf("missing expectation for %s", r.Name)
		}
		cases = append(cases, r)
	}
	return cases
}

func rules(t *testing.T) map[string][]request {
	out := map[string][]request{}
	for _, path := range files(t, "examples/alerts/*.y*ml") {
		var doc struct {
			Groups []struct {
				Type, Interval string
				Headers        []string
				Labels         map[string]string
				Rules          []struct{ Alert, Record, Expr string }
			}
		}
		if err := yaml.Unmarshal(read(t, path), &doc); err != nil {
			t.Fatal(err)
		}
		for _, g := range doc.Groups {
			if g.Type != "vlogs" {
				t.Fatalf("%s: review group type %q", path, g.Type)
			}
			h := http.Header{}
			for _, line := range g.Headers {
				k, v, _ := strings.Cut(line, ":")
				h.Set(k, strings.TrimSpace(v))
			}
			tenant := h.Get("AccountID") + ":" + h.Get("ProjectID")
			if tenant != g.Labels["tenant"] {
				t.Fatalf("%s: unexpected tenant %s", path, tenant)
			}
			for _, rule := range g.Rules {
				name := rule.Alert + rule.Record
				window, err := time.ParseDuration(g.Interval)
				if err != nil {
					t.Fatal(err)
				}
				if strings.HasPrefix(rule.Expr, "_time:5m ") {
					window = 5 * time.Minute
				}
				for _, until := range []string{end, quiet} {
					when, _ := time.Parse(time.RFC3339, until)
					r := request{Name: name + "/active", API: "stats_query", Query: rule.Expr, Order: "unordered", Start: when.Add(-window).Format(time.RFC3339), End: until}
					if until == quiet {
						r.Name = name + "/quiet"
					}
					switch name {
					case "ServiceErrorRatioHigh":
						r.metric, r.want = "failed_percentage", map[string]float64{"checkout": 60}
					case "service:events:count5m":
						r.metric, r.want = "events", map[string]float64{"checkout": 5, "worker.api": 3}
						if until == quiet {
							r.want = map[string]float64{"checkout": 4}
						}
					case "service:error_percent:5m":
						r.metric, r.want = "failed_percentage", map[string]float64{"checkout": 60, "worker.api": 33.33333333333333}
						if until == quiet {
							r.want = map[string]float64{"checkout": 0}
						}
					case "RegionalErrorBurst", "region_service:errors:count1m":
						r.metric, r.want = "errors", map[string]float64{"east/checkout": 3}
						if until == quiet {
							r.want["east/checkout"] = 2
						}
					default:
						t.Fatalf("%s: missing expectation for %s", path, name)
					}
					if rule.Alert != "" && until == quiet {
						r.want = map[string]float64{}
					}
					out[tenant] = append(out[tenant], r)
					// vmalert backfills only expressions without an explicit time filter.
					if until == end && !strings.Contains(rule.Expr, "_time:") {
						r.Name = name + "/history"
						r.API, r.Step, r.Start = "stats_query_range", g.Interval, "2026-06-01T12:49:00Z"
						if rule.Record != "" {
							r.want = map[string]float64{"east/checkout": 5}
						}
						out[tenant] = append(out[tenant], r)
					}
				}
			}
		}
	}
	if len(out) != 2 || len(out["0:0"]) != 6 || len(out["8:2"]) != 6 {
		t.Fatalf("review example rule coverage: %v", out)
	}
	return out
}

// Check discovery even when the optional reference process isn't available.
func TestBundledCoverage(t *testing.T) {
	byTenant := rules(t)
	byTenant["0:0"] = append(byTenant["0:0"], dashboards(t)...)
	for tenant, requests := range byTenant {
		seen := map[string]bool{}
		for _, r := range requests {
			if seen[r.Name] || r.Query == "" {
				t.Fatalf("%s: duplicate or empty request %s", tenant, r.Name)
			}
			seen[r.Name] = true
		}
	}
	// Each dashboard contributes 9 panels in 2 modes plus 2 raw controls.
	if len(byTenant["0:0"]) != 6+2*(9*2+2) {
		t.Fatal("incomplete dashboard coverage")
	}
}
