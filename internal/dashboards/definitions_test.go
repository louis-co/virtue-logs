// Package dashboards exercises the provisioned clients' wire requests against
// an isolated Open VLogs HTTP server. It never downloads or starts a client.
package dashboards

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

const (
	uid       = "open-vlogs"
	sourceURL = "http://127.0.0.1:9428"
	grPlugin  = "victoriametrics-logs-datasource"
	pePlugin  = "VictoriaLogsDatasource"
)

type variable struct {
	Field, Query string
	Limit        int
}
type target struct {
	API, Expr string
	Limit     int
}
type dashboard struct {
	name      string
	variables map[string]variable
	panels    map[string]target
	trace     string
}

func read(t *testing.T, file string, dst any) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("../../integrations", file))
	if err != nil {
		t.Fatal(err)
	}
	if filepath.Ext(file) == ".yaml" {
		err = yaml.Unmarshal(b, dst)
	} else {
		err = json.Unmarshal(b, dst)
	}
	if err != nil {
		t.Fatalf("%s: %v", file, err)
	}
}

type grid map[[2]int]string

func (g grid) place(t *testing.T, name string, x, y, w, h int) {
	t.Helper()
	if x < 0 || y < 0 || w <= 0 || h <= 0 || x+w > 24 || y+h > 100 {
		t.Fatalf("bad panel bounds for %q", name)
	}
	for i := x; i < x+w; i++ {
		for j := y; j < y+h; j++ {
			point := [2]int{i, j}
			if prev := g[point]; prev != "" {
				t.Fatalf("overlapping panels %s and %s", name, prev)
			}
			g[point] = name
		}
	}
}

func grafana(t *testing.T) dashboard {
	t.Helper()
	var resources struct {
		Datasources []struct {
			UID, Type, Access, URL string
			Config                 struct {
				Derived []struct {
					Matcher string `yaml:"matcherRegex"`
					Source  string `yaml:"datasourceUid"`
					URL     string
				} `yaml:"derivedFields"`
			} `yaml:"jsonData"`
		}
	}
	read(t, "grafana/provisioning/datasources/open-vlogs.yaml", &resources)
	if len(resources.Datasources) != 1 {
		t.Fatal("expected one dashboard datasource")
	}
	ds := resources.Datasources[0]
	if ds.UID != uid || ds.Type != grPlugin || ds.Access != "proxy" || ds.URL != sourceURL || len(ds.Config.Derived) != 1 {
		t.Fatalf("bad Grafana datasource %#v", ds)
	}
	link := ds.Config.Derived[0]
	if link.Matcher != "trace_id" || link.Source != uid || link.URL != `trace_id:="$${__value.raw}"` {
		t.Fatalf("bad trace link: %v", link)
	}
	var cfg struct {
		Providers []struct {
			Type    string
			Options struct{ Path string }
		}
	}
	read(t, "grafana/provisioning/dashboards/open-vlogs.yaml", &cfg)
	if len(cfg.Providers) != 1 || cfg.Providers[0].Type != "file" || cfg.Providers[0].Options.Path != "/var/lib/grafana/dashboards/open-vlogs" {
		t.Fatal("invalid file provider")
	}
	type selector struct{ Type, UID string }
	var board struct {
		UID        string
		Templating struct {
			List []struct {
				Name, Type, AllValue string
				Multi, IncludeAll    bool
				Datasource           selector
				Query                struct {
					Field, Type, Query string
					Limit              int
				}
			}
		}
		Panels []struct {
			Title, Type string
			ID          int
			Datasource  selector
			GridPos     struct{ X, Y, W, H int }
			Targets     []struct {
				Datasource             selector
				RefID, QueryType, Expr string
				MaxLines               int
			}
			FieldConfig struct {
				Defaults struct{ Links []struct{ URL string } }
			}
		}
	}
	read(t, "grafana/dashboards/service-activity.json", &board)
	if board.UID != "open-vlogs-services" {
		t.Fatal("unexpected UID")
	}
	want := selector{grPlugin, uid}
	out := dashboard{"grafana", map[string]variable{}, map[string]target{}, link.URL}
	for _, v := range board.Templating.List {
		if v.Type != "query" || v.Query.Type != "fieldValue" || v.Datasource != want || !v.Multi || !v.IncludeAll || v.AllValue != "*" || v.Query.Limit != 200 {
			t.Fatalf("invalid Grafana variable %+v", v)
		}
		out.variables[v.Name] = variable{v.Query.Field, v.Query.Query, v.Query.Limit}
	}
	layout := grid{}
	ids := map[int]bool{}
	for _, p := range board.Panels {
		if p.Datasource != want || len(p.Targets) != 1 || ids[p.ID] {
			t.Fatalf("invalid panel %q", p.Title)
		}
		ids[p.ID] = true
		pos := p.GridPos
		layout.place(t, p.Title, pos.X, pos.Y, pos.W, pos.H)
		q := p.Targets[0]
		api := map[string]string{"range": "query", "stats": "stats_query", "statsRange": "stats_query_range"}[q.QueryType]
		panelType := map[string]string{"logs": "range", "stat": "stats", "timeseries": "statsRange", "bargauge": "stats"}[p.Type]
		if q.Datasource != want || q.RefID != "A" || api == "" || q.QueryType != panelType {
			t.Fatalf("invalid Grafana target %v", q)
		}
		if p.Type == "bargauge" {
			links := p.FieldConfig.Defaults.Links
			if len(links) != 1 || !strings.HasPrefix(links[0].URL, "/d/"+board.UID+"/") || !strings.Contains(links[0].URL, "var-service=") {
				t.Fatal("missing service drilldown")
			}
		}
		out.panels[p.Title] = target{api, q.Expr, q.MaxLines}
	}
	return out
}

func perses(t *testing.T) dashboard {
	t.Helper()
	type metadata struct{ Project, Name string }
	type info struct {
		Kind     string
		Metadata metadata
	}
	var project info
	read(t, "perses/project.json", &project)
	if project.Kind != "Project" || project.Metadata.Name != uid {
		t.Fatal("wrong project scope")
	}
	var ds struct {
		info
		Spec struct {
			Plugin struct {
				Kind string
				Spec struct {
					Proxy struct {
						Kind string
						Spec struct {
							URL              string
							AllowedEndpoints []struct{ EndpointPattern, Method string }
						}
					}
				}
			}
		}
	}
	read(t, "perses/datasource.json", &ds)
	proxy := ds.Spec.Plugin.Spec.Proxy
	if ds.Kind != "Datasource" || ds.Metadata != (metadata{uid, uid}) || ds.Spec.Plugin.Kind != pePlugin || proxy.Kind != "HTTPProxy" || proxy.Spec.URL != sourceURL {
		t.Fatalf("bad Perses datasource: %+v", ds)
	}
	methods := map[string]bool{}
	for _, rule := range proxy.Spec.AllowedEndpoints {
		if !slices.Contains([]string{"GET", "POST"}, rule.Method) || !slices.Contains([]string{"query", "field_values", "field_names", "stats_query_range"}, strings.TrimPrefix(rule.EndpointPattern, "/select/logsql/")) || !strings.HasPrefix(rule.EndpointPattern, "/select/logsql/") {
			t.Fatalf("unexpected proxy rule %v", rule)
		}
		if rule.Method == "POST" {
			methods[rule.EndpointPattern] = true
		}
	}
	for _, endpoint := range []string{"query", "field_values", "stats_query_range"} {
		if !methods["/select/logsql/"+endpoint] {
			t.Fatal("missing proxy rule for", endpoint)
		}
	}
	type selector struct{ Kind, Name string }
	type plugin struct {
		Kind string
		Spec struct {
			Datasource                      selector
			Query, Field, Calculation, Sort string
			EnableDetails                   bool
		}
	}
	var board struct {
		info
		Spec struct {
			Variables []struct {
				Kind string
				Spec struct {
					Name, DefaultValue           string
					AllowAllValue, AllowMultiple bool
					Plugin                       plugin
				}
			}
			Panels map[string]struct {
				Kind string
				Spec struct {
					Display struct{ Name string }
					Plugin  plugin
					Queries []struct {
						Kind string
						Spec struct{ Plugin plugin }
					}
				}
			}
			Layouts []struct {
				Kind string
				Spec struct {
					Items []struct {
						X, Y, Width, Height int
						Content             struct {
							Ref string `json:"$ref"`
						}
					}
				}
			}
		}
	}
	read(t, "perses/service-activity.json", &board)
	if board.Kind != "Dashboard" || board.Metadata != (metadata{uid, "service-activity"}) {
		t.Fatal("bad dashboard metadata")
	}
	out := dashboard{"perses", map[string]variable{}, map[string]target{}, ""}
	want := selector{pePlugin, uid}
	for _, v := range board.Spec.Variables {
		p := v.Spec.Plugin
		if v.Kind != "ListVariable" || !v.Spec.AllowMultiple || !v.Spec.AllowAllValue || v.Spec.DefaultValue != "$__all" || p.Kind != "VictoriaLogsFieldValuesVariable" || p.Spec.Datasource != want {
			t.Fatalf("bad Perses variable %v", v)
		}
		out.variables[v.Spec.Name] = variable{Field: p.Spec.Field, Query: p.Spec.Query}
	}
	layout := grid{}
	placed := map[string]bool{}
	for _, l := range board.Spec.Layouts {
		if l.Kind != "Grid" {
			t.Fatal(l.Kind)
		}
		for _, item := range l.Spec.Items {
			id := strings.TrimPrefix(item.Content.Ref, "#/spec/panels/")
			if _, ok := board.Spec.Panels[id]; !ok || placed[id] || id == item.Content.Ref {
				t.Fatalf("invalid panel reference %s", item.Content.Ref)
			}
			layout.place(t, id, item.X, item.Y, item.Width, item.Height)
			placed[id] = true
		}
	}
	for id, p := range board.Spec.Panels {
		if !placed[id] || p.Kind != "Panel" || len(p.Spec.Queries) != 1 {
			t.Fatal("invalid panel", id)
		}
		source := p.Spec.Queries[0]
		panel := p.Spec.Plugin
		kind, api := "TimeSeriesQuery", "stats_query_range"
		switch panel.Kind {
		case "LogsTable":
			if !panel.Spec.EnableDetails {
				t.Fatal("missing event details")
			}
			kind, api = "LogQuery", "query"
		case "BarChart", "StatChart":
			if panel.Spec.Calculation != "sum" || panel.Kind == "BarChart" && panel.Spec.Sort != "desc" {
				t.Fatal("incorrect range reduction", id)
			}
		case "TimeSeriesChart":
		default:
			t.Fatal("unsupported panel", panel.Kind)
		}
		q := source.Spec.Plugin
		if source.Kind != kind || q.Kind != "VictoriaLogs"+kind || q.Spec.Datasource != want {
			t.Fatal("incorrect query plugin", q)
		}
		out.panels[p.Spec.Display.Name] = target{API: api, Expr: q.Spec.Query}
	}
	return out
}
