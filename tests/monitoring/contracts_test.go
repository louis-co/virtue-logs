// Package monitoring checks the examples against the metrics actually
// exported by a local store and a router. No third-party process is needed.
package monitoring

import (
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/alertrules"
	"github.com/louis-co/open-vlogs/internal/app"
	"github.com/louis-co/open-vlogs/internal/cluster"
	"github.com/louis-co/open-vlogs/internal/store"
	"go.yaml.in/yaml/v3"
)

const root = "../../examples/monitoring"
const boardUID = "open-vlogs-operations"
const sourceUID = "open-vlogs-metrics"

func load(t *testing.T, file string, dst any) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(root, file))
	if err != nil {
		t.Fatal(err)
	}
	if filepath.Ext(file) == ".json" {
		err = json.Unmarshal(data, dst)
	} else {
		err = yaml.Unmarshal(data, dst)
	}
	if err != nil {
		t.Fatalf("%s: %v", file, err)
	}
}

func signals(t *testing.T) map[string]bool {
	t.Helper()
	db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	server := func(cfg app.Config) *app.App {
		cfg.DisableSamples = true
		srv, err := app.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := srv.Close(); err != nil {
				t.Error(err)
			}
		})
		return srv
	}
	local := server(app.Config{DB: db, Rules: alertrules.Config{Files: []string{"../../examples/alerts/service-health.yaml"}}})
	httpd := httptest.NewServer(local)
	t.Cleanup(httpd.Close)
	nodes, err := cluster.New(cluster.Config{Nodes: []string{httpd.URL}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nodes.Close)
	router := server(app.Config{Cluster: nodes})
	// Per-protocol and per-path counters appear on first use.
	post := httptest.NewRequest("POST", "/insert/jsonline", strings.NewReader(`{"_msg":"synthetic","service":"checkout"}`))
	w := httptest.NewRecorder()
	local.ServeHTTP(w, post)
	if w.Code != 200 {
		t.Fatalf("write failed: %s", w.Body)
	}
	names := map[string]bool{"up": true} // The scrape target status comes from Prometheus.
	for _, s := range []*app.App{local, router} {
		w = httptest.NewRecorder()
		s.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
		if w.Code != 200 {
			t.Fatal(w.Code)
		}
		body := w.Body.String()
		if (runtime.GOOS == "linux" || runtime.GOOS == "darwin") && !strings.Contains(body, "process_cpu_seconds_total ") {
			t.Fatal("missing process CPU metric")
		}
		if runtime.GOOS != "linux" && (strings.Contains(body, "vm_max_map_count ") || strings.Contains(body, "process_cgroup_cpu_throttled_seconds_total ")) {
			t.Fatal("unexpected Linux-only series")
		}
		for line := range strings.SplitSeq(body, "\n") {
			if i := strings.IndexAny(line, " {"); i > 0 && line[0] != '#' {
				names[line[:i]] = true
			}
		}
	}
	// Optional Linux-only series have no sample on other platforms. The
	// synthetic snapshot is checked byte-for-byte by internal/metrics.
	fixture, err := os.ReadFile("linux-snapshot.prom")
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.SplitSeq(string(fixture), "\n") {
		if name, _, ok := strings.Cut(line, " "); ok && name != "#" {
			names[name] = true
		}
	}
	return names
}

type datasource struct{ UID, Type string }
type panel struct {
	ID                       int
	Type, Title, Description string
	GridPos                  struct{ X, Y, W, H int }
	Datasource               datasource
	Targets                  []struct {
		RefID, Expr    string
		Datasource     datasource
		Instant, Range bool
	}
	Panels []panel
}

func TestProvisioning(t *testing.T) {
	var config struct {
		Jobs []struct {
			Job    string                       `yaml:"job_name"`
			Path   string                       `yaml:"metrics_path"`
			Static []struct{ Targets []string } `yaml:"static_configs"`
		} `yaml:"scrape_configs"`
		RuleFiles []string `yaml:"rule_files"`
	}
	load(t, "prometheus.yml", &config)
	if len(config.Jobs) != 1 || config.Jobs[0].Job != "open-vlogs" || config.Jobs[0].Path != "/metrics" || len(config.Jobs[0].Static) != 1 || strings.Join(config.Jobs[0].Static[0].Targets, ",") != "127.0.0.1:9428" || strings.Join(config.RuleFiles, ",") != "rules.yml" {
		t.Fatal("invalid standalone scrape or rules config")
	}
	var sources struct {
		Datasources []struct {
			UID, Type, URL, Access string
			Default                bool `yaml:"isDefault"`
		}
	}
	load(t, "grafana/provisioning/datasources/open-vlogs-metrics.yaml", &sources)
	if len(sources.Datasources) != 1 {
		t.Fatal("expected one data source")
	}
	s := sources.Datasources[0]
	if s.UID != sourceUID || s.Type != "prometheus" || s.URL != "http://127.0.0.1:9090" || s.Access != "proxy" || s.Default {
		t.Fatal("invalid Prometheus data source")
	}
	var providers struct {
		Providers []struct {
			Type    string
			Options struct{ Path string }
		}
	}
	load(t, "grafana/provisioning/dashboards/"+boardUID+".yaml", &providers)
	if len(providers.Providers) != 1 || providers.Providers[0].Type != "file" || providers.Providers[0].Options.Path != "/var/lib/grafana/dashboards/"+boardUID {
		t.Fatal("invalid dashboard provider")
	}
}

func TestMetricSelectors(t *testing.T) {
	names := signals(t)
	selector := regexp.MustCompile(`\b([a-zA-Z_][a-zA-Z0-9_]*)\{([^}]*)\}`)
	check := func(name, expr string, dashboard bool) {
		t.Helper()
		matches := selector.FindAllStringSubmatch(expr, -1)
		if len(matches) == 0 {
			t.Errorf("%s has no metric selector", name)
		}
		for _, m := range matches {
			if !names[m[1]] {
				t.Errorf("%s references missing metric %q", name, m[1])
			}
			if !strings.Contains(m[2], `job="open-vlogs"`) || dashboard && !strings.Contains(m[2], `instance=~"$instance"`) {
				t.Errorf("unscoped %s selector %s", name, m[0])
			}
		}
	}
	var board struct {
		UID        string
		Templating struct {
			List []struct {
				Name, Definition  string
				Datasource        datasource
				IncludeAll, Multi bool
			}
		}
		Panels []panel
	}
	load(t, "grafana/dashboards/"+boardUID+".json", &board)
	if board.UID != boardUID || len(board.Templating.List) != 1 {
		t.Fatal("unexpected dashboard or variable count")
	}
	want := datasource{sourceUID, "prometheus"}
	v := board.Templating.List[0]
	if v.Name != "instance" || !v.IncludeAll || !v.Multi || v.Datasource != want || v.Definition != `label_values(up{job="open-vlogs"}, instance)` {
		t.Fatal("invalid instance selector")
	}
	ids := map[int]bool{}
	occupied := map[[2]int]string{}
	count := 0
	var inspect func([]panel)
	inspect = func(panels []panel) {
		for _, p := range panels {
			g := p.GridPos
			if ids[p.ID] || p.ID <= 0 || p.Title == "" || g.X < 0 || g.Y < 0 || g.W <= 0 || g.X+g.W > 24 || g.H <= 0 {
				t.Fatalf("invalid panel %q", p.Title)
			}
			ids[p.ID] = true
			for i := g.X; i < g.X+g.W; i++ {
				for j := g.Y; j < g.Y+g.H; j++ {
					point := [2]int{i, j}
					if other := occupied[point]; other != "" {
						t.Fatalf("overlap %s and %s", p.Title, other)
					}
					occupied[point] = p.Title
				}
			}
			if p.Type == "row" {
				inspect(p.Panels)
				continue
			}
			if p.Datasource != want || p.Description == "" || len(p.Targets) == 0 {
				t.Fatalf("incomplete panel %s", p.Title)
			}
			refs := map[string]bool{}
			for _, target := range p.Targets {
				if target.Datasource != want || target.RefID == "" || refs[target.RefID] || target.Instant != (p.Type == "stat") || target.Range != (p.Type == "timeseries") {
					t.Errorf("invalid target on %s", p.Title)
				}
				refs[target.RefID] = true
				check(p.Title, target.Expr, true)
			}
			count++
		}
	}
	inspect(board.Panels)
	if count != 27 {
		t.Errorf("found %d data panels", count)
	}

	var rules struct {
		Groups []struct {
			Rules []struct {
				Alert, Expr         string
				Labels, Annotations map[string]string
			}
		}
	}
	load(t, "rules.yml", &rules)
	var scenarios struct {
		Tests []struct {
			Cases []struct {
				Alert    string `yaml:"alertname"`
				Expected []any  `yaml:"exp_alerts"`
			} `yaml:"alert_rule_test"`
		}
	}
	load(t, "../../tests/monitoring/rules.test.yml", &scenarios)
	fired, quiet := map[string]bool{}, map[string]bool{}
	for _, scenario := range scenarios.Tests {
		for _, tc := range scenario.Cases {
			if len(tc.Expected) > 0 {
				fired[tc.Alert] = true
			} else {
				quiet[tc.Alert] = true
			}
		}
	}
	alerts := map[string]bool{}
	for _, group := range rules.Groups {
		for _, rule := range group.Rules {
			name := rule.Alert
			if alerts[name] || name == "" || rule.Labels["severity"] == "" || rule.Annotations["action"] == "" || rule.Annotations["summary"] == "" {
				t.Errorf("invalid rule %s", name)
			}
			if !fired[name] || !quiet[name] {
				t.Errorf("%s needs firing and quiet promtool scenarios", name)
			}
			alerts[name] = true
			check(name, rule.Expr, false)
		}
	}
	if len(alerts) != 15 {
		t.Errorf("found %d alerts", len(alerts))
	}
}
