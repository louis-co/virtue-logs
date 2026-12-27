// Package alertrules evaluates local, tenant-scoped LogsQL rules. Queries go
// through the same stats API and budgets as interactive requests.
package alertrules

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/store"
	"go.yaml.in/yaml/v3"
)

// Config is operator-owned. Handler takes precedence over Search when
// requests must traverse access middleware. Headers only go to that handler.
type Config struct {
	Files                                               []string
	Interval, Lookback, EvalDelay, Timeout, ResendDelay time.Duration
	Search                                              *search.Server
	Handler                                             http.Handler
	Headers                                             http.Header
	NotifierURL, RemoteWriteURL                         string
	Client                                              *http.Client
}

type fileConfig struct {
	Groups []groupConfig `yaml:"groups"`
}
type groupConfig struct {
	Name     string              `yaml:"name"`
	Type     string              `yaml:"type"`
	Interval string              `yaml:"interval"`
	Delay    string              `yaml:"eval_delay"`
	Offset   string              `yaml:"eval_offset"`
	Align    *bool               `yaml:"eval_alignment"`
	Limit    int                 `yaml:"limit"`
	Headers  []string            `yaml:"headers"`
	Labels   map[string]string   `yaml:"labels"`
	Params   map[string][]string `yaml:"params"`
	Rules    []ruleConfig        `yaml:"rules"`
}
type ruleConfig struct {
	Alert       string            `yaml:"alert"`
	Record      string            `yaml:"record"`
	Expr        string            `yaml:"expr"`
	For         string            `yaml:"for"`
	Keep        string            `yaml:"keep_firing_for"`
	Labels      map[string]string `yaml:"labels"`
	Annotations map[string]string `yaml:"annotations"`
}

type group struct {
	name, file                        string
	interval, lookback, delay, offset time.Duration
	align                             bool
	next                              time.Time
	tenant                            logdata.Tenant
	params                            url.Values
	limit                             int
	rules                             []*rule
}
type rule struct {
	status              RuleStatus
	hold, keep          time.Duration
	explicitTime        bool
	identity            string
	labels, annotations templates
	instances           map[string]*instance
}

func (cfg *Config) init() error {
	if cfg.Interval == 0 {
		cfg.Interval = time.Minute
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = 30 * time.Second
	}
	if cfg.ResendDelay == 0 {
		cfg.ResendDelay = time.Minute
	}
	if cfg.Interval < time.Millisecond || cfg.Timeout < 0 || cfg.Lookback < 0 || cfg.EvalDelay < 0 || cfg.ResendDelay < 0 {
		return errors.New("invalid rule durations, interval must be at least 1ms and durations must be non-negative")
	}
	if len(cfg.Files) == 0 {
		return errors.New("at least one local rule file is required")
	}
	cfg.Files = slices.Clone(cfg.Files)
	headers := http.Header{}
	for key, values := range cfg.Headers {
		for _, value := range values {
			headers.Add(key, value)
		}
	}
	cfg.Headers = headers
	if _, err := logdata.TenantFromHeader(cfg.Headers); err != nil {
		return err
	}
	if cfg.Handler == nil {
		if cfg.Search == nil || cfg.Search.Source == nil {
			return errors.New("rule evaluation requires a search server or handler")
		}
		mux := http.NewServeMux()
		cfg.Search.Register(mux)
		cfg.Handler = mux
	}
	return cfg.initSinks()
}

func (cfg Config) load() ([]*group, error) {
	var groups []*group
	names := map[string]bool{}
	seen := map[string]bool{}
	for _, pattern := range cfg.Files {
		paths, err := filepath.Glob(pattern)
		if err != nil || len(paths) == 0 {
			return nil, fmt.Errorf("invalid or unmatched rule file pattern %q", pattern)
		}
		for _, path := range paths {
			path = filepath.Clean(path)
			if seen[path] {
				continue
			}
			seen[path] = true
			file, err := readConfig(path)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", path, err)
			}
			for _, spec := range file.Groups {
				g, err := cfg.compileGroup(path, spec)
				if err != nil {
					return nil, fmt.Errorf("%s group %q: %w", path, spec.Name, err)
				}
				key := g.tenant.String() + " " + g.name
				if names[key] {
					return nil, fmt.Errorf("%s: duplicate group %q for tenant %s", path, g.name, g.tenant)
				}
				names[key] = true
				groups = append(groups, g)
			}
		}
	}
	return groups, nil
}

func readConfig(path string) (fileConfig, error) {
	var doc fileConfig
	const max = 4 << 20
	info, err := os.Stat(path)
	if err != nil {
		return doc, err
	}
	if !info.Mode().IsRegular() || info.Size() > max {
		return doc, errors.New("expected a regular YAML file of at most 4 MiB")
	}
	f, err := os.Open(path)
	if err != nil {
		return doc, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, max+1))
	if err != nil {
		return doc, err
	}
	if len(raw) > max {
		return doc, errors.New("file exceeds 4 MiB")
	}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&doc); err != nil {
		return doc, err
	}
	if err := dec.Decode(&fileConfig{}); err != io.EOF {
		return doc, errors.New("expected one YAML document")
	}
	if len(doc.Groups) == 0 {
		return doc, errors.New("expected at least one group")
	}
	return doc, nil
}

func duration(s string, def time.Duration) (time.Duration, error) {
	if s == "" {
		return def, nil
	}
	d, err := ql.Duration(s)
	if err != nil || d < 0 {
		return 0, fmt.Errorf("invalid duration %q", s)
	}
	return d, nil
}

func (cfg Config) compileGroup(path string, spec groupConfig) (*group, error) {
	if strings.TrimSpace(spec.Name) == "" || len(spec.Rules) == 0 || spec.Type != "vlogs" {
		return nil, errors.New("expected a name, type vlogs and at least one rule")
	}
	g := &group{name: spec.Name, file: path, limit: spec.Limit, params: spec.Params, align: spec.Align == nil || *spec.Align}
	var err error
	if g.interval, err = duration(spec.Interval, cfg.Interval); err != nil || g.interval < time.Millisecond {
		return nil, errors.New("interval must be at least 1ms")
	}
	if g.limit < 0 {
		return nil, errors.New("limit cannot be negative")
	}
	if cfg.Lookback == 0 {
		g.lookback = g.interval
	} else {
		g.lookback = cfg.Lookback
	}
	if g.delay, err = duration(spec.Delay, cfg.EvalDelay); err != nil {
		return nil, err
	}
	if spec.Offset != "" {
		g.offset, err = ql.Duration(spec.Offset)
		if err != nil || spec.Interval == "" || spec.Delay != "" || g.offset < -g.interval || g.offset > g.interval {
			return nil, errors.New("eval_offset requires an explicit interval, must fit it and excludes eval_delay")
		}
		g.delay = 0
		g.offset %= g.interval
		if g.offset < 0 {
			g.offset += g.interval
		}
	}
	for k := range g.params {
		switch k {
		case "extra_filters", "extra_stream_filters", "hidden_fields_filters":
		default:
			return nil, fmt.Errorf("unsupported group parameter %q", k)
		}
	}
	tenant := http.Header{}
	for _, h := range spec.Headers {
		k, v, ok := strings.Cut(h, ":")
		k = http.CanonicalHeaderKey(strings.TrimSpace(k))
		if !ok || (k != "Accountid" && k != "Projectid") || strings.TrimSpace(v) == "" {
			return nil, errors.New("only AccountID and ProjectID headers are supported in rule files")
		}
		tenant.Add(k, strings.TrimSpace(v))
	}
	pinned := cfg.Headers.Get("AccountID") != "" || cfg.Headers.Get("ProjectID") != ""
	if pinned {
		for _, k := range []string{"AccountID", "ProjectID"} {
			if tenant.Get(k) == "" {
				tenant.Set(k, cfg.Headers.Get(k))
			}
		}
	}
	g.tenant, err = logdata.TenantFromHeader(tenant)
	if err != nil {
		return nil, err
	}
	if pinned {
		wanted, _ := logdata.TenantFromHeader(cfg.Headers)
		if g.tenant != wanted {
			return nil, errors.New("rule headers conflict with configured tenant")
		}
	}
	seen := map[string]bool{}
	for _, specRule := range spec.Rules {
		r, err := g.compileRule(specRule, spec.Labels, cfg.Timeout)
		if err != nil {
			return nil, fmt.Errorf("rule %q: %w", specRule.Alert+specRule.Record, err)
		}
		if seen[r.status.Name] {
			return nil, fmt.Errorf("duplicate rule name %q", r.status.Name)
		}
		seen[r.status.Name] = true
		g.rules = append(g.rules, r)
	}
	return g, nil
}

// Compile against an empty source, including subqueries, to validate the
// entire replacement before changing a running evaluator or reading any logs.
type emptySource struct{}

func (emptySource) Scan(context.Context, logdata.Tenant, store.ScanOptions, func([]ql.Row) error) error {
	return nil
}
func (emptySource) Tenants(context.Context, int64, int64) ([]logdata.Tenant, error) { return nil, nil }

var metricName = regexp.MustCompile(`^[a-zA-Z_:][a-zA-Z_0-9:]*$`)

func (g *group) compileRule(spec ruleConfig, common map[string]string, timeout time.Duration) (*rule, error) {
	if (spec.Alert == "") == (spec.Record == "") || strings.TrimSpace(spec.Alert+spec.Record) == "" || strings.TrimSpace(spec.Expr) == "" {
		return nil, errors.New("expected exactly one of alert or record, and a LogsQL expression")
	}
	r := &rule{instances: map[string]*instance{}}
	s := &r.status
	s.Name = spec.Alert + spec.Record
	s.Type = "alerting"
	s.Health = "unknown"
	s.State = "inactive"
	s.Query = spec.Expr
	s.Annotations = spec.Annotations
	s.Labels = map[string]string{}
	maps.Copy(s.Labels, common)
	maps.Copy(s.Labels, spec.Labels)
	if spec.Record != "" {
		s.Type = "recording"
		if !metricName.MatchString(s.Name) || spec.For != "" || spec.Keep != "" || len(spec.Annotations) > 0 {
			return nil, errors.New("recording rules require a metric name and cannot set for, keep_firing_for or annotations")
		}
	}
	for k, v := range s.Labels {
		if k == "" || k == "__name__" {
			return nil, fmt.Errorf("invalid label %q", k)
		}
		if spec.Record != "" && strings.Contains(v, "{{") {
			return nil, errors.New("recording rule labels must be static")
		}
	}
	var err error
	if r.hold, err = duration(spec.For, 0); err != nil {
		return nil, err
	}
	if r.keep, err = duration(spec.Keep, 0); err != nil {
		return nil, err
	}
	s.Duration = r.hold.Seconds()
	s.KeepFiringFor = r.keep.Seconds()
	if r.labels, err = compileTemplates(s.Labels); err != nil {
		return nil, err
	}
	if r.annotations, err = compileTemplates(s.Annotations); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	plan, err := search.Compile(ctx, emptySource{}, search.Request{Query: spec.Expr, Now: time.Now(), Tenant: g.tenant, Extra: g.params["extra_filters"], ExtraStream: g.params["extra_stream_filters"]})
	if err != nil {
		return nil, err
	}
	if !plan.HasStats || len(plan.Metrics) == 0 {
		return nil, errors.New("expected a LogsQL stats expression returning a metric")
	}
	r.explicitTime = plan.Scan.Start != 0 || plan.Scan.End != 0
	// An annotation change should not restart a pending alert. A change of
	// tenant, labels, expression or evaluation semantics must do so.
	key, _ := json.Marshal([]any{g.tenant, g.name, g.interval, g.lookback, g.delay, g.offset, g.align, g.params, s.Type, s.Name, s.Query, s.Labels, r.hold, r.keep})
	r.identity = string(key)
	return r, nil
}
