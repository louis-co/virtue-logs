package alertrules

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/cespare/xxhash/v2"
)

type Status struct {
	Groups          []GroupStatus `json:"groups"`
	LastReload      time.Time     `json:"lastReload"`
	LastReloadError string        `json:"lastReloadError"`
}

type GroupStatus struct {
	ID        string       `json:"id"`
	Name      string       `json:"name"`
	File      string       `json:"file"`
	Type      string       `json:"type"`
	Tenant    string       `json:"tenant"`
	Interval  float64      `json:"interval"`
	Lookback  float64      `json:"lookback"`
	EvalDelay float64      `json:"eval_delay"`
	Rules     []RuleStatus `json:"rules"`
}

type RuleStatus struct {
	ID             string            `json:"id"`
	Name           string            `json:"name"`
	Type           string            `json:"type"`
	Query          string            `json:"query"`
	Labels         map[string]string `json:"labels,omitempty"`
	Annotations    map[string]string `json:"annotations,omitempty"`
	Duration       float64           `json:"duration"`
	KeepFiringFor  float64           `json:"keep_firing_for"`
	State          string            `json:"state"`
	Health         string            `json:"health"`
	LastError      string            `json:"lastError"`
	LastEvaluation time.Time         `json:"lastEvaluation,omitzero"`
	EvaluationTime float64           `json:"evaluationTime"`
	Alerts         []Alert           `json:"alerts"`
	Samples        []Sample          `json:"samples"`
}

// Decimal values travel as strings, including NaN and infinities. Timestamp
// is the instant vector timestamp in Unix seconds, not the delivery time.
type Sample struct {
	Labels    map[string]string `json:"labels"`
	Value     string            `json:"value"`
	Timestamp json.Number       `json:"timestamp"`
}

type Alert struct {
	ID          string            `json:"id"`
	GroupID     string            `json:"group_id"`
	RuleID      string            `json:"rule_id"`
	Name        string            `json:"name"`
	Expression  string            `json:"expression"`
	Labels      map[string]string `json:"labels"`
	Annotations map[string]string `json:"annotations"`
	Value       string            `json:"value"`
	State       string            `json:"state"`
	ActiveAt    time.Time         `json:"activeAt"`
	StartsAt    time.Time         `json:"startsAt,omitzero"`
	EndsAt      time.Time         `json:"endsAt,omitzero"`
	Stabilizing bool              `json:"stabilizing"`
}

type instance struct {
	Alert
	missingSince, lastSent time.Time
}

func id(key string) string  { return strconv.FormatUint(xxhash.Sum64String(key), 10) }
func (g *group) id() string { return id(g.tenant.String() + " " + g.name) }
func labelKey(labels map[string]string) string {
	b, _ := json.Marshal(labels)
	return string(b)
}

func (r *rule) evaluate(ctx context.Context, cfg Config, g *group, at time.Time) error {
	started := time.Now()
	s := &r.status
	samples, err := cfg.query(ctx, g, r, at)
	if ctx.Err() != nil {
		// Operator shutdown is not a failed rule evaluation.
		return ctx.Err()
	}
	if err == nil {
		if s.Type == "recording" {
			err = r.record(ctx, cfg, g, samples)
		} else {
			err = r.update(g, samples, at)
		}
	}
	// Keep previously firing alerts alive during a query outage. Only a
	// successful vector evaluation can trigger a transition to resolved.
	if s.Type == "alerting" && ctx.Err() == nil {
		err = errors.Join(err, cfg.notify(ctx, g, r, at))
	}
	s.LastEvaluation = at
	s.EvaluationTime = time.Since(started).Seconds()
	s.LastError = ""
	s.Health = "ok"
	if err != nil {
		s.Health = "err"
		s.LastError = err.Error()
		return fmt.Errorf("%s/%s: %w", g.name, s.Name, err)
	}
	return nil
}

func (r *rule) record(ctx context.Context, cfg Config, g *group, samples []Sample) error {
	seen := map[string]bool{}
	for _, sample := range samples {
		sample.Labels["__name__"] = r.status.Name
		for _, k := range slices.Sorted(maps.Keys(r.status.Labels)) {
			setLabel(sample.Labels, k, r.status.Labels[k])
		}
		key := labelKey(sample.Labels)
		if seen[key] {
			return errors.New("duplicate recording label set")
		}
		seen[key] = true
	}
	r.status.Samples = samples
	if len(samples) == 0 || cfg.RemoteWriteURL == "" {
		return nil
	}
	return cfg.remoteWrite(ctx, g, samples)
}

// Build all instances before publishing transitions. A late template failure
// or a duplicate series must not recover a different, still-firing series.
func (r *rule) update(g *group, samples []Sample, at time.Time) error {
	next := make(map[string]*instance, len(samples))
	groupID := g.id()
	for _, sample := range samples {
		value, _ := strconv.ParseFloat(sample.Value, 64)
		d := templateData{Labels: sample.Labels, Value: value, Type: "vlogs", Expr: r.status.Query, For: r.hold, Interval: g.interval, ActiveAt: at, GroupID: groupID}
		extra, err := r.labels.render(d)
		if err != nil {
			return err
		}
		labels := maps.Clone(sample.Labels)
		for _, k := range slices.Sorted(maps.Keys(extra)) {
			setLabel(labels, k, extra[k])
		}
		setLabel(labels, "alertname", r.status.Name)
		setLabel(labels, "alertgroup", g.name)
		key := labelKey(labels)
		if next[key] != nil {
			return errors.New("duplicate alert label set")
		}
		a := &instance{Alert: Alert{ID: id(groupID + key), GroupID: groupID, RuleID: r.status.ID, Name: r.status.Name, Expression: r.status.Query, Labels: labels, ActiveAt: at, State: "pending"}}
		if old := r.instances[key]; old != nil && old.State != "resolved" {
			*a = *old
			a.missingSince = time.Time{}
			a.Stabilizing = false
		}
		d.ActiveAt = a.ActiveAt
		d.AlertID = a.ID
		d.Labels = labels
		a.Annotations, err = r.annotations.render(d)
		if err != nil {
			return err
		}
		a.Value = sample.Value
		if a.State == "pending" && at.Sub(a.ActiveAt) >= r.hold {
			a.State = "firing"
			a.StartsAt = at
		}
		next[key] = a
	}
	var recovered []*instance
	for key, prev := range r.instances {
		if next[key] != nil || prev.State == "pending" {
			continue
		}
		a := *prev
		if a.State == "firing" {
			if a.missingSince.IsZero() {
				a.missingSince = at
			}
			if at.Sub(a.missingSince) < r.keep {
				a.Stabilizing = true
				next[key] = &a
				continue
			}
			a.State = "resolved"
			a.Stabilizing = false
			a.EndsAt = at
			a.lastSent = time.Time{}
		}
		if at.Sub(a.EndsAt) < 5*time.Minute || at.Sub(a.EndsAt)/4 < g.interval {
			recovered = append(recovered, &a)
		}
	}
	// Retain the most recent recoveries for inspection without keeping
	// unbounded history when a source emits high-cardinality dimensions.
	slices.SortFunc(recovered, func(a, b *instance) int { return b.EndsAt.Compare(a.EndsAt) })
	for i, a := range recovered {
		if i >= 1024 && !a.EndsAt.Equal(at) {
			break
		}
		next[labelKey(a.Labels)] = a
	}
	r.instances = next
	s := &r.status
	s.Alerts = make([]Alert, 0, len(next))
	s.State = "inactive"
	for _, key := range slices.Sorted(maps.Keys(next)) {
		a := next[key]
		s.Alerts = append(s.Alerts, a.Alert)
		if a.State == "firing" || s.State == "inactive" || (a.State == "pending" && s.State == "resolved") {
			s.State = a.State
		}
	}
	return nil
}
