package alertrules

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/golang/snappy"
	"google.golang.org/protobuf/encoding/protowire"
)

func endpoint(base, suffix string) (string, error) {
	if base == "" {
		return "", nil
	}
	u, err := url.Parse(base)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", errors.New("expected an HTTP(S) base URL without userinfo, query or fragment")
	}
	u.Path = strings.TrimRight(u.Path, "/")
	if !strings.HasSuffix(u.Path, suffix) {
		u.Path += suffix
	}
	return u.String(), nil
}

func (cfg *Config) initSinks() error {
	var err error
	if cfg.NotifierURL, err = endpoint(cfg.NotifierURL, "/api/v2/alerts"); err != nil {
		return fmt.Errorf("notifier: %w", err)
	}
	if cfg.RemoteWriteURL, err = endpoint(cfg.RemoteWriteURL, "/api/v1/write"); err != nil {
		return fmt.Errorf("remote write: %w", err)
	}
	c := http.Client{}
	if cfg.Client != nil {
		c = *cfg.Client
	}
	// A redirect must never forward tenant labels or annotations to another origin.
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	cfg.Client = &c
	return nil
}

func (cfg Config) post(ctx context.Context, g *group, destination string, data []byte, protobuf bool) error {
	ctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, destination, bytes.NewReader(data))
	if err != nil {
		return errors.New("invalid delivery request")
	}
	req.Header.Set("User-Agent", "Open-VLogs-Rules/1")
	g.tenant.SetHeaders(req.Header)
	if protobuf {
		req.Header.Set("Content-Type", "application/x-protobuf")
		req.Header.Set("Content-Encoding", "snappy")
		req.Header.Set("X-Prometheus-Remote-Write-Version", "0.1.0")
	} else {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := cfg.Client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errors.New("delivery request failed")
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("delivery returned HTTP %d", resp.StatusCode)
	}
	return nil
}

type notification struct {
	Labels      map[string]string `json:"labels"`
	Annotations map[string]string `json:"annotations"`
	StartsAt    time.Time         `json:"startsAt"`
	EndsAt      time.Time         `json:"endsAt"`
}

func (cfg Config) notify(ctx context.Context, g *group, r *rule, at time.Time) error {
	if cfg.NotifierURL == "" {
		return nil
	}
	var batch []notification
	var sent []*instance
	for _, key := range slices.Sorted(maps.Keys(r.instances)) {
		a := r.instances[key]
		end := a.EndsAt
		switch a.State {
		case "firing":
			if !a.lastSent.IsZero() && at.Sub(a.lastSent) < cfg.ResendDelay {
				continue
			}
			end = at.Add(g.delay)
			for range 4 {
				end = end.Add(max(g.interval, cfg.ResendDelay))
			}
		case "resolved":
			// An Alertmanager restart may discard a recovery. Refresh its
			// original endsAt for up to five minutes as the Alerts API asks.
			if at.Sub(a.EndsAt) >= 5*time.Minute || (!a.lastSent.IsZero() && at.Sub(a.lastSent) < cfg.ResendDelay) {
				continue
			}
		default:
			continue
		}
		sent = append(sent, a)
		batch = append(batch, notification{a.Labels, a.Annotations, a.StartsAt, end})
	}
	if len(batch) == 0 {
		return nil
	}
	raw, err := json.Marshal(batch)
	if err != nil {
		return err
	}
	if err := cfg.post(ctx, g, cfg.NotifierURL, raw, false); err != nil {
		return fmt.Errorf("alertmanager: %w", err)
	}
	for _, a := range sent {
		a.lastSent = at
	}
	return nil
}

func message(dst []byte, field protowire.Number, value []byte) []byte {
	return protowire.AppendBytes(protowire.AppendTag(dst, field, protowire.BytesType), value)
}

// Prometheus remote-write 1.0. WriteRequest contains repeated TimeSeries,
// each with sorted Labels and a single millisecond Sample from a record rule.
func (cfg Config) remoteWrite(ctx context.Context, g *group, samples []Sample) error {
	var batch []byte
	for _, sample := range samples {
		var series []byte
		for _, k := range slices.Sorted(maps.Keys(sample.Labels)) {
			label := message(nil, 1, []byte(k))
			label = message(label, 2, []byte(sample.Labels[k]))
			series = message(series, 1, label)
		}
		f, err := strconv.ParseFloat(sample.Value, 64)
		if err != nil {
			return err
		}
		ts, err := sample.Timestamp.Float64()
		if err != nil || math.IsNaN(ts) || math.IsInf(ts, 0) || math.Abs(ts) >= math.MaxInt64/1000.0 {
			return errors.New("invalid recording timestamp")
		}
		point := protowire.AppendFixed64(protowire.AppendTag(nil, 1, protowire.Fixed64Type), math.Float64bits(f))
		point = protowire.AppendVarint(protowire.AppendTag(point, 2, protowire.VarintType), uint64(int64(math.Round(ts*1000))))
		series = message(series, 2, point)
		batch = message(batch, 1, series)
	}
	if err := cfg.post(ctx, g, cfg.RemoteWriteURL, snappy.Encode(nil, batch), true); err != nil {
		return fmt.Errorf("remote write: %w", err)
	}
	return nil
}
