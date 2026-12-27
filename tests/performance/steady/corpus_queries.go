package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/tests/performance/internal/benchserver"
)

type queryTiming struct {
	First   float64   `json:"first_ms"`
	Warm    latency   `json:"warm_ms"`
	Samples []float64 `json:"samples_ms"`
	Rows    int       `json:"rows"`
}

type corpusQuery struct {
	name, query string
	window      time.Duration
	key         string // group output may arrive in either order
	expected    []map[string]string
}

// Query shapes adapted from VictoriaMetrics/logs-benchmark
// internal/systems/victorialogs.go (see fixture/LICENSE).
// Keep the workloads and windows of the VictoriaLogs adapter. End between
// timestamps to avoid differences in inclusive and exclusive upper bounds.
func (c *corpus) queries() ([]corpusQuery, error) {
	errs, err := c.errors.latest(100)
	if err != nil {
		return nil, err
	}
	common, err := c.program.latest(100)
	if err != nil {
		return nil, err
	}
	return []corpusQuery{
		{"recent_errors", "level:=error | sort by (_time) desc | limit 100", 5 * time.Minute, "", errs},
		{"errors_by_app", "level:=error | stats by (app) count() hits", time.Hour, "app", groupedCounts("app", c.byApp)},
		{"app_errors", fmt.Sprintf("{app=%q} level:=error | stats count() hits", c.info.App), time.Hour, "", []map[string]string{{"hits": strconv.Itoa(c.byApp[c.info.App])}}},
		{"needle", "\"7f3c9a2e-bench-needle\" | limit 10", 24 * time.Hour, "", nil},
		{"common_token", "\"program\" | sort by (_time) desc | limit 100", time.Hour, "", common},
		{"time_buckets", "* | stats by (_time:1m) count() hits", time.Hour, "_time", groupedCounts("_time", c.byMinute)},
	}, nil
}

func windowForm(q string, start, end time.Time) []byte {
	return []byte(url.Values{"query": {q}, "start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}, "allow_partial_response": {"0"}}.Encode())
}

func (q corpusQuery) check(raw []byte) error {
	var got []map[string]string
	for line := range bytes.Lines(raw) {
		var m map[string]string
		if err := json.Unmarshal(line, &m); err != nil {
			return err
		}
		if t, ok := m["_time"]; ok {
			ts, e := time.Parse(time.RFC3339Nano, t)
			if e != nil {
				return e
			}
			m["_time"] = ts.UTC().Format(time.RFC3339Nano)
		}
		if _, ok := m["_msg"]; ok {
			if m["_stream_id"] == "" {
				return errors.New("missing _stream_id")
			}
			delete(m, "_stream_id")
		}
		got = append(got, m)
	}
	if len(got) != len(q.expected) {
		return fmt.Errorf("got %d rows, expected %d", len(got), len(q.expected))
	}
	if q.key != "" {
		cmp := func(a, b map[string]string) int { return strings.Compare(a[q.key], b[q.key]) }
		slices.SortFunc(got, cmp)
		slices.SortFunc(q.expected, cmp)
	}
	for i, want := range q.expected {
		if !maps.Equal(got[i], want) {
			for k, v := range want {
				if got[i][k] != v {
					return fmt.Errorf("row %d field %s differs from input", i, k)
				}
			}
			return fmt.Errorf("row %d contains unexpected fields", i)
		}
	}
	return nil
}

func (a *arm) timeQueries(ctx context.Context, s *benchserver.Server, w *workloadSpec, runs int) error {
	qs, err := w.corpus.queries()
	if err != nil {
		return err
	}
	end := w.timestamp(w.rows).Add(-w.step / 2)
	rng := rand.New(rand.NewPCG(21, 59))
	a.Queries = map[string]*queryTiming{}
	durations := make(map[string][]time.Duration)
	for k := 0; k <= runs; k++ {
		if k != 0 {
			rng.Shuffle(len(qs), func(i, j int) { qs[i], qs[j] = qs[j], qs[i] })
		}
		for _, q := range qs {
			body := windowForm(q.query, end.Add(-q.window), end)
			begin := time.Now()
			_, out, err := s.Call(ctx, queryPath, body)
			d := time.Since(begin)
			if err == nil {
				err = q.check(out)
			}
			if err != nil {
				return fmt.Errorf("%s pass %d: %w", q.name, k, err)
			}
			if k == 0 {
				a.Queries[q.name] = &queryTiming{First: ms(d), Rows: len(q.expected)}
			} else {
				durations[q.name] = append(durations[q.name], d)
				t := a.Queries[q.name]
				t.Samples = append(t.Samples, ms(d))
			}
		}
	}
	for name, d := range durations {
		a.Queries[name].Warm = distribution(d)
	}
	return nil
}

// The original generator has no sequence column. Its fixed event-time
// grid is unique. Use one bit per possible time and reject gaps, duplicate
// events, and values between grid points after a complete restart.
func (w *workloadSpec) checkTimestamps(r io.Reader) (int, error) {
	bits := make([]uint64, (w.rows+63)/64)
	scan := bufio.NewScanner(r)
	n := 0
	for scan.Scan() {
		line := scan.Bytes()
		var field struct {
			Time string `json:"_time"`
		}
		if err := json.Unmarshal(line, &field); err != nil {
			return n, err
		}
		t, err := time.Parse(time.RFC3339Nano, field.Time)
		if err != nil {
			return n, err
		}
		delta := t.Sub(w.start)
		if delta < 0 || delta%w.step != 0 || delta/w.step >= time.Duration(w.rows) {
			return n, fmt.Errorf("off-grid timestamp %v", t)
		}
		i := int(delta / w.step)
		bit := uint64(1) << (i & 63)
		if bits[i>>6]&bit != 0 {
			return n, fmt.Errorf("duplicate event %d", i)
		}
		bits[i>>6] |= bit
		n++
	}
	if err := scan.Err(); err != nil {
		return n, err
	}
	if n != w.rows {
		return n, fmt.Errorf("saw %d unique timestamps, expected %d", n, w.rows)
	}
	return n, nil
}

func (a *arm) verifyCorpus(ctx context.Context, s *benchserver.Server, w *workloadSpec, runs int) error {
	if err := a.timeQueries(ctx, s, w, runs); err != nil {
		return err
	}
	start := time.Now()
	cr := w.corpus
	v := &a.Verification
	v.Bucket = "1m"
	v.Buckets = len(cr.byMinute)
	_, out, err := s.Call(ctx, queryPath, benchserver.Form("* | stats count() n, count_uniq(_stream) streams"))
	if err != nil {
		return err
	}
	expect := corpusQuery{expected: []map[string]string{{"n": strconv.Itoa(w.rows), "streams": strconv.Itoa(cr.streams)}}}
	if err = expect.check(out); err != nil {
		return fmt.Errorf("post-restart totals: %w", err)
	}
	v.Streams = cr.streams
	_, err = s.Request(ctx, queryPath, benchserver.Form("* | fields _time"), func(r io.Reader) error {
		n, e := w.checkTimestamps(r)
		v.Timestamps = n
		return e
	})
	if err != nil {
		return err
	}
	for _, row := range cr.samples {
		t, err := time.Parse(time.RFC3339Nano, row["_time"])
		if err != nil {
			return err
		}
		_, out, err := s.Call(ctx, queryPath, windowForm("*", t.Add(-w.step/2), t.Add(w.step/2)))
		if err != nil {
			return err
		}
		one := corpusQuery{expected: []map[string]string{row}}
		if err = one.check(out); err != nil {
			return fmt.Errorf("sample %d: %w", v.FullRows, err)
		}
		v.FullRows++
	}
	v.Elapsed = ms(time.Since(start))
	return nil
}
