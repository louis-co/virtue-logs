package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/tests/performance/internal/benchserver"
)

func example(t *testing.T) *fixture {
	t.Helper()
	cfg, err := options([]string{"-reference", "local", "-rows", "311", "-batch", "47", "-queries", "25", "-duration=0"})
	if err != nil {
		t.Fatal(err)
	}
	f, err := generate(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func TestMixedReplayIdentity(t *testing.T) {
	f := example(t)
	cfg := f.cfg
	cfg.Batch = 103
	g, err := generate(cfg)
	if err != nil {
		t.Fatal(err)
	}
	all := append(slices.Clone(f.seedBody), bytes.Join(f.batches, nil)...)
	digest := sha256.Sum256(all)
	if f.info.Bytes != len(all) || f.info.SHA256 != hex.EncodeToString(digest[:]) || f.info.SHA256 != g.info.SHA256 {
		t.Fatal("payload changed with batching or hash mismatch")
	}
	if f.info.Duplicates != 6 || f.upper.n != baseline+311 || f.lower.n != baseline || len(f.batches) != 7 {
		t.Fatal("wrong row accounting")
	}
	p := f.progress()
	for i := range f.batches {
		if n := bytes.Count(f.batches[i], []byte{'\n'}); n != f.rowsInBatch(i) || n != f.deltas[i].n {
			t.Fatal(i, n)
		}
	}
	// The second batch begins with a copy of the last row of the first.
	id := baseline + 46
	p.submit(1, f.deltas[1])
	_, limit := p.snapshot()
	p.submit(0, f.deltas[0])
	if f.available(p, limit, id) != 1 || f.available(p, limit+1, id) != 2 || f.multiplicity(id+1) != 0 {
		t.Fatal("submission order or duplicate bound lost")
	}
	for i := 2; i < len(f.batches); i++ {
		p.submit(i, f.deltas[i])
	}
	if all, _ := p.snapshot(); all != f.upper {
		t.Fatal("group accounting differs from original")
	}
}

func asOutput(e event) row {
	return row{
		"_msg": e.Message, "_time": e.Timestamp, "seq": strconv.Itoa(e.ID),
		"_stream": fmt.Sprintf(`{app=%q,region=%q}`, e.App, e.Region), "_stream_id": "synthetic",
		"app": e.App, "region": e.Region, "level": e.Level, "status": strconv.Itoa(e.Status),
		"duration_ms": strconv.Itoa(e.Duration), "units": strconv.Itoa(e.Units), "trace_id": e.Trace,
	}
}

func encodeRows(rows ...row) []byte {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, r := range rows {
		if err := enc.Encode(r); err != nil {
			panic(err)
		}
	}
	return buf.Bytes()
}

func syntheticAnswers(f *fixture, c counts) map[string][]byte {
	totals := row{"n": strconv.Itoa(c.n)}
	for i, level := range levels {
		totals[level] = strconv.Itoa(c.levels[i])
	}
	var groups, latest []row
	for i, app := range apps {
		groups = append(groups, row{"app": app, "n": strconv.Itoa(c.byApp[i]), "units": strconv.Itoa((i + 1) * c.byApp[i])})
	}
	for i := range latestLimit {
		latest = append(latest, asOutput(f.event(idFor(c.n-i-1))))
	}
	return map[string][]byte{
		"totals": encodeRows(totals), "services": encodeRows(groups...), "latest": encodeRows(latest...),
		"phrase": encodeRows(row{"n": totals["error"]}), "trace": encodeRows(asOutput(f.probe)),
	}
}

func TestMixedConcurrentChecks(t *testing.T) {
	f := example(t)
	current := f.progress()
	initial, complete := syntheticAnswers(f, f.lower), syntheticAnswers(f, f.upper)
	for _, family := range families {
		if _, err := f.validate(family, initial[family], current); err != nil {
			t.Fatal(family, err)
		}
		if _, err := f.validate(family, complete[family], nil); err != nil {
			t.Fatal(family, err)
		}
		if family != "trace" {
			if _, err := f.validate(family, complete[family], current); err == nil {
				t.Fatal("unsubmitted data", family)
			}
			if _, err := f.validate(family, initial[family], nil); err == nil {
				t.Fatal("stale result after flush", family)
			}
		}
		if _, err := f.validate(family, []byte{}, current); err == nil {
			t.Fatal("empty", family)
		}
	}
	for i, d := range f.deltas {
		current.submit(i, d)
	}
	for _, family := range families {
		if _, err := f.validate(family, initial[family], current); err != nil {
			t.Fatal("delayed visibility", family, err)
		}
	}
	for family, field := range map[string]string{"totals": "error", "services": "units", "latest": "_time", "trace": "_msg", "phrase": "n"} {
		bad := bytes.Replace(complete[family], []byte(strconv.Quote(field)+`:"`), []byte(strconv.Quote(field)+`:"wrong`), 1)
		if _, err := f.validate(family, bad, current); err == nil {
			t.Fatalf("accepted wrong %s in %s", field, family)
		}
	}
}

func TestMixedRestartAudit(t *testing.T) {
	f := example(t)
	records := make([]row, f.upper.n)
	for i := range records {
		records[i] = asOutput(f.event(idFor(len(records) - 1 - i)))
	}
	audit := func(rows []row) error { _, err := f.audit(bytes.NewReader(encodeRows(rows...))); return err }
	if err := audit(records); err != nil {
		t.Fatal(err)
	}
	if audit(records[:len(records)-1]) == nil {
		t.Fatal("missed a missing row")
	}
	extra := slices.Clone(records)
	extra[0] = extra[1]
	if audit(extra) == nil {
		t.Fatal("missed excess multiplicity with equal row count")
	}
	for _, field := range []string{"seq", "level", "_time", "app", "_msg", "_stream", "_stream_id", "unexpected"} {
		bad := slices.Clone(records)
		bad[0] = asOutput(f.event(f.upper.n - 1))
		bad[0][field] = "wrong"
		if field == "_stream_id" {
			bad[0][field] = ""
		}
		if audit(bad) == nil {
			t.Fatal("accepted changed", field)
		}
	}
}

func TestMixedSchedulingAndQuantiles(t *testing.T) {
	for i, want := range []time.Duration{0, 0, 5 * time.Millisecond, 5 * time.Millisecond, 10 * time.Millisecond} {
		if v := due(i, 5, 2, 10*time.Millisecond); v != want {
			t.Fatal(i, v, want)
		}
	}
	var samples []sample
	for i := range 100 {
		samples = append(samples, sample{status: 200, finish: time.Duration(i+1) * time.Millisecond})
	}
	samples = append(samples, sample{status: 429, finish: time.Second, err: errors.New("rate limited")}, sample{})
	report, elapsed := summarize(samples, true, 0)
	if report.Planned != 102 || report.Completed != 101 || report.OK != 100 || report.Errors != 1 || report.Statuses["429"] != 1 ||
		elapsed != time.Second || *report.Latency != (percentiles{50, 95, 99, 100}) {
		t.Fatalf("%+v", report)
	}
	writes := []sample{{start: 7, finish: 9}, {start: 1, finish: 3}, {start: 2, finish: 6}, {start: 9, finish: 12, err: errors.New("failed")}}
	reads := []sample{{start: 9, finish: 11}, {start: 3, finish: 4}, {start: 6, finish: 7}, {start: 5, finish: 8}, {start: 2, finish: 6, err: errors.New("failed")}}
	if got := overlaps(writes, reads); !slices.Equal(got, []time.Duration{1, 3}) {
		t.Fatal(got)
	}
	if got := overlaps(writes, []sample{{start: 6, finish: 7}}); len(got) != 0 {
		t.Fatal("counted gap as overlap")
	}
}

func TestMixedRejectsNoOpParameters(t *testing.T) {
	for _, arg := range []string{"-batch=0", "-rows=0", "-rows=250", "-writers=0", "-readers=0", "-queries=0", "-cpus=0", "-duration=-1s", "-event-step=0", "-start=invalid", "-rows=99999999"} {
		if _, err := options([]string{"-reference=local", arg}); err == nil {
			t.Fatal("accepted", arg)
		}
	}
}

func TestMixedRejectsBlindSuccessAndPartialResponses(t *testing.T) {
	f := example(t)
	f.cfg.RequireLive = true
	initial := syntheticAnswers(f, f.lower)
	replies := map[string][]byte{}
	for name, q := range f.info.Queries {
		replies[q] = initial[name]
	}
	for _, mode := range []string{"stale", "partial", "error"} {
		t.Run(mode, func(t *testing.T) {
			wrote, read := make(chan struct{}), make(chan struct{})
			var beginWrite, beginRead sync.Once
			httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/internal/force_flush" {
					return
				}
				if r.URL.Path == "/insert/jsonline" {
					beginWrite.Do(func() { close(wrote) })
					select {
					case <-read:
					case <-r.Context().Done():
					}
					return
				}
				select {
				case <-wrote:
				case <-r.Context().Done():
					return
				}
				beginRead.Do(func() { close(read) })
				switch mode {
				case "error":
					w.WriteHeader(http.StatusTooManyRequests)
					return
				case "partial":
					w.Header().Set("VL-Partial-Response", "true")
				}
				_, _ = w.Write(replies[r.FormValue("query")])
			}))
			defer httpServer.Close()
			local := &benchserver.Server{Base: httpServer.URL, Client: httpServer.Client()}
			local.Client.Timeout = 2 * time.Second
			out, err := f.mix(t.Context(), local)
			if err == nil || out.Acked != f.cfg.Rows {
				t.Fatal("accepted invalid run", mode, err, out.Acked)
			}
			if mode == "stale" {
				if out.Reads.OK != f.cfg.Queries || out.Overlap == 0 || !strings.Contains(err.Error(), "baseline") {
					t.Fatal("did not flag stale populations", out.Reads, err)
				}
				return
			}
			if out.Reads.Errors != f.cfg.Queries || out.Reads.Latency != nil || out.Reads.OK != 0 {
				t.Fatal("failure timings counted as success", out.Reads)
			}
			if mode == "error" && out.Reads.Statuses["429"] != f.cfg.Queries {
				t.Fatal(out.Reads.Statuses)
			}
		})
	}
}

func TestMixedLoopback(t *testing.T) {
	local, ref := os.Getenv("OPEN_VLOGS_MIXED_BINARY"), os.Getenv("OPEN_VLOGS_TEST_REFERENCE_BINARY")
	if local == "" || ref == "" || testing.Short() {
		t.Skip("set both local binary paths to run paired process tests")
	}
	scratch := t.TempDir()
	t.Setenv("TMPDIR", scratch)
	cfg, err := options([]string{"-binary", local, "-reference", ref, "-rows", "1200", "-batch", "95", "-queries", "25", "-duration", "300ms", "-cpus", "2", "-include-buffered", "-reference-first"})
	if err != nil {
		t.Fatal(err)
	}
	out, err := run(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Arms) != 3 {
		t.Fatal("missing arm")
	}
	for i, a := range out.Arms {
		want := []string{"reference-default", "sync", "buffered"}[i]
		if a.Target.Durability != want || !a.Valid || a.Mixed.Reads.OK != cfg.Queries || a.Mixed.Overlap == 0 ||
			a.Mixed.Posts.OK != out.Input.Batches || a.Mixed.Acked != cfg.Rows || a.VerifiedQueries != len(families) ||
			a.RestoredRows != baseline+cfg.Rows || a.FlushedRows != a.RestoredRows || a.DataBytes == 0 {
			t.Fatalf("%s: %v, reads %+v, writes %+v", want, a.Errors, a.Mixed.Reads, a.Mixed.Posts)
		}
	}
	if !out.Valid {
		t.Fatal("valid arms produced an invalid report")
	}
	if files, err := os.ReadDir(scratch); err != nil || len(files) > 0 {
		t.Fatal("left temporary files", files, err)
	}
}
