package migrate

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

func TestReferenceRecovery(t *testing.T) {
	base, _ := testoracle.Start(t)
	exerciseRecovery(t, base, "unmarked")
}

func TestOpenVLogsRecovery(t *testing.T) {
	exerciseRecovery(t, database(t, nil).URL, "full")
}

func exerciseRecovery(t *testing.T, src, scope string) {
	t.Helper()
	c := testConfig(t)
	c.Reconcile = true
	c.RequireSourceScope = scope == "full"
	c.SourceURL = src
	var requests, probes atomic.Int32
	c.DestinationURL = database(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/insert/native" {
				if r.Header.Get(ingest.NativeExactHeader) != "8:10" || r.URL.Query().Get("preserve_stream_labels") != "1" {
					t.Error("missing exact write protection")
				}
				if r.ContentLength == 0 {
					probes.Add(1)
				} else {
					requests.Add(1)
				}
			}
			next.ServeHTTP(w, r)
		})
	}).URL
	seed(t, c)
	events(t, c, true, -1, 0, 0, 1, 1, 2, 4, 6, 9, 9, 10)
	// Same visible fields and timestamp as source event 4, different labels.
	extra, err := json.Marshal(map[string]string{"_time": logdata.FormatTime(c.Start.UnixNano() + 4), "_msg": "request 4 ⚙", "app": "cart", "zone": "west, \"depot\"\nline"})
	if err != nil {
		t.Fatal(err)
	}
	insert(t, c.DestinationURL, "/insert/jsonline?_stream_fields=app", "application/stream+json", c.DestinationTenant, extra)
	var reports []Report
	record := func(r Report) error { reports = append(reports, r); return nil }
	preview, err := Run(t.Context(), c, nil, record)
	if err != nil || preview.Source != 13 || preview.Destination != 10 || preview.Missing != 6 || preview.Excess != 3 || preview.Covered() || preview.SourceScope != scope || preview.DestinationScope != "full" {
		t.Fatalf("preview: %+v %v", preview, err)
	}
	if requests.Load()+probes.Load() != 0 {
		t.Fatal("preview sent an insert")
	}
	if files, err := os.ReadDir(c.TempDir); err != nil || len(files) > 0 {
		t.Fatalf("preview scratch data: %v %v", files, err)
	}
	for _, r := range reports {
		d, p := r.Before, r.Before.Recovery
		if r.Status != "planned" || p == nil || !d.Spilled || p.Present+d.Missing != d.Source.Count || p.Expected != d.Target.Count+d.Missing ||
			len(p.ExpectedSHA256) != 64 || len(p.MissingSHA256) != 64 || len(p.ExcessSHA256) != 64 ||
			len(p.MissingExamples) == 0 || len(p.ExcessExamples) == 0 || len(d.Gaps) > 0 {
			t.Fatalf("incomplete plan: %+v %+v", d, p)
		}
	}
	original := reports
	reports = nil
	c.Write = true
	repaired, err := Run(t.Context(), c, nil, record)
	if err != nil || repaired.Equal() || !repaired.Covered() || repaired.Missing != 0 || repaired.Excess != 3 || repaired.Destination != 16 || repaired.Acknowledged != 6 {
		t.Fatalf("repair: %+v %v", repaired, err)
	}
	if requests.Load() != 3 || probes.Load() != 1 {
		t.Errorf("requests=%d probes=%d", requests.Load(), probes.Load())
	}
	for i, r := range reports {
		p := original[i].Before.Recovery
		if r.After == nil || r.Status != "repaired" || r.Acknowledged != r.Before.Missing || r.StagedBytes == 0 ||
			r.After.Recovery.identity() != p.identity() || r.After.Target.Digest != p.ExpectedSHA256 || r.After.Missing != 0 {
			t.Fatalf("independent comparison: %+v", r)
		}
	}
	if reports[1].After.Target.Shadows != 1 {
		t.Fatal("lost OTLP resource label")
	}
	c.Resume = true
	checked, err := Run(t.Context(), c, nil, nil)
	if err != nil || checked.Acknowledged != 0 || !checked.Covered() || checked.Excess != 3 {
		t.Fatal("completed resume", checked, err)
	}
	strict := c
	strict.Reconcile, strict.RequireSourceScope = false, false
	if _, err := Run(t.Context(), strict, nil, nil); err == nil || !strings.Contains(err.Error(), "different migration") {
		t.Fatal("strict mode accepted recovery checkpoint", err)
	}
	c.Resume = false
	c.StatePath = filepath.Join(c.TempDir, "independent.json")
	repeat, err := Run(t.Context(), c, nil, nil)
	if err != nil || repeat.Acknowledged != 0 || repeat.Excess != 3 || !repeat.Covered() || requests.Load() != 3 || probes.Load() != 1 {
		t.Fatal("fresh rerun replayed data", repeat, err)
	}
	if scope == "unmarked" {
		c.Write = false
		c.RequireSourceScope = true
		if _, err := Run(t.Context(), c, nil, nil); err == nil {
			t.Error("accepted unmarked source with mandatory scope enabled")
		}
	}
}

func TestRecoveryAfterAmbiguousWrite(t *testing.T) {
	for _, accepted := range []int{0, 1, 2} {
		t.Run(fmt.Sprintf("accepted-%d", accepted), func(t *testing.T) {
			c := testConfig(t)
			c.SourceURL = database(t, nil).URL
			c.Reconcile, c.Write = true, true
			var interrupted atomic.Bool
			c.DestinationURL = database(t, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path != "/insert/native" || r.ContentLength == 0 || !interrupted.CompareAndSwap(false, true) {
						next.ServeHTTP(w, r)
						return
					}
					if accepted > 0 {
						if accepted == 1 {
							data, err := io.ReadAll(r.Body)
							if err != nil || len(data)%2 != 0 {
								t.Error("bad two-row batch")
							}
							r.Body = io.NopCloser(bytes.NewReader(data[:len(data)/2]))
							r.ContentLength = int64(len(data) / 2)
						}
						sink := httptest.NewRecorder()
						next.ServeHTTP(sink, r)
						if sink.Code != 200 {
							t.Errorf("accepted prefix HTTP %d", sink.Code)
						}
					}
					http.Error(w, "interrupted", 503)
				})
			}).URL
			events(t, c, false, 0, 0, 0)
			events(t, c, true, 0, 1, 1, 1, 2)
			partial, err := Run(t.Context(), c, nil, nil)
			if err == nil || !strings.Contains(err.Error(), "uncertain batch") || partial.Acknowledged != 0 {
				t.Fatalf("expected interruption: %+v %v", partial, err)
			}
			c.Resume = true
			repaired, err := Run(t.Context(), c, nil, nil)
			if err != nil || repaired.Acknowledged != uint64(2-accepted) || !repaired.Covered() || repaired.Destination != 7 || repaired.Excess != 4 {
				t.Fatalf("resume: %+v %v", repaired, err)
			}
			events(t, c, true, 2)
			if _, err := Run(t.Context(), c, nil, nil); err == nil || !strings.Contains(err.Error(), "checkpoint") {
				t.Errorf("unnoticed drift in completed window: %v", err)
			}
		})
	}
}

func TestRecoverySpool(t *testing.T) {
	dir := t.TempDir()
	staged, err := newStaging(dir, 2048)
	if err != nil {
		t.Fatal(err)
	}
	defer staged.file.Close()
	input := []byte("synthetic row with private test data")
	for i := 1; i <= 2; i++ {
		if err := staged.add(input, i); err != nil {
			t.Fatal(err)
		}
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
		t.Fatal("staging file remains linked")
	}
	raw := make([]byte, staged.used)
	if _, err := staged.file.ReadAt(raw, 0); err != nil || bytes.Contains(raw, input) {
		t.Fatal("stage contains plaintext", err)
	}
	seen := 0
	if err := staged.replay(t.Context(), func(b []byte, n int) error {
		seen++
		if !bytes.Equal(b, input) || n != seen {
			t.Error("staged contents mismatch")
		}
		return nil
	}); err != nil || seen != 2 {
		t.Fatal("read stage", err)
	}
	if err := staged.add(make([]byte, 2048), 1); err == nil {
		t.Error("ignored staging limit")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := staged.replay(ctx, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := staged.file.WriteAt([]byte{raw[frameHeader] ^ 0x01}, frameHeader); err != nil {
		t.Fatal(err)
	}
	if err := staged.replay(t.Context(), func([]byte, int) error { t.Fatal("unverified data reached writer"); return nil }); err == nil {
		t.Fatal("accepted changed staging data")
	}
}

func TestRecoveryOptions(t *testing.T) {
	base := testConfig(t)
	for _, change := range []func(*Config){
		func(c *Config) { c.End = time.Now().Add(time.Hour) },
		func(c *Config) { c.Write = true; c.StageLimit = 0 },
		func(c *Config) { c.Reconcile = false; c.End = time.Now().Add(time.Hour) },
		func(c *Config) { c.Reconcile = false; c.Write = true; c.StageLimit = 0 },
	} {
		c := base
		c.Reconcile = true
		c.SourceURL, c.DestinationURL = "http://127.0.0.1:1", "http://127.0.0.1:2"
		change(&c)
		if err := c.validate(); err == nil {
			t.Error("unsafe recovery configuration accepted")
		}
	}
}

func TestRecoveryPlanWithPermutedDuplicates(t *testing.T) {
	rnd := rand.New(rand.NewPCG(2, 113))
	type occurrence struct {
		key    digest
		source bool
	}
	var rows []occurrence
	truth := map[digest]pair{}
	for range 1703 {
		key := digest(sha256.Sum256([]byte{byte(rnd.IntN(173))}))
		left := rnd.IntN(10) < 6
		counts := truth[key]
		if left {
			counts.source++
		} else {
			counts.target++
		}
		truth[key] = counts
		rows = append(rows, occurrence{key, left})
	}
	// Independently construct the three result datasets. Compare their
	// ordinary fingerprints with the planner, including after disk merges.
	build := func(count func(pair) uint64) Side {
		v := newInventory(1000, t.TempDir())
		defer v.close()
		for key, n := range truth {
			for range count(n) {
				if err := v.add(t.Context(), key, true); err != nil {
					t.Fatal(err)
				}
			}
		}
		d, err := v.inspect(t.Context(), 0)
		if err != nil {
			t.Fatal(err)
		}
		return d.Source
	}
	missing := build(func(p pair) uint64 { return p.source - min(p.source, p.target) })
	excess := build(func(p pair) uint64 { return p.target - min(p.source, p.target) })
	expected := build(func(p pair) uint64 { return max(p.source, p.target) })
	var initial *RecoveryPlan
	for _, limit := range []int{1024, 79, 45, 32, 7} {
		rnd.Shuffle(len(rows), func(i, j int) { rows[i], rows[j] = rows[j], rows[i] })
		v := newInventory(limit, t.TempDir())
		t.Cleanup(v.close)
		for _, e := range rows {
			if err := v.add(t.Context(), e.key, e.source); err != nil {
				t.Fatal(err)
			}
		}
		if err := v.finish(t.Context()); err != nil {
			t.Fatal(err)
		}
		d, err := v.compare(t.Context(), 10, true)
		if err != nil {
			t.Fatal(err)
		}
		v.close()
		p := d.Recovery
		if p == nil || d.Missing != missing.Count || p.MissingSHA256 != missing.Digest || d.Excess != excess.Count || p.ExcessSHA256 != excess.Digest ||
			p.Expected != expected.Count || p.ExpectedSHA256 != expected.Digest || p.Present+d.Missing != d.Source.Count {
			t.Fatalf("incorrect plan with %d hash slots: %+v", limit, p)
		}
		if initial != nil && !reflect.DeepEqual(initial, p) {
			t.Fatal("plan changed with order or spill threshold")
		}
		initial = p
	}
}

func TestPendingRecoveryBindsExpectedContents(t *testing.T) {
	c := testConfig(t)
	c.Write, c.Reconcile = true, true
	j, err := openJournal(c)
	if err != nil {
		t.Fatal(err)
	}
	p := &RecoveryPlan{Expected: 7, ExpectedSHA256: strings.Repeat("a", 64), ExcessSHA256: strings.Repeat("b", 64)}
	id := p.identity()
	j.Pending = &pending{Source: Side{Count: 3}, Initial: Side{Count: 5}, Recovery: &id, InFlight: 2}
	if err := j.save(); err != nil {
		j.close()
		t.Fatal(err)
	}
	j.close()
	c.Resume = true
	j, err = openJournal(c)
	if err != nil {
		t.Fatal(err)
	}
	defer j.close()
	work := job{config: c, state: j}
	window := interval{c.Start.UnixNano(), c.Start.Add(c.Window).UnixNano()}
	d := Diff{Source: Side{Count: 3}, Target: Side{Count: 6}, Recovery: p}
	if err := work.checkResume(window, d); err != nil {
		t.Fatal(err)
	}
	p.ExcessSHA256 = strings.Repeat("c", 64)
	if err := work.checkResume(window, d); err == nil {
		t.Error("accepted changed extras")
	}
	p.ExcessSHA256 = id.Excess
	p.ExpectedSHA256 = strings.Repeat("d", 64)
	if err := work.checkResume(window, d); err == nil {
		t.Error("accepted changed target plan")
	}
}
