package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/tests/performance/internal/benchserver"
)

func testConfig(t *testing.T) config {
	t.Helper()
	c, err := options([]string{"-reference", "test", "-rows", "10001", "-writers", "4", "-batch", "509", "-rate", "0"})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestBounds(t *testing.T) {
	t.Setenv("OPEN_VLOGS_TEST_REFERENCE_BINARY", "")
	if _, err := options(nil); err == nil {
		t.Fatal("missing reference accepted")
	}
	for _, args := range []string{
		"-rows 4999", "-rows 25000001", "-batch 31", "-batch 8193", "-rate -1", "-rate 1", "-rate 10000001",
		"-writers 65", "-writers 0", "-cpus 0", "-cpus 129", "-event-step 0", "-event-step 1s",
		"-min-free-gib 2", "-min-free-gib 1048577", "-rows 5100 -batch 4096 -writers 2",
		"-batch 1024 -writers 50", "trailing",
	} {
		if _, err := options(append([]string{"-reference", "test"}, strings.Fields(args)...)); err == nil {
			t.Errorf("accepted %q", args)
		}
	}
}

func TestCorpus(t *testing.T) {
	c := testConfig(t)
	w := newWorkload(c)
	seen := map[string]int{}
	var buf []byte
	for i := range w.rows {
		buf = w.appendRow(buf[:0], i)
		if len(buf) > maxRowBuffer || !json.Valid(buf) {
			t.Fatalf("invalid row %d: %d bytes", i, len(buf))
		}
		key := w.buildRow(i).expectedFields()["_stream"]
		seen[key]++
		if (i+1)%totalStreams == 0 {
			if len(seen) != totalStreams {
				t.Fatalf("cycle ended with %d streams", len(seen))
			}
			clear(seen)
		}
		if i%100 != 0 {
			continue
		}
		dec := json.NewDecoder(bytes.NewReader(buf))
		dec.UseNumber()
		var raw map[string]any
		if err := dec.Decode(&raw); err != nil {
			t.Fatal(err)
		}
		if len(raw) != fieldsPerRow {
			t.Fatalf("got %d fields", len(raw))
		}
		got := map[string]string{}
		for k, v := range raw {
			switch k {
			case "message":
				k = "_msg"
			case "timestamp":
				k = "_time"
			}
			got[k] = fmt.Sprint(v)
		}
		got["_stream"] = fmt.Sprintf(`{app="%s",host="%s"}`, got["app"], got["host"])
		if !maps.Equal(got, w.buildRow(i).expectedFields()) {
			t.Fatalf("event %d differs from verifier: %v", i, got)
		}
	}
}

func TestIntervalTruth(t *testing.T) {
	c := testConfig(t)
	for _, step := range []time.Duration{1, 137 * time.Microsecond, 9 * time.Millisecond, 237 * time.Millisecond, 7 * time.Second} {
		c.Step = step
		w := newWorkload(c)
		var want []intervalTruth
		for i := range c.Rows {
			b := c.Start.Add(time.Duration(i) * step).Truncate(w.interval)
			if len(want) == 0 || want[len(want)-1].Bucket != b {
				want = append(want, intervalTruth{Bucket: b, MinSeq: int64(i)})
			}
			last := &want[len(want)-1]
			last.Count++
			last.SumSeq += int64(i)
			last.MaxSeq = int64(i)
		}
		if !slices.Equal(w.truth().Intervals, want) {
			t.Fatalf("incorrect buckets with step %v", step)
		}
	}
}

func TestBoundedGenerator(t *testing.T) {
	c := testConfig(t)
	digest := func(writers int) string {
		w := newWorkload(c)
		stream := startBatchStream(t.Context(), w, writers, 1, 0)
		defer stream.close()
		n := 0
		var size int64
		for i := range w.numBatches {
			item, _, _, ok := stream.next(t.Context(), i%writers)
			if !ok || item.index != i || item.startSeq != n || bytes.Count(item.payload, []byte{'\n'}) != item.rows {
				t.Fatalf("incorrect batch %d", i)
			}
			n += item.rows
			size += int64(len(item.payload))
			stream.recycle(i%writers, item.payload)
		}
		stream.close()
		hash, got := stream.fingerprint()
		if got != size || n != c.Rows || len(hash) != 64 {
			t.Fatalf("digest %s bytes %d/%d rows %d", hash, got, size, n)
		}
		return hash
	}
	first := digest(1)
	if digest(4) != first {
		t.Fatal("writer count changed bytes")
	}
	c.Seed++
	if digest(4) == first {
		t.Fatal("seed ignored")
	}
	// Producers blocked on a full queue or waiting on a timer must drain
	// without a receiver, even when the paced consumer terminates early.
	for _, delay := range []time.Duration{0, time.Hour} {
		stream := startBatchStream(t.Context(), newWorkload(c), 1, 1, delay)
		done := make(chan struct{})
		go func() { stream.close(); close(done) }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("blocked producer")
		}
	}
}

func TestScheduleAndDistribution(t *testing.T) {
	if deadline(25000000, 10000) != 2500*time.Second || deadline(300, 0) != 0 || deadline(1000, 120000) != 8333333 {
		t.Fatal("incorrect deadlines")
	}
	var d []time.Duration
	for i := 100; i > 0; i-- {
		d = append(d, time.Duration(i)*time.Millisecond)
	}
	if l := distribution(d); l != (latency{50, 95, 99, 100}) || distribution(nil) != (latency{}) {
		t.Fatal(l)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if !errors.Is(waitFor(ctx, time.Now().Add(time.Hour)), context.Canceled) {
		t.Fatal("ignored cancellation")
	}
}

func TestSequenceVerification(t *testing.T) {
	var out strings.Builder
	for i := 129; i >= 0; i-- {
		fmt.Fprintf(&out, "{\"seq\":\"%d\"}\n", i)
	}
	s := out.String()
	if n, err := checkSequences(strings.NewReader(s), 130); n != 130 || err != nil {
		t.Fatal(n, err)
	}
	for _, broken := range []string{
		s + s, strings.Replace(s, "127", "63", 1), strings.Replace(s, "127", "0127", 1), strings.Replace(s, "129", "-1", 1),
		strings.Replace(s, "129", "130", 1), strings.TrimPrefix(s, "{\"seq\":\"129\"}\n"), s + "{}", s + "x",
	} {
		if _, err := checkSequences(strings.NewReader(broken), 130); err == nil {
			t.Error("accepted broken projection")
		}
	}
}

func TestBucketVerification(t *testing.T) {
	b := []intervalTruth{{time.Unix(0, 0), 3, 0, 2, 3}}
	s := `{"_time":"1970-01-01T00:00:00Z","n":"3","lo":"0","hi":"2","total":"3e0"}` + "\n"
	if n, err := checkIntervals(strings.NewReader(s), b); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	for _, broken := range []string{"", s + s, "x", strings.Replace(s, "1970", "1971", 1), strings.Replace(s, "3e0", "4", 1), strings.Replace(s, "3e0", "NaN", 1)} {
		if _, err := checkIntervals(strings.NewReader(broken), b); err == nil {
			t.Error("accepted broken bucket")
		}
	}
}

func TestSpaceGuard(t *testing.T) {
	d := t.TempDir()
	for _, file := range []string{"part", "test.wal", "parts.json", ".building-abc"} {
		if err := os.WriteFile(filepath.Join(d, file), []byte("data"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	snap, err := snapshotDir(d, false)
	snap.annotate(16, 32)
	if err != nil || snap.DataBytes != 16 || snap.WALBytes != 4 || snap.TmpBytes != 4 || snap.MetadataBytes != 4 || snap.BytesPerRow != 1 || snap.CompressionRatio != 2 {
		t.Fatal(snap, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	remaining := uint64(101)
	m := startDiskMonitor(ctx, cancel, d, d, 100, time.Millisecond, func(string) (uint64, error) { remaining--; return remaining, nil })
	select {
	case <-ctx.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("disk guard not enforced")
	}
	report, err := m.stop()
	if err == nil || !report.GuardTripped || report.Samples != 2 || report.MinFreeDiskBytes != 99 || report.PeakInflight.DataBytes != 16 {
		t.Fatal(report, err)
	}
}

func TestDoNotRetryWriteErrors(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.Error(w, "unknown commit status", 503)
	}))
	defer server.Close()
	c := testConfig(t)
	c.Writers = 1
	_, err := send(t.Context(), &benchserver.Server{Base: server.URL, Client: server.Client()}, newWorkload(c), c)
	if err == nil || requests.Load() != 1 {
		t.Fatalf("requests %d err %v", requests.Load(), err)
	}
}

func TestReleasedExecutables(t *testing.T) {
	bin, ref := os.Getenv("OPEN_VLOGS_CANONICAL_BINARY"), os.Getenv("OPEN_VLOGS_TEST_REFERENCE_BINARY")
	if bin == "" || ref == "" {
		t.Skip("supply both trusted local executables")
	}
	c := testConfig(t)
	c.Binary = bin
	c.Reference = ref
	c.IncludeBuffered = true
	c.ReferenceFirst = true
	c.CPUs = 2
	r := report{Config: c}
	if err := r.run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(r.Arms) != 3 || r.Arms[0].Target.Label != "victorialogs" {
		t.Fatal("missing comparison")
	}
	for _, a := range r.Arms {
		if a.Writes.Rows != c.Rows || a.Writes.LagMS != nil || a.Verification.Rows != c.Rows || a.AfterStop.DataBytes <= 0 || a.Process == (benchserver.Usage{}) {
			t.Errorf("incomplete arm %s", a.Target.Label)
		}
	}
}
