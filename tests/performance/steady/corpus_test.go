package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/tests/performance/internal/benchserver"
)

func corpusOptions(t *testing.T, args ...string) config {
	t.Helper()
	c, err := options(append([]string{"-reference", "test", "-upstream", "test", "-rows", "5003", "-writers", "1", "-batch", "509", "-rate", "0"}, args...))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestCorpusOptions(t *testing.T) {
	c := corpusOptions(t)
	if c.QueryRuns != 11 || c.Seed != 1 || c.Step != time.Millisecond {
		t.Fatal(c)
	}
	for _, args := range []string{"-query-runs 3", "-upstream file -seed 3", "-upstream file -event-step 1ms", "-upstream file -query-runs -1", "-upstream file -query-runs 102", "-upstream file -writers 64 -batch 8192"} {
		if _, err := options(append([]string{"-reference", "test"}, strings.Fields(args)...)); err == nil {
			t.Errorf("accepted %s", args)
		}
	}
}

func corpusFixture(t *testing.T, w *workloadSpec) (*os.File, []byte) {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "events")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	var b bytes.Buffer
	for i := 0; i < w.rows+1; i++ {
		msg := []string{"program!", "programming", "run program.", "a_program"}[i%4]
		fmt.Fprintf(&b, `{"timestamp":%q,"host":"node","app":"app%d","level":%q,"message":%q,"n":%d,"wide":9007199254740993,"optional":""}`+"\n",
			w.timestamp(i).Format(time.RFC3339Nano), i%2, []string{"error", "warn", "info"}[i%3], msg, i)
	}
	if _, err = f.Write(b.Bytes()); err != nil {
		t.Fatal(err)
	}
	if _, err = f.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	last := bytes.LastIndexByte(b.Bytes()[:b.Len()-1], '\n') + 1
	return f, b.Bytes()[:last]
}

func TestCorpusProof(t *testing.T) {
	c := corpusOptions(t)
	w := newWorkload(c)
	f, input := corpusFixture(t, w)
	if err := w.loadCorpus(t.Context(), f); err != nil {
		t.Fatal(err)
	}
	cr := w.corpus
	if cr.info.Bytes != int64(len(input)) || cr.info.SHA256 != fmt.Sprintf("%x", sha256.Sum256(input)) || cr.info.VerifiedRevision != "" || cr.info.App != "app0" || cr.streams != 2 || len(cr.samples) != 5 {
		t.Fatal(cr.info)
	}
	if cr.program.n != 2502 || cr.errors.n != 1668 || !maps.Equal(cr.byApp, map[string]int{"app0": 834, "app1": 834}) || !maps.Equal(cr.byMinute, map[string]int{"2024-01-02T00:00:00Z": 5003}) {
		t.Fatal(cr.program.n, cr.errors.n, cr.byApp, cr.byMinute)
	}
	qs, err := cr.queries()
	if err != nil || len(qs) != 6 {
		t.Fatal(err, len(qs))
	}
	first := qs[0].expected[0]
	if len(qs[0].expected) != 100 || first["n"] != "5001" || qs[0].expected[99]["n"] != "4704" || first["_stream"] != `{app="app1",host="node"}` || first["wide"] != "9007199254740993" || qs[4].expected[0]["n"] != "5002" || len(qs[3].expected) != 0 {
		t.Fatal(first)
	}
	if _, ok := first["optional"]; ok {
		t.Fatal("empty field emitted")
	}
	if err := qs[1].check([]byte("{\"app\":\"app1\",\"hits\":\"834\"}\n{\"app\":\"app0\",\"hits\":\"834\"}\n")); err != nil {
		t.Fatal(err)
	}
	if err := qs[2].check([]byte(`{"hits":"833"}`)); err == nil {
		t.Fatal("bad count accepted")
	}
	var rows bytes.Buffer
	enc := json.NewEncoder(&rows)
	for i, m := range qs[0].expected {
		v := maps.Clone(m)
		v["_stream_id"] = "different-in-each-engine"
		if err := enc.Encode(v); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			expect := corpusQuery{expected: []map[string]string{m}}
			if err := expect.check(bytes.Replace(rows.Bytes(), []byte("_stream_id"), []byte("unknown"), 1)); err == nil {
				t.Fatal("missing stream ID accepted")
			}
		}
	}
	if err := qs[0].check(rows.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := qs[0].check(bytes.Replace(rows.Bytes(), []byte("5001"), []byte("5002"), 1)); err == nil {
		t.Fatal("wrong row accepted")
	}
	if err := qs[3].check([]byte("{}")); err == nil {
		t.Fatal("false match accepted")
	}
	var got bytes.Buffer
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if r.RequestURI == insertPath {
			io.Copy(&got, r.Body)
		} else if r.RequestURI != "/internal/force_flush" {
			t.Errorf("unexpected endpoint %q", r.RequestURI)
		}
		rw.WriteHeader(204)
	}))
	s := &benchserver.Server{Base: server.URL, Client: server.Client()}
	_, err = send(t.Context(), s, w, c)
	server.Close()
	if err != nil || !bytes.Equal(got.Bytes(), input) {
		t.Fatal("replay did not preserve bytes", err, got.Len(), len(input))
	}
}

func TestCorpusDetectsChangedInput(t *testing.T) {
	for _, mut := range []string{"overwrite", "truncate", "wrong timestamp", "missing line", "invalid JSON", "missing label", "needle"} {
		t.Run(mut, func(t *testing.T) {
			c := corpusOptions(t)
			w := newWorkload(c)
			f, input := corpusFixture(t, w)
			if mut != "overwrite" && mut != "truncate" {
				switch mut {
				case "wrong timestamp":
					input = bytes.Replace(input, []byte("000123Z"), []byte("000124Z"), 1)
				case "missing line":
					input = input[:len(input)-1]
				case "invalid JSON":
					input[0] = '?'
				case "missing label":
					input = bytes.Replace(input, []byte(`"host"`), []byte(`"node"`), 1)
				case "needle":
					input = bytes.Replace(input, []byte("program!"), []byte("7f3c9a2e-bench-needle"), 1)
				}
				if err := f.Truncate(0); err != nil {
					t.Fatal(err)
				}
				if _, err := f.WriteAt(input, 0); err != nil {
					t.Fatal(err)
				}
				if err := w.loadCorpus(t.Context(), f); err == nil {
					t.Fatal("invalid source accepted")
				}
				return
			}
			if err := w.loadCorpus(t.Context(), f); err != nil {
				t.Fatal(err)
			}
			if mut == "overwrite" {
				if _, err := f.WriteAt([]byte("X"), 1); err != nil {
					t.Fatal(err)
				}
			} else if err := f.Truncate(1); err != nil {
				t.Fatal(err)
			}
			var calls atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
			defer s.Close()
			if _, err := send(t.Context(), &benchserver.Server{Base: s.URL, Client: s.Client()}, w, c); err == nil || calls.Load() != 0 {
				t.Fatal("sent changed source", err, calls.Load())
			}
		})
	}
}

func TestCorpusTimeGrid(t *testing.T) {
	w := newWorkload(corpusOptions(t))
	w.rows = 65
	var b strings.Builder
	for i := 64; i > 0; i-- {
		fmt.Fprintf(&b, "{\"_time\":%q}\n", w.timestamp(i).Format(time.RFC3339Nano))
	}
	prefix := b.String()
	for _, offset := range []time.Duration{0, 1, -1, w.step, 65 * w.step} {
		line := fmt.Sprintf("{\"_time\":%q}", w.start.Add(offset).Format(time.RFC3339Nano))
		n, err := w.checkTimestamps(strings.NewReader(prefix + line))
		if (err == nil) != (offset == 0) || (err == nil && n != 65) {
			t.Fatal(offset, n, err)
		}
	}
	if _, err := w.checkTimestamps(strings.NewReader(prefix)); err == nil {
		t.Fatal("missing event accepted")
	}
}

func TestUpstreamExecutables(t *testing.T) {
	bin, ref, input := os.Getenv("OPEN_VLOGS_CANONICAL_BINARY"), os.Getenv("OPEN_VLOGS_TEST_REFERENCE_BINARY"), os.Getenv("OPEN_VLOGS_TEST_UPSTREAM")
	if bin == "" || ref == "" || input == "" {
		t.Skip("supply two trusted server executables and the pinned 64k+ fixture")
	}
	c := corpusOptions(t, "-rows", "64000", "-binary", bin, "-reference", ref, "-upstream", input, "-query-runs", "3", "-writers", "4", "-cpus", "2", "-batch", "2000")
	r := report{Config: c}
	if err := r.run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(r.Arms) != 2 || r.Source == nil || r.Source.VerifiedRevision == "" || r.Schema != "open-vlogs-upstream-v1" {
		t.Fatal("missing source proof", r.Source)
	}
	for _, a := range r.Arms {
		if a.Verification.Timestamps != c.Rows || a.Verification.Rows != 0 || a.Verification.FullRows != 5 || a.Verification.Buckets != 2 || len(a.Queries) != 6 || a.Writes.InputBytes != r.Source.Bytes {
			t.Fatal(a.Target.Label, a.Verification)
		}
		for name, q := range a.Queries {
			if len(q.Samples) != 3 || q.First <= 0 || q.Warm.P50 <= 0 {
				t.Errorf("%s: %+v", name, q)
			}
		}
	}
}

func TestStageUpstream(t *testing.T) {
	c := corpusOptions(t, "-upstream", "-", "-writers", "3")
	w := newWorkload(c)
	_, data := corpusFixture(t, w)
	// Fill the first batch to capacity so there is no room even for
	// compressed bytes. The other batches should use S2.
	var input bytes.Buffer
	for i, line := range bytes.SplitAfter(data, []byte("\n")) {
		if i < c.Batch {
			input.Write(bytes.Repeat([]byte(" "), maxRowBuffer-len(line)))
		}
		input.Write(line)
	}
	f, err := os.CreateTemp(t.TempDir(), "stage")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err = w.indexCorpus(t.Context(), bytes.NewReader(input.Bytes()), f, 1); err != nil {
		t.Fatal(err)
	}
	cr := w.corpus
	stat, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if cr.info.StagedBytes != stat.Size() || stat.Size() >= cr.info.Bytes || cr.info.Bytes != int64(input.Len()) || cr.info.PackedBatches != w.numBatches-1 || cr.batches[0].packed != 0 || cr.info.SHA256 != fmt.Sprintf("%x", sha256.Sum256(input.Bytes())) {
		t.Fatal(cr.info)
	}
	stream := startBatchStream(t.Context(), w, c.Writers, 1, 0)
	defer stream.close()
	var got bytes.Buffer
	for i := range w.numBatches {
		worker := i % c.Writers
		item, _, _, ok := stream.next(t.Context(), worker)
		if !ok || item.err != nil || item.index != i {
			t.Fatalf("batch %d ok=%t err=%v", i, ok, item.err)
		}
		got.Write(item.payload)
		stream.recycle(worker, item.payload)
	}
	if !bytes.Equal(got.Bytes(), input.Bytes()) {
		t.Fatal("staged requests differ from original")
	}
	b := cr.batches[1]
	if err := cr.readBatch(b, make([]byte, b.size)); err == nil {
		t.Fatal("missing scratch capacity")
	}
	if _, err = f.WriteAt([]byte{0}, b.offset); err != nil {
		t.Fatal(err)
	}
	if item := w.prepareBatch(make([]byte, 0, c.Batch*maxRowBuffer), 1); item.err == nil {
		t.Fatal("accepted corrupt staged length")
	}
	if err = f.Truncate(b.offset); err != nil {
		t.Fatal(err)
	}
	if item := w.prepareBatch(make([]byte, 0, c.Batch*maxRowBuffer), 1); item.err == nil {
		t.Fatal("accepted truncated staged data")
	}
}

func TestBadStagedInput(t *testing.T) {
	c := corpusOptions(t)
	_, data := corpusFixture(t, newWorkload(c))
	for _, tc := range []struct {
		name    string
		data    []byte
		reserve uint64
	}{
		{"extra line", append(bytes.Clone(data), '\n'), 1},
		{"missing newline", data[:len(data)-1], 1},
		{"disk headroom", data, 1 << 62},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newWorkload(c)
			f, err := os.CreateTemp(t.TempDir(), "stage")
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			if err = w.indexCorpus(t.Context(), bytes.NewReader(tc.data), f, tc.reserve); err == nil || w.corpus != nil {
				t.Fatal("unverified data became replayable")
			}
			if tc.name == "disk headroom" {
				if st, e := f.Stat(); e != nil || st.Size() != 0 {
					t.Fatal("guard should stop before first write")
				}
			}
		})
	}
}
