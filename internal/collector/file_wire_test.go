package collector

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

func TestFileWireOversizeKeepsPrefix(t *testing.T) {
	for _, tc := range []struct {
		name  string
		block int
		want  *pauseReason
	}{
		{"default", 0, errBlockSize}, {"larger-block", 16 << 20, errJSONSize},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newReceiver(t)
			cfg := Config{Dir: t.TempDir(), MaxBlockBytes: tc.block, Destinations: []Destination{r.destination()}}
			q := openQueue(t, cfg)
			path := filepath.Join(t.TempDir(), "input.log")
			fc := fileConfig(t, path)
			fc.MaxLineBytes, fc.Relay = 2<<20, q
			now := time.Now().UTC()
			s := &ingest.Server{MaxLineBytes: fc.MaxLineBytes, Now: func() time.Time { return now }, Write: q.Write}
			f := openFiles(t, fc, s)
			appendFile(t, path, "before\n"+strings.Repeat("\x01", 3<<19)+"\nafter\n")
			for range 2 {
				err := f.Poll(t.Context())
				if !errors.Is(err, tc.want) || pauseFor(err) != tc.want {
					t.Fatalf("unexpected refusal: %v", err)
				}
				drain(t, q)
				got := r.read()
				if len(got) != 1 || got[0].row.Fields["_msg"] != "before" || f.stats.Skipped.Load() != 0 || f.stats.Lines.Load() != 1 {
					t.Fatalf("received=%d forwarded=%d skipped=%d", len(got), f.stats.Lines.Load(), f.stats.Skipped.Load())
				}
				state, err := loadCheckpoints(fc.CheckpointsPath)
				if err != nil || len(state) != 1 {
					t.Fatalf("checkpoint: %v", err)
				}
				for _, cp := range state {
					if cp.Offset != int64(len("before\n")) || cp.LastOutput != now.UnixNano() {
						t.Fatalf("advanced beyond accepted prefix: %+v", cp)
					}
				}
			}
		})
	}
}

func TestWireSizeExactBoundary(t *testing.T) {
	tenant := logdata.Tenant{Account: 7, Project: 9}
	row := testRow(strings.Repeat("\x01", 128), "node")
	for _, format := range []string{"jsonline", "native"} {
		line, err := wireRecord(tenant, row, format)
		if err != nil {
			t.Fatal(err)
		}
		for _, delta := range []int{0, -1} {
			limit := len(line) + delta
			d := newReceiver(t).destination()
			d.Format = format
			cfg := Config{Dir: t.TempDir(), MaxBlockBytes: limit, Destinations: []Destination{d}}
			q := openQueue(t, cfg)
			before := q.checkFileRow(tenant, row)
			_, after := q.encode(t.Context(), tenant, []logdata.Row{row})
			for _, err := range []error{before, after} {
				if delta == 0 && err != nil || delta < 0 && !errors.Is(err, errBlockSize) {
					t.Fatalf("format=%s delta=%d err=%v", format, delta, err)
				}
			}
		}
	}
}

func TestWireSizeRespectsRouting(t *testing.T) {
	tenant := logdata.Tenant{Account: 9, Project: 4}
	native, other := newReceiver(t).destination(), newReceiver(t).destination()
	native.Format = "native"
	other.OverflowPolicy = "drop-oldest"
	other.MaxDiskBytes = 1 << 20
	cfg := Config{Dir: t.TempDir(), Destinations: []Destination{native, other}, MaxJSONLineBytes: 256}
	// Replicas include an optional JSON destination. Reaching native alone
	// cannot advance a source checkpoint when JSON would lose this event.
	q := openQueue(t, cfg)
	cfg.Destinations[1].OverflowPolicy = "reject"
	cfg.Shard = true
	cfg.Dir = t.TempDir()
	sharded := openQueue(t, cfg)
	var seen [2]bool
	for i := 0; i < 100 && (!seen[0] || !seen[1]); i++ {
		row := testRow(strings.Repeat("\x01", 128), strconv.Itoa(i))
		if err := q.checkFileRow(tenant, row); !errors.Is(err, errJSONSize) {
			t.Fatalf("replicated: %v", err)
		}
		index := sharded.shardFor(tenant, row)
		seen[index] = true
		if err := sharded.checkFileRow(tenant, row); index == 0 && err != nil || index == 1 && !errors.Is(err, errJSONSize) {
			t.Fatalf("shard %d: %v", index, err)
		}
	}
	if !seen[0] || !seen[1] {
		t.Fatal(seen)
	}
}

func TestWireHTTPRefusal(t *testing.T) {
	r := newReceiver(t)
	q := openQueue(t, Config{Dir: t.TempDir(), Destinations: []Destination{r.destination()}, MaxBlockBytes: 240})
	s := &ingest.Server{Write: q.Write}
	handler, err := Handler(q, s, Auth{})
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/insert/jsonline", strings.NewReader(fmt.Sprintf("{\"_msg\":\"%s\"}\n", strings.Repeat("z", 300)))))
	if w.Code != 503 || w.Header().Get("X-Open-VLogs-Ingested") != "0" || w.Header().Get("X-Open-VLogs-Skipped") != "0" {
		t.Fatalf("%d %v", w.Code, w.Header())
	}
	if err := q.WaitEmpty(context.Background()); err != nil || r.requests.Load() != 0 {
		t.Fatal(err, r.requests.Load())
	}
}

func TestWireJSONLineDelimiter(t *testing.T) {
	tenant := logdata.Tenant{}
	row := testRow(strings.Repeat("ä", 200), "eu")
	encoded, err := wireRecord(tenant, row, "jsonline")
	if err != nil {
		t.Fatal(err)
	}
	for _, delta := range []int{0, -1} {
		q := openQueue(t, Config{Dir: t.TempDir(), Destinations: []Destination{newReceiver(t).destination()}, MaxJSONLineBytes: len(encoded) + delta})
		before := q.checkFileRow(tenant, row)
		_, after := q.encode(t.Context(), tenant, []logdata.Row{row})
		for _, err := range []error{before, after} {
			if delta == 0 && err != nil || delta < 0 && !errors.Is(err, errJSONSize) {
				t.Fatalf("limit delta=%d err=%v", delta, err)
			}
		}
	}
}

func TestFileWireMultilineSplitBeforeRefusal(t *testing.T) {
	r := newReceiver(t)
	q := openQueue(t, Config{Dir: t.TempDir(), MaxJSONLineBytes: 600, Destinations: []Destination{r.destination()}})
	file := filepath.Join(t.TempDir(), "multiline.log")
	cfg := fileConfig(t, file)
	cfg.Relay = q
	cfg.MultilinePattern = "^START "
	cfg.MultilineMaxLines = 2
	f := openFiles(t, cfg, &ingest.Server{Write: q.Write})
	// Both groups split in the decoder. Only the first group is committed.
	appendFile(t, file, "START ok\nline 2\nline 3\nSTART "+strings.Repeat("x", 2000)+"\nline 2\nline 3\nSTART tail\n")
	for range 2 {
		if err := f.Poll(t.Context()); !errors.Is(err, errJSONSize) {
			t.Fatalf("expected a wire refusal: %v", err)
		}
		drain(t, q)
		got := r.read()
		if len(got) != 2 || got[0].row.Fields["_msg"] != "START ok\nline 2" || got[1].row.Fields["_msg"] != "line 3" {
			t.Fatal("wrong committed prefix")
		}
		if n := f.stats.Splits.Load(); n != 1 {
			t.Fatalf("want exactly one committed split, got %d", n)
		}
	}
}
