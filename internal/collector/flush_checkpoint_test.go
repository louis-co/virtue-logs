package collector

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

func TestBatchAcceptedFlushes(t *testing.T) {
	sink := newFileSink()
	server := sink.server()
	server.MaxLineBytes = 2 << 20
	b := server.NewBatch(t.Context(), "file", logdata.Tenant{}, ingest.Options{})
	add := func(msg string) {
		t.Helper()
		if err := b.Add(ingest.Record{Fields: map[string]string{"_msg": msg}, Timestamp: sink.now.UnixNano()}); err != nil {
			t.Fatal(err)
		}
	}
	for range 16 {
		add(strings.Repeat("z", 256<<10))
	}
	if b.Accepted() != 16 {
		t.Fatalf("automatic flush accepted %d", b.Accepted())
	}
	add("explicit")
	if err := b.Flush(); err != nil || b.Accepted() != 17 {
		t.Fatal("explicit flush", b.Accepted(), err)
	}
	b.Skip(nil)
	add("refused")
	sink.fail = true
	if err := b.Flush(); !errors.Is(err, ErrFull) || b.Accepted() != 17 {
		t.Fatal("refused flush", b.Accepted(), err)
	}
}

func TestFilesRetryAfterAutomaticFlush(t *testing.T) {
	for _, mode := range []string{"plain", "multiline", "interleaved CRI"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "app.log")
			cfg := fileConfig(t, path)
			cfg.MaxLineBytes = 2 << 20
			sink := newFileSink()
			server := sink.server()
			server.MaxLineBytes = cfg.MaxLineBytes
			accept := server.Write
			server.Write = func(ctx context.Context, tenant logdata.Tenant, rows []logdata.Row) error {
				err := accept(ctx, tenant, rows)
				sink.fail = true
				return err
			}
			const stamp = "2026-08-03T12:00:00Z "
			var input strings.Builder
			if mode == "interleaved CRI" {
				input.WriteString(stamp + "stderr P unfin\n")
			}
			if mode == "multiline" {
				cfg.MultilinePattern = "^record"
				input.WriteString("\n")
			}
			for i := range 16 {
				if mode == "interleaved CRI" {
					input.WriteString(stamp + "stdout F ")
				}
				fmt.Fprintf(&input, "record %02d %s\n", i, strings.Repeat("x", (256<<10)-10))
				if mode == "multiline" {
					input.WriteString("  continuation\n")
				}
			}
			boundary := input.Len()
			if mode == "interleaved CRI" {
				input.WriteString(stamp + "stderr F ished\n")
			} else {
				input.WriteString("record 16\n")
			}
			input.WriteString("record 17\nrecord 18\n")
			appendFile(t, path, input.String())
			f := openFiles(t, cfg, server)
			if err := f.Poll(t.Context()); !errors.Is(err, ErrFull) || len(sink.received) != 16 {
				t.Fatal("expected only automatic flush to succeed", len(sink.received), err)
			}
			state, err := loadCheckpoints(cfg.CheckpointsPath)
			if err != nil || len(state) != 1 {
				t.Fatal(state, err)
			}
			for _, cp := range state {
				if mode == "interleaved CRI" {
					boundary = 0 // Re-read the pending stderr prefix to reconstruct its eventual F frame.
				}
				if cp.Offset != int64(boundary) || cp.LastOutput != sink.now.UnixNano()+15 {
					t.Errorf("incorrect automatic flush checkpoint %+v, want offset %d", cp, boundary)
				}
			}
			if f.stats.Lines.Load() != 16 {
				t.Errorf("counted %d accepted rows", f.stats.Lines.Load())
			}
			if err := f.Shutdown(t.Context()); !errors.Is(err, ErrFull) {
				t.Fatal(err)
			}
			server.Write = accept
			sink.fail = false
			f = openFiles(t, cfg, server)
			poll(t, f)
			if err := f.Shutdown(t.Context()); err != nil {
				t.Fatal(err)
			}
			if len(sink.received) != 19 {
				t.Fatalf("delivered %d rows for 19 inputs", len(sink.received))
			}
			for i, r := range sink.received {
				msg := r.row.Fields["_msg"]
				want := fmt.Sprintf("record %02d", i)
				if mode == "interleaved CRI" && i == 16 {
					want = "unfinished"
				}
				if !strings.HasPrefix(msg, want) || r.row.Time != sink.now.UnixNano()+int64(i) {
					t.Fatalf("row %d got %.20q at %d", i, msg, r.row.Time)
				}
			}
		})
	}
}

func TestCheckpointReplayVerification(t *testing.T) {
	const stamp = "2026-08-03T12:00:00Z "
	const first = "before\n"
	const unsafe = stamp + "stderr P unfin\n" + stamp + "stdout F accepted\n"
	data := []byte(first + unsafe + stamp + "stderr F ished\n")
	d := decodeOptions{maxLine: 1024}
	events, _, _ := d.decode(data, false, false, false)
	if len(events) != 3 || !events[0].safe || events[1].safe || !events[2].safe {
		t.Fatal(events)
	}
	cp := checkpoint{}
	cp.advance(data, 0, events[:2], events[1].end, false)
	if cp.Offset != int64(len(first)) || cp.ReplayBytes != len(unsafe) {
		t.Fatal(cp)
	}
	suffix := data[cp.Offset:]
	events, _, _ = d.decode(suffix, false, false, false)
	if len(events) != 2 || cp.replayCount(suffix, events) != 1 || events[1].text != "unfinished" {
		t.Fatalf("replay lost CRI fragment: %+v", events)
	}
	changed := []byte(strings.Replace(string(suffix), "accepted", "replaced", 1))
	if cp.replayCount(changed, events) != 0 {
		t.Fatal("suppressed a changed record")
	}
	events[0].end--
	if cp.replayCount(suffix, events) != 0 {
		t.Fatal("suppressed a different event boundary")
	}
}

func TestFilesAutomaticFlushInProcessRetry(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	cfg := fileConfig(t, path)
	cfg.MaxLineBytes = 2 << 20
	sink := newFileSink()
	server := sink.server()
	server.MaxLineBytes = cfg.MaxLineBytes
	accept := server.Write
	server.Write = func(ctx context.Context, tenant logdata.Tenant, rows []logdata.Row) error {
		if len(sink.received) == 16 {
			return ErrFull
		}
		return accept(ctx, tenant, rows)
	}
	f := openFiles(t, cfg, server)
	appendFile(t, path, strings.Repeat(strings.Repeat("x", 256<<10)+"\n", 16)+"one\ntwo\nthree\n")
	for range 2 {
		if err := f.Poll(t.Context()); !errors.Is(err, ErrFull) || len(sink.received) != 16 {
			t.Fatal("unexpected retry", err, len(sink.received))
		}
	}
	server.Write = accept
	poll(t, f)
	poll(t, f)
	if len(sink.received) != 19 || f.stats.Lines.Load() != 19 {
		t.Fatalf("delivered %d, counted %d, want 19", len(sink.received), f.stats.Lines.Load())
	}
	sink.received = sink.received[16:]
	sink.messages(t, "one", "two", "three")
}
