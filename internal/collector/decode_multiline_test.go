package collector

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

const (
	criOut     = "2026-08-03T12:00:00Z stdout F "
	criPartial = "2026-08-03T12:00:00Z stderr P un\n"
	criDone    = "2026-08-03T12:00:00Z stderr F done\n"
	criMixed   = criOut + "start first\n" + criPartial + criOut + "  trace\n"
)

func multilineCheckpoint(t *testing.T, cfg FileConfig) checkpoint {
	t.Helper()
	state, err := loadCheckpoints(cfg.CheckpointsPath)
	if err != nil || len(state) > 1 {
		t.Fatal(state, err)
	}
	for _, cp := range state {
		return cp
	}
	t.Fatal("missing checkpoint")
	return checkpoint{}
}

func TestMultilineBusyCRIWindow(t *testing.T) {
	path := filepath.Join(t.TempDir(), "busy.log")
	cfg := fileConfig(t, path)
	cfg.MultilinePattern = "^start"
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())

	var input strings.Builder
	input.WriteString(criMixed)
	want := []string{"start first\n  trace"}
	for i := range 100 {
		msg := fmt.Sprintf("start %02d ", i) + strings.Repeat("x", 12<<10)
		want = append(want, msg)
		input.WriteString(criOut + msg + "\n")
	}
	// The closing frame is beyond the bounded read. Only the unfinished
	// fragment expires, so the later F frame is a standalone message.
	input.WriteString(criDone)
	stderrIndex := len(want)
	want = append(want, "done")
	appendFile(t, path, input.String())
	for i := range 20 {
		sink.now = sink.now.Add(250 * time.Millisecond)
		msg := fmt.Sprintf("start busy %d", i)
		line := criOut + msg + "\n"
		appendFile(t, path, line)
		input.WriteString(line)
		want = append(want, msg)
		before := len(sink.received)
		poll(t, f)
		if len(sink.received) <= before {
			t.Fatalf("busy poll %d stalled after %d rows", i, before)
		}
		// First poll ends at the last newline in the default 1 MiB
		// window. Subsequent polls leave just the newest group open.
		end := input.Len() - len(line)
		if i == 0 {
			end = strings.LastIndexByte(input.String()[:1<<20], '\n') + 1
		}
		if cp := multilineCheckpoint(t, cfg); cp.Offset != int64(end) || cp.ReplayBytes != 0 {
			t.Fatalf("busy poll %d got %+v, want offset %d", i, cp, end)
		}
	}
	if n := len(sink.received); n != len(want)-1 {
		t.Fatalf("got %d rows before idle, want %d", n, len(want)-1)
	}
	sink.now = sink.now.Add(cfg.FlushTimeout)
	poll(t, f)
	if len(sink.received) != len(want) || f.stats.Skipped.Load() != 1 {
		t.Fatalf("got %d rows and %d skips", len(sink.received), f.stats.Skipped.Load())
	}
	for i, r := range sink.received {
		stream := "stdout"
		if i == stderrIndex {
			stream = "stderr"
		}
		if r.row.Fields["_msg"] != want[i] || r.row.Fields["output_stream"] != stream {
			t.Fatalf("row %d got %.30q on %q", i, r.row.Fields["_msg"], r.row.Fields["output_stream"])
		}
	}
	if cp := multilineCheckpoint(t, cfg); cp.Offset != int64(input.Len()) || cp.ReplayBytes != 0 {
		t.Fatalf("incomplete checkpoint %+v", cp)
	}
}

func TestMultilineCRIBoundaries(t *testing.T) {
	d := decodeOptions{maxLine: 1024, maxLines: 512, maxBytes: 1024, start: regexp.MustCompile("^start")}
	const first = "start first\n  trace"
	const next = criOut + "start next\n"
	t.Run("short window waits for closure", func(t *testing.T) {
		rows, n, _ := d.decode([]byte(criMixed+next), false, false, false)
		if n != 0 || len(rows) != 0 {
			t.Fatal(n, rows)
		}
		rows, n, _ = d.decode([]byte(criMixed+next+criDone+next), false, false, false)
		if n != len(criMixed+next+criDone) || len(rows) != 3 || rows[0].text != first || rows[1].text != "start next" || rows[2].text != "undone" {
			t.Fatal(n, rows)
		}
	})
	t.Run("safe prefix preserves pending suffix", func(t *testing.T) {
		for _, count := range []int{1, 509} {
			data := next + criMixed + strings.Repeat(next, count)
			rows, n, _ := d.decode([]byte(data), false, count == 1, false)
			if n != len(next) || len(rows) != 1 || rows[0].text != "start next" || !rows[0].safe {
				t.Fatal(n, len(rows))
			}
		}
	})
	t.Run("only safe group held at byte bound", func(t *testing.T) {
		data := criMixed + criDone
		rows, n, _ := d.decode([]byte(data+"incomplete"), false, true, false)
		if n != len(data) || len(rows) != 2 || rows[0].text != first || rows[0].safe || rows[1].text != "undone" || !rows[1].safe {
			t.Fatal(n, rows)
		}
	})
	t.Run("only safe group held at record bound", func(t *testing.T) {
		data := criMixed + strings.Repeat(next, 509) + criDone
		rows, n, _ := d.decode([]byte(data+next), false, false, false)
		if n != len(data) || len(rows) != 511 || rows[510].text != "undone" || !rows[510].safe {
			t.Fatal(n, len(rows))
		}
	})
}

func TestMultilineBusyCRIRetryRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "busy.log")
	cfg := fileConfig(t, path)
	cfg.MultilinePattern = "^start"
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
	// Auto-flush while stderr is still open, then refuse the rest of the window.
	var data strings.Builder
	data.WriteString(criMixed)
	for i := range 16 {
		fmt.Fprintf(&data, "%sstart %02d %s\n", criOut, i, strings.Repeat("x", 256<<10))
	}
	boundary := data.Len()
	data.WriteString(criOut + "start extra\n" + criOut + "start " + strings.Repeat("y", 80<<10) + "\n" + criDone + criOut + "start tail\n")
	appendFile(t, path, data.String())
	f := openFiles(t, cfg, server)
	for range 2 {
		if err := f.Poll(t.Context()); !errors.Is(err, ErrFull) || len(sink.received) != 17 {
			t.Fatal(err, len(sink.received))
		}
		if cp := multilineCheckpoint(t, cfg); cp.Offset != 0 || cp.ReplayBytes != boundary {
			t.Fatalf("unsafe checkpoint %+v", cp)
		}
	}
	if err := f.Shutdown(t.Context()); !errors.Is(err, ErrFull) {
		t.Fatal(err)
	}
	server.Write = accept
	sink.fail = false
	f = openFiles(t, cfg, server)
	poll(t, f)
	poll(t, f)
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(sink.received) != 21 || f.stats.Skipped.Load() != 1 {
		t.Fatalf("got %d rows and %d skips", len(sink.received), f.stats.Skipped.Load())
	}
	if cp := multilineCheckpoint(t, cfg); cp.Offset != int64(data.Len()) || cp.ReplayBytes != 0 {
		t.Fatalf("incomplete checkpoint after restart %+v", cp)
	}
	for i, r := range sink.received {
		if r.row.Time != sink.now.UnixNano()+int64(i) {
			t.Fatalf("row %d got timestamp %d", i, r.row.Time)
		}
	}
	sink.received = sink.received[17:]
	sink.messages(t, "start extra", "start "+strings.Repeat("y", 80<<10), "done", "start tail")
}
