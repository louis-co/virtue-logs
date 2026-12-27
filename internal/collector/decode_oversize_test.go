package collector

import (
	"errors"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

const (
	oversizeStamp   = "2026-08-03T12:00:00Z "
	oversizePartial = oversizeStamp + "stdout P "
	oversizeFinal   = oversizeStamp + "stdout F "
	oversizeNext    = "2026-08-03T12:00:01Z stdout F " + `{"level":"error","msg":"payment failed"}` + "\n"
)

func TestOversizeCRIFinal(t *testing.T) {
	short := oversizePartial + "orphan\n"
	long := oversizePartial + strings.Repeat("p", 150) + "\n"
	for name, prefix := range map[string]string{"short": short, "already over limit": long + long} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "cri.log")
			cfg := fileConfig(t, path)
			cfg.MaxLineBytes = 256
			sink := newFileSink()
			f := openFiles(t, cfg, sink.server())
			data := prefix + oversizeFinal + strings.Repeat("f", 260) + "\n" + oversizeNext
			appendFile(t, path, data)
			poll(t, f)
			poll(t, f)
			sink.messages(t, "payment failed")
			row := sink.received[0].row
			if row.Time != sink.now.Add(time.Second).UnixNano() || row.Fields["output_stream"] != "stdout" || row.Fields["level"] != "error" {
				t.Fatalf("damaged successor: %+v", row)
			}
			if f.stats.Skipped.Load() != 1 || f.stats.Lines.Load() != 1 {
				t.Fatalf("got %d skips and %d lines", f.stats.Skipped.Load(), f.stats.Lines.Load())
			}
			if cp := multilineCheckpoint(t, cfg); cp.Offset != int64(len(data)) || cp.ReplayBytes != 0 || cp.SkipLong {
				t.Fatalf("unexpected checkpoint %+v", cp)
			}
		})
	}
}

func TestOversizeCRIPartialRetry(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cri.log")
	cfg := fileConfig(t, path)
	cfg.MaxLineBytes = 256
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	data := oversizeStamp + "stderr P still\n" + oversizePartial + strings.Repeat("x", 260) + "\n" +
		oversizePartial + "middle\n" + oversizeFinal + "suffix\n" + oversizeNext
	appendFile(t, path, data)
	poll(t, f)
	sink.messages(t)
	if cp := multilineCheckpoint(t, cfg); cp.Offset != 0 || f.stats.Skipped.Load() != 0 {
		t.Fatalf("advanced past pending stderr: %+v", cp)
	}

	const closeStderr = "2026-08-03T12:00:02Z stderr F here\n"
	appendFile(t, path, closeStderr)
	sink.fail = true
	if err := f.Poll(t.Context()); !errors.Is(err, ErrFull) {
		t.Fatal(err)
	}
	if cp := multilineCheckpoint(t, cfg); cp.Offset != 0 || cp.ReplayBytes != 0 || f.stats.Skipped.Load() != 0 {
		t.Fatalf("committed failed batch: %+v", cp)
	}
	if err := f.Shutdown(t.Context()); !errors.Is(err, ErrFull) {
		t.Fatal(err)
	}
	sink.fail = false
	f = openFiles(t, cfg, sink.server())
	poll(t, f)
	poll(t, f)
	sink.messages(t, "payment failed", "stillhere")
	if row := sink.received[1].row; row.Fields["output_stream"] != "stderr" || row.Time != sink.now.UnixNano() {
		t.Fatalf("damaged stderr: %+v", row)
	}
	if cp := multilineCheckpoint(t, cfg); cp.Offset != int64(len(data+closeStderr)) || cp.ReplayBytes != 0 || f.stats.Skipped.Load() != 1 || f.stats.Lines.Load() != 2 {
		t.Fatalf("checkpoint %+v, %d skips, %d lines", cp, f.stats.Skipped.Load(), f.stats.Lines.Load())
	}
}

func TestOversizeCRIInterleavedMultiline(t *testing.T) {
	d := decodeOptions{maxLine: 256, maxBytes: 256, maxLines: 8, start: regexp.MustCompile("^start"), pod: true}
	data := oversizePartial + "bad\n" + oversizeStamp + "stderr P start un\n" +
		"2026-08-03T14:00:00.123456789+02:00 stdout F " + strings.Repeat("x", 260) + "\r\n" +
		oversizeStamp + "stderr F done\n" + oversizeStamp + "stderr F   trace\n"
	rows, n, drop := d.decode([]byte(data+oversizeNext), false, false, false)
	if n != len(data) || drop || len(rows) != 2 || rows[0].split || rows[1].split || !rows[0].invalid || rows[0].safe ||
		!rows[1].safe || rows[1].text != "start undone\n  trace" || rows[1].stream != "stderr" {
		t.Fatal(n, drop, rows)
	}
}

func TestOversizeCRIHeaderValidation(t *testing.T) {
	body := strings.Repeat("x", 260)
	for _, bad := range []string{
		"2026-99-03T12:00:00Z stdout F " + body,
		oversizeStamp + "stdin F " + body,
		oversizeStamp + "stdout FF " + body,
		oversizeStamp + "stdout F" + body,
		`{"stream":"stdout","time":"2026-08-03T12:00:00Z","log":"` + body + `"}`,
	} {
		data := oversizePartial + "un\n" + bad + "\n" + oversizeFinal + "done\n"
		for _, pod := range []bool{false, true} {
			rows, n, drop := (decodeOptions{maxLine: 256, pod: pod}).decode([]byte(data), false, false, false)
			if n != len(data) || drop || len(rows) != 2 || !rows[0].invalid || rows[0].safe || rows[1].text != "undone" || !rows[1].safe {
				t.Fatalf("input %.45q, pod=%t: %d %v %+v", bad, pod, n, drop, rows)
			}
		}
	}
}

func TestOversizeCRISplitPhysicalLine(t *testing.T) {
	d := decodeOptions{maxLine: 256}
	first := oversizePartial + "un\n" + oversizeFinal + strings.Repeat("x", 1<<20)
	rows, n, drop := d.decode([]byte(first), false, true, false)
	if n != len(first) || !drop || len(rows) != 1 || !rows[0].invalid || rows[0].text != "" {
		t.Fatalf("first window: %d %v %d rows", n, drop, len(rows))
	}
	tail := "rest\n" + oversizeNext
	rows, n, drop = d.decode([]byte(tail), false, false, drop)
	if n != len(tail) || drop || len(rows) != 1 || rows[0].invalid || rows[0].text != `{"level":"error","msg":"payment failed"}` {
		t.Fatal(n, drop, rows)
	}
}

func TestOversizeCRIPartialWithDocker(t *testing.T) {
	d := decodeOptions{maxLine: 256}
	const docker = `{"stream":"stdout","time":"2026-08-03T12:00:00Z","log":"separate\n"}` + "\n"
	data := oversizePartial + "prefix\n" + oversizePartial + strings.Repeat("x", 260)
	rows, n, drop := d.decode([]byte(data), false, false, false)
	if n != 0 || drop || len(rows) != 0 {
		t.Fatal(n, drop, rows)
	}
	data += "\n" + docker + oversizeFinal + "end\n"
	rows, n, drop = d.decode([]byte(data), false, false, false)
	if n != len(data) || drop || len(rows) != 2 || rows[0].text != "separate" || rows[0].safe || rows[0].invalid ||
		!rows[1].invalid || !rows[1].safe {
		t.Fatal(n, drop, rows)
	}
}

func TestOversizeCRIPartialExpiry(t *testing.T) {
	d := decodeOptions{maxLine: 256}
	prefix := oversizePartial + strings.Repeat("x", 260) + "\n"
	// A safe prefix must be checkpointed first. Re-read the P until its
	// matching F arrives or the existing idle/window limit expires it.
	rows, n, drop := d.decode([]byte(oversizeNext+prefix), false, true, false)
	if n != len(oversizeNext) || drop || len(rows) != 1 || rows[0].invalid {
		t.Fatal(n, drop, rows)
	}
	for _, force := range []bool{false, true} {
		rows, n, drop := d.decode([]byte(prefix), force, !force, false)
		if n != len(prefix) || drop || len(rows) != 1 || !rows[0].invalid || !rows[0].safe {
			t.Fatalf("force=%v: %d %v %+v", force, n, drop, rows)
		}
	}
}
