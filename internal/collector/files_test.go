package collector

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

func appendFile(t *testing.T, path, text string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(text); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

type fileSink struct {
	now      time.Time
	received []received
	fail     bool
}

func newFileSink() *fileSink { return &fileSink{now: time.Date(2026, 8, 3, 12, 0, 0, 0, time.UTC)} }
func (s *fileSink) server() *ingest.Server {
	return &ingest.Server{
		Now: func() time.Time { return s.now },
		Write: func(_ context.Context, t logdata.Tenant, rows []logdata.Row) error {
			if s.fail {
				return ErrFull
			}
			for _, r := range rows {
				s.received = append(s.received, received{t, r})
			}
			return nil
		},
	}
}

func (s *fileSink) messages(t *testing.T, want ...string) {
	t.Helper()
	var got []string
	for _, event := range s.received {
		got = append(got, event.row.Fields["_msg"])
	}
	if !slices.Equal(got, want) {
		t.Fatalf("messages %q, want %q", got, want)
	}
}

func fileConfig(t *testing.T, pattern string) FileConfig {
	cfg := DefaultFileConfig()
	cfg.Rules = []FileRule{{Glob: pattern}}
	cfg.Hostname = "edge-03"
	cfg.CheckpointsPath = filepath.Join(t.TempDir(), "positions.json")
	return cfg
}
func openFiles(t *testing.T, cfg FileConfig, server *ingest.Server) *Files {
	t.Helper()
	f, err := NewFiles(cfg, server)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Shutdown(context.Background()) })
	return f
}
func poll(t *testing.T, f *Files) {
	t.Helper()
	if err := f.Poll(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestFilesRotationRecovery(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "service.log")
	cfg := fileConfig(t, path)
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	if _, err := NewFiles(cfg, sink.server()); err == nil {
		t.Fatal("concurrent checkpoint owners")
	}
	appendFile(t, path, "first\nsecond")
	poll(t, f)
	poll(t, f)
	sink.messages(t, "first")
	appendFile(t, path, " line\n")
	poll(t, f)
	sink.messages(t, "first", "second line")
	rotated := path + ".1"
	if err := os.Rename(path, rotated); err != nil {
		t.Fatal(err)
	}
	appendFile(t, rotated, "late write\n")
	appendFile(t, path, "fresh\n")
	poll(t, f)
	sink.messages(t, "first", "second line", "late write", "fresh")
	if f.stats.Rotations.Load() != 1 {
		t.Fatal("rotation not recorded")
	}
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	appendFile(t, rotated, "offline write\n")
	appendFile(t, path, "still fresh\n")
	f = openFiles(t, cfg, sink.server())
	poll(t, f)
	sink.messages(t, "first", "second line", "late write", "fresh", "offline write", "still fresh")
	// Same inode and a larger file, with no poll between truncate and append.
	if err := os.WriteFile(path, []byte("rewritten content longer than before\n"), 0600); err != nil {
		t.Fatal(err)
	}
	poll(t, f)
	sink.messages(t, "first", "second line", "late write", "fresh", "offline write", "still fresh", "rewritten content longer than before")
	if f.stats.Truncations.Load() != 1 {
		t.Fatal("regrowth not detected")
	}
	if err := os.Truncate(path, 0); err != nil {
		t.Fatal(err)
	}
	poll(t, f)
	appendFile(t, path, "x\n")
	poll(t, f)
	sink.messages(t, "first", "second line", "late write", "fresh", "offline write", "still fresh", "rewritten content longer than before", "x")
	for _, r := range sink.received {
		if r.row.Fields["file"] != path || r.row.Fields["hostname"] != "edge-03" || r.row.Fields["_stream"] != fmt.Sprintf("{file=%q,hostname=\"edge-03\"}", path) {
			t.Fatal(r)
		}
	}
}

func TestRecursiveGlobAndPrecedence(t *testing.T) {
	dir := t.TempDir()
	cfg := fileConfig(t, filepath.Join(dir, "**", "{access,error}?.log"))
	cfg.Rules[0].ExcludeGlob = filepath.Join(dir, "**", "error[!2].log")
	cfg.Rules[0].ExtraFields = map[string]string{"origin": "first"}
	cfg.Rules = append(cfg.Rules, FileRule{Glob: filepath.Join(dir, "**", "*.log"), ExtraFields: map[string]string{"origin": "second"}})
	for _, path := range []string{"access1.log", "nested/other/error2.log", "nested/error3.log", "nested/access2.log", ".hidden/skip.log", "nested/.hidden.log", "access9.log.gz"} {
		appendFile(t, filepath.Join(dir, path), path+"\n")
	}
	if err := os.Symlink(filepath.Join(dir, "access1.log"), filepath.Join(dir, "link.log")); err != nil {
		t.Fatal(err)
	}
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	poll(t, f)
	var names []string
	for _, r := range sink.received {
		names = append(names, r.row.Fields["_msg"]+"="+r.row.Fields["origin"])
	}
	slices.Sort(names)
	want := []string{"access1.log=first", "nested/access2.log=first", "nested/error3.log=second", "nested/other/error2.log=first"}
	if !slices.Equal(names, want) {
		t.Fatalf("%q", names)
	}
}

func TestJSONAndCheckpointTimestamps(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "json.log")
	cfg := fileConfig(t, path)
	cfg.Rules[0].Tenant = logdata.Tenant{Account: 9, Project: 42}
	cfg.Options.IgnoreFields = []string{"sensitive.*"}
	cfg.Options.DecolorizeFields = []string{"message"}
	cfg.Options.StreamFields = []string{"env", "hostname"}
	cfg.Rules[0].ExtraFields = map[string]string{"env": "dev"}
	row := "{\"message\":\"\\u001b[31mfail\\u001b[0m\",\"msg\":\"ignore\",\"time\":\"2026-03-04T09:20:00.123456789Z\",\"sensitive\":{\"token\":\"removed\"},\"n\":42}\n"
	appendFile(t, path, row+row)
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	poll(t, f)
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	appendFile(t, path, row)
	f = openFiles(t, cfg, sink.server())
	poll(t, f)
	sink.messages(t, "fail", "fail", "fail")
	for i, r := range sink.received {
		if r.tenant != cfg.Rules[0].Tenant || r.row.Time != sink.received[0].row.Time+int64(i) {
			t.Fatal(r)
		}
		if r.row.Fields["sensitive.token"] != "" || r.row.Fields["message"] != "" || r.row.Fields["n"] != "42" || r.row.Fields["_stream"] != "{env=\"dev\",hostname=\"edge-03\"}" {
			t.Fatal(r)
		}
	}
	if sink.received[0].row.Fields["_time"] != "2026-03-04T09:20:00.123456789Z" {
		t.Fatal(sink.received)
	}
}

func TestFilesBackpressureAndTailStart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	cfg := fileConfig(t, path)
	cfg.StartAtEnd = true
	appendFile(t, path, "historical\n")
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	poll(t, f)
	sink.messages(t)
	appendFile(t, path, "pending\n")
	sink.fail = true
	if err := f.Poll(t.Context()); !errors.Is(err, ErrFull) {
		t.Fatal(err)
	}
	if err := f.Shutdown(t.Context()); !errors.Is(err, ErrFull) {
		t.Fatal(err)
	}
	sink.fail = false
	f = openFiles(t, cfg, sink.server())
	poll(t, f)
	poll(t, f)
	sink.messages(t, "pending")
}

func TestMultilineDelayBoundsAndShutdown(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	cfg := fileConfig(t, path)
	cfg.MultilinePattern = "^(ERROR|INFO) "
	cfg.MultilineMaxLines = 3
	cfg.MultilineMaxBytes = 64
	cfg.MaxLineBytes = 80
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	appendFile(t, path, "ERROR failed\n  frame 1\n")
	poll(t, f)
	sink.messages(t)
	appendFile(t, path, "  frame 2\n  frame 3\nINFO ready\n")
	poll(t, f)
	sink.messages(t, "ERROR failed\n  frame 1\n  frame 2", "  frame 3")
	sink.now = sink.now.Add(2 * time.Second)
	poll(t, f)
	sink.messages(t, "ERROR failed\n  frame 1\n  frame 2", "  frame 3", "INFO ready")
	appendFile(t, path, strings.Repeat("x", 99))
	poll(t, f)
	appendFile(t, path, "more\nINFO final\ntail without newline")
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	sink.messages(t, "ERROR failed\n  frame 1\n  frame 2", "  frame 3", "INFO ready", "INFO final")
	if f.stats.Skipped.Load() != 1 || f.stats.Splits.Load() != 1 {
		t.Fatal("incorrect multiline counters")
	}
	appendFile(t, path, " completed\n")
	f = openFiles(t, cfg, sink.server())
	poll(t, f)
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	sink.messages(t, "ERROR failed\n  frame 1\n  frame 2", "  frame 3", "INFO ready", "INFO final", "tail without newline completed")
}

func TestDockerCRIAndPartialFrames(t *testing.T) {
	path := filepath.Join(t.TempDir(), "runtime.log")
	cfg := fileConfig(t, path)
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	stamp := "2026-03-04T09:20:00.123456789Z"
	docker := "{\"time\":\"" + stamp + "\",\"stream\":\"stdout\",\"log\":\"{\\\"msg\\\":\\\"ready\\\",\\\"count\\\":42}\\n\"}\n"
	appendFile(t, path, docker+stamp+" stderr P unfin\n"+stamp+" stdout F second stream\n")
	poll(t, f)
	sink.messages(t, "ready")
	appendFile(t, path, stamp+" stderr F ished\n"+stamp+" stdout F {\"message\":\"third\",\"ts\":\"2026-04-01T00:00:00Z\"}\n")
	poll(t, f)
	sink.messages(t, "ready", "second stream", "unfinished", "third")
	if sink.received[0].row.Fields["count"] != "42" || sink.received[2].row.Fields["output_stream"] != "stderr" || sink.received[2].row.Time != sink.received[0].row.Time+2 || sink.received[3].row.Fields["_time"] != "2026-04-01T00:00:00Z" {
		t.Error(sink.received)
	}
}

func TestRotationAtFileLimit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "worker.log")
	cfg := fileConfig(t, path)
	cfg.MaxFiles, cfg.RotationWait = 1, 0
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	appendFile(t, path, "old\n")
	poll(t, f)
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	appendFile(t, path, "new\n")
	if err := f.Poll(t.Context()); !errors.Is(err, errFileLimit) {
		t.Fatal(err)
	}
	poll(t, f)
	sink.messages(t, "old", "new")
}

func TestStaleInodeCannotClaimUnwatchedFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "application.log")
	cfg := fileConfig(t, path)
	sink := newFileSink()
	f := openFiles(t, cfg, sink.server())
	appendFile(t, path, "old\n")
	poll(t, f)
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(dir, "unwatched")
	if err := os.Rename(path, other); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(other, []byte("unrelated data\n"), 0600); err != nil {
		t.Fatal(err)
	}
	f = openFiles(t, cfg, sink.server())
	poll(t, f)
	sink.messages(t, "old")
}

func TestInterleavedUnfinishedFrameIsBounded(t *testing.T) {
	data := []byte("2026-03-04T09:20:00Z stderr P cut\n" + strings.Repeat("a\n", 600))
	d := decodeOptions{maxLine: 512, maxLines: 8, maxBytes: 2048}
	rows, n, drop := d.decode(data, false, false, false)
	if len(rows) != 513 || !rows[512].invalid || n != len(data)-88*2 || drop {
		t.Fatal(n, len(rows), drop)
	}
}

func FuzzFileDecode(f *testing.F) {
	f.Add("2026-03-04T09:20:00Z stdout P msg\n2026-03-04T09:20:00Z stdout F done\n", false, false)
	f.Add("{\"log\":\"something\",\"time\":\"2026-01-01T00:00:00Z\",\"stream\":\"stderr\"}\n", true, false)
	f.Add("a\nb\nc\n", false, true)
	f.Add(strings.Repeat("a", 512), false, true)
	start := regexp.MustCompile("^[a-z]")
	f.Fuzz(func(t *testing.T, input string, multiline, discard bool) {
		if len(input) > 8192 {
			return
		}
		d := decodeOptions{maxLine: 128, maxLines: 5, maxBytes: 256}
		if multiline {
			d.start = start
		}
		for _, force := range []bool{true, false} {
			rows, n, dropping := d.decode([]byte(input), force, true, discard)
			if n < 0 || n > len(input) || dropping && n != len(input) || len(rows) > 514 {
				t.Fatalf("invalid checkpoint %d of %d, %d rows", n, len(input), len(rows))
			}
			previous := 0
			for _, row := range rows {
				if row.end < previous || row.end > n || !row.invalid && len(row.text) > d.maxBytes {
					t.Fatal("invalid event boundary")
				}
				previous = row.end
			}
			if force && strings.HasSuffix(input, "\n") && n == 0 {
				t.Fatal("forced flush made no progress")
			}
		}
	})
}

func TestApplicationJSONWithRuntimeFields(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	cfg := fileConfig(t, path)
	sink := newFileSink()
	sink.now = sink.now.Add(time.Hour)
	f := openFiles(t, cfg, sink.server())
	appendFile(t, path, `{"message":"primary","log":"fallback","time":"2026-08-03T12:00:00Z","stream":"stdout","request_id":"r1"}
{"msg":"secondary","log":"fallback","time":"2026-08-03T12:00:00Z","stream":"stderr"}
{"log":"fallback","time":"2026-08-03T12:00:00Z","stream":"stdout","request_id":"r3"}
{"log":"runtime\n","time":"2026-08-03T12:00:00Z","stream":"stderr","attrs":{"tag":"web"}}
`)
	poll(t, f)
	sink.messages(t, "primary", "secondary", "fallback", "runtime")
	for i, stream := range []string{"stdout", "stderr", "stdout"} {
		fields := sink.received[i].row.Fields
		if fields["stream"] != stream || fields["output_stream"] != "" || fields["file"] != path || fields["hostname"] != cfg.Hostname {
			t.Fatal(fields)
		}
	}
	first := sink.received[0].row.Fields
	if first["log"] != "fallback" || first["request_id"] != "r1" || first["_time"] != "2026-08-03T12:00:00Z" || sink.received[2].row.Fields["request_id"] != "r3" || sink.received[3].row.Fields["output_stream"] != "stderr" {
		t.Fatal(sink.received)
	}
}

func TestRuntimeFieldsRespectSource(t *testing.T) {
	const line = `{"log":"runtime\n","stream":"stderr","time":"2026-08-03T12:00:00Z","body":"custom","message":"primary"}` + "\n"
	t.Run("file override", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "app.log")
		cfg := fileConfig(t, path)
		cfg.Options.MsgFields = []string{"body"}
		appendFile(t, path, line)
		sink := newFileSink()
		poll(t, openFiles(t, cfg, sink.server()))
		sink.messages(t, "custom")
		if fields := sink.received[0].row.Fields; fields["message"] != "primary" || fields["log"] != "runtime\n" || fields["stream"] != "stderr" {
			t.Fatal(fields)
		}
	})
	t.Run("pod envelope", func(t *testing.T) {
		cfg := fileConfig(t, "")
		cfg.Pod = &PodConfig{Root: t.TempDir(), Offline: true, NodeName: "worker"}
		appendFile(t, filepath.Join(cfg.Pod.Root, "apps_cart_abc/web/0.log"), line)
		sink := newFileSink()
		poll(t, openFiles(t, cfg, sink.server()))
		sink.messages(t, "runtime")
		if fields := sink.received[0].row.Fields; fields["output_stream"] != "stderr" || fields["kubernetes.pod_uid"] != "abc" || fields["body"] != "" {
			t.Fatal(fields)
		}
	})
}
