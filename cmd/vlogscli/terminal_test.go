package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestHistoryAndEditor(t *testing.T) {
	path := filepath.Join(t.TempDir(), "history")
	s := session{interactive: true, diagnostics: io.Discard}
	s.history.secrets = []string{"synthetic-private-marker"}
	if err := s.history.load(path); err != nil {
		t.Fatal(err)
	}
	for _, text := range []string{"level:=error", "worker", "level:=warn", "level:=warn", `trace:="synthetic-private-marker"`, `authorization:abc`, `password:xyz`, "token:demo", "abc\x1b[2J"} {
		s.remember(text)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0600 {
		t.Error("history permissions")
	}
	if strings.Contains(string(data), "synthetic-private-marker") || strings.Contains(string(data), "authorization") || strings.Contains(string(data), "password") || strings.Contains(string(data), "token") {
		t.Fatal("sensitive query reached history")
	}
	h := history{}
	if err := h.load(path); err != nil {
		t.Fatal(err)
	}
	if h.Len() != 3 || h.At(0) != "level:=warn;" || h.At(2) != "level:=error;" {
		t.Fatal(h.queries)
	}
	reader := bufio.NewReader(strings.NewReader("\x1b[A\r\x1b[A\x1b[A\rlevel\x12\x12\rpartial\x03ok\r\x04"))
	for _, tc := range []struct {
		want string
		err  error
	}{
		{"level:=warn;", nil}, {"worker;", nil}, {"level:=error;", nil}, {"", errEditCanceled}, {"ok", nil}, {"", io.EOF},
	} {
		var screen bytes.Buffer
		line, err := readEdited(reader, &screen, ";> ", &h, 80, 24)
		if line != tc.want || !errors.Is(err, tc.err) {
			t.Errorf("got %q %v want %q %v, screen %q", line, err, tc.want, tc.err, screen.String())
		}
	}
	if h.Len() != 3 {
		t.Fatal("partial line entered history")
	}
	s.remember("fresh")
	h.retain("stale;")
	if err := h.save(); err == nil {
		t.Fatal("overwrote another session")
	}
	if _, _, err := s.control("\\clear_history"); err != nil {
		t.Fatal(err)
	}
	var empty history
	if err := empty.load(path); err != nil || empty.Len() != 0 {
		t.Fatal("history was not cleared", err)
	}
}

func TestHistoryBoundaries(t *testing.T) {
	h := history{}
	for i := range 600 {
		h.retain(fmt.Sprintf("line %d;", i))
	}
	if h.Len() != maxHistoryEntries || h.At(0) != "line 599;" {
		t.Error("history not bounded")
	}
	if h.retain(strings.Repeat("a", maxHistoryLine+1)) {
		t.Error("oversize line retained")
	}
	if h.save() != nil {
		t.Error("in-memory history failed")
	}
	d := t.TempDir()
	target := filepath.Join(d, "unrelated")
	if err := os.WriteFile(target, []byte("unrelated"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := h.load(target); err == nil {
		t.Fatal("accepted unrelated file")
	}
	if err := os.Chmod(target, 0644); err != nil {
		t.Fatal(err)
	}
	if err := h.load(target); err == nil {
		t.Fatal("accepted public file")
	}
	link := filepath.Join(d, "linked")
	if err := os.Symlink(target, link); err == nil {
		if err := h.load(link); err == nil {
			t.Fatal("accepted symlink")
		}
	}
	if b, err := os.ReadFile(target); err != nil || string(b) != "unrelated" {
		t.Fatal("modified unrelated data")
	}
}

func TestCommandsAndBuffers(t *testing.T) {
	var diag bytes.Buffer
	s := session{diagnostics: &diag}
	for _, cmd := range []string{"\\?", "\\wrap_long_lines", "\\enable_colors", "\\disable_color", "\\highlight retry", "\\c", "\\history"} {
		handled, quit, err := s.control(cmd)
		if !handled || quit || err != nil {
			t.Errorf("command %s, %v", cmd, err)
		}
	}
	if !strings.Contains(diag.String(), "Ctrl+C") || !s.config.wrap || s.config.colors || s.config.highlight != "retry" || s.config.format != "compact" {
		t.Error("controls ignored")
	}
	for _, q := range []string{"\\tail error;", "\\histogram *;", "\"q\";", "Q;", "app:cart"} {
		if handled, _, _ := s.control(q); handled {
			t.Errorf("stole query %q", q)
		}
	}
	for _, cmd := range []string{"\\unknown", "\\c extra"} {
		if _, _, err := s.control(cmd); err == nil {
			t.Error("ignored invalid command")
		}
	}
	var q inputBuffer
	if got, err := q.feed("a:\"#;b\" | filter", false); err != nil || len(got) != 0 {
		t.Error(got, err)
	}
	got, err := q.feed("b:'a\\'b'; `literal;#`; # ignored", false)
	if err != nil || len(got) != 2 || got[0] != "a:\"#;b\" | filter\nb:'a\\'b'" || got[1] != "`literal;#`" {
		t.Error(got, err)
	}
	if _, err := q.feed(strings.Repeat("a", maxQueryBytes+1), false); err == nil {
		t.Fatal("accepted oversized input")
	}
}

func TestTerminalRendering(t *testing.T) {
	s := session{config: settings{format: "compact"}, ttyOut: true}
	body := []byte(`{"_msg":"\u001b[31mretry\u001b[0m\u001b[2J\u001b]52;c;ignored\u0007\r","_time":"2026"}`)
	got, err := s.render(body)
	if err != nil || strings.ContainsRune(string(got), 0x1b) || !strings.HasPrefix(string(got), `2026 \x1b[31mretry`) {
		t.Error(string(got), err)
	}
	s.config.colors = true
	s.config.highlight = "retry"
	got, err = s.render(body)
	if err != nil || !strings.Contains(string(got), "\x1b[31m\x1b[1;30;103mretry") || strings.Contains(string(got), "\x1b[2J") || strings.Contains(string(got), "\x1b]52") || strings.ContainsRune(string(got), '\r') {
		t.Errorf("unsafe terminal output %q, %v", got, err)
	}
	s.ttyOut = false
	got, err = s.render(body)
	if err != nil || strings.ContainsRune(string(got), 0x1b) {
		t.Fatal("terminal escapes emitted to a pipe")
	}
	got, err = s.render([]byte(`{"_time":"now","b":"β","a":"first"}`))
	if err != nil || string(got) != "{\"_time\":\"now\",\"b\":\"β\",\"a\":\"first\"}\n" {
		t.Errorf("compact fallback %q, %v", got, err)
	}
	s.config.format = "logfmt"
	got, err = s.render([]byte(`{"a":"1","b":"a\nb","msg":"a=b","c":"\"","d":"日本語"}`))
	if err != nil || string(got) != `a=1 b="a\nb" msg="a=b" c="\"" d=日本語`+"\n" {
		t.Errorf("logfmt %q, %v", got, err)
	}
	for _, bad := range []string{`[]`, `{`, `{"_msg":42}`, `{"x":"x"}{}`} {
		if _, err := s.render([]byte(bad)); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestHistogramValidation(t *testing.T) {
	s := session{config: settings{buckets: 10, step: "1m"}}
	for _, raw := range []string{"{}", `{"hits":[{"values":[1]}]}`, `{"hits":[{"timestamps":["x"],"values":[-1]}]}`} {
		if err := s.renderHistogram(io.Discard, strings.NewReader(raw)); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
	var out bytes.Buffer
	if err := s.renderHistogram(&out, strings.NewReader(`{"hits":[]}`)); err != nil || !strings.Contains(out.String(), "No matching events") {
		t.Error(out.String(), err)
	}
}

func TestPagerBufferAndNoPager(t *testing.T) {
	var out bytes.Buffer
	s := session{out: &out, diagnostics: io.Discard, config: settings{pager: "auto"}, ttyOut: true}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	p := s.newPager(ctx, cancel, query)
	if _, err := p.Write([]byte("one\n")); err != nil || out.Len() != 0 {
		t.Fatal(err)
	}
	if err := p.finish(nil); err != nil || out.String() != "one\n" {
		t.Error(out.String(), err)
	}
	p = s.newPager(ctx, cancel, tail)
	if _, err := p.Write([]byte("live\n")); err != nil || out.String() != "one\nlive\n" {
		t.Error(out.String(), err)
	}
}

func FuzzRenderedLog(f *testing.F) {
	for _, text := range []string{"hello", "line\nbreak", "🛒", "a=b", "\x1b[1mANSI", "\x1b]52;z\x07", "\x9b"} {
		f.Add(text)
	}
	f.Fuzz(func(t *testing.T, text string) {
		if len(text) > 65536 {
			return
		}
		row, _ := json.Marshal(map[string]string{"_msg": text})
		for _, format := range []string{"json", "pretty", "compact", "logfmt"} {
			s := session{config: settings{format: format}, ttyOut: true}
			out, err := s.render(row)
			if err != nil || bytes.IndexByte(out, 0x1b) >= 0 {
				t.Fatalf("%s unexpected ANSI or error", format)
			}
			if (format == "json" || format == "pretty") && !json.Valid(out) {
				t.Fatal("invalid JSON emitted")
			}
		}
	})
}
