package logging

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"
)

func settings(t *testing.T, args ...string) Options {
	t.Helper()
	var o Options
	fs := flag.NewFlagSet("logging", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	o.Flags(fs)
	if err := fs.Parse(args); err != nil {
		t.Fatal(err)
	}
	return o
}

func TestSettings(t *testing.T) {
	for _, arg := range []string{"-loggerLevel=TRACE", "-loggerFormat=svg", "-loggerOutput=path", "-loggerTimezone=Invalid/Invalid", "-loggerJSONFields=ts:msg", "-loggerJSONFields=level:type,level:severity", "-loggerJSONFields=other:field", "-loggerJSONFields=msg:", "-loggerJSONFields=ts", "-loggerJSONFields=ts:x,y:x", "-loggerMaxArgLen=-2", "-loggerErrorsPerSecondLimit=-1", "-loggerWarnsPerSecondLimit=-1"} {
		if _, err := settings(t, arg).build(); err == nil {
			t.Errorf("accepted %q", arg)
		}
	}
}

func TestFormat(t *testing.T) {
	var out bytes.Buffer
	l, err := settings(t, "-loggerFormat=json", "-loggerLevel=warn", "-loggerTimezone=Europe/Zurich", "-loggerJSONFields=ts:timestamp,caller:source,msg:message,level:severity", "-loggerMaxArgLen=10").build()
	if err != nil {
		t.Fatal(err)
	}
	l.output = &out
	now := time.Date(2026, 1, 2, 9, 35, 20, 45, time.UTC)
	l.write(info, now, 1, "invisible")
	l.write(warn, now, 1, "unicode=%s n=%03d value=%s %v", "こんにちは世界", 7, []byte("abcde-removed-fghij"), fmt.Errorf("error"))
	if bytes.Count(out.Bytes(), []byte("\n")) != 1 {
		t.Fatal(out.String())
	}
	got := map[string]string{}
	if err = json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got) != 4 || got["timestamp"] != "2026-01-02T10:35:20.000000045+01:00" || got["severity"] != "WARN" || !strings.HasPrefix(got["source"], "logging_test.go:") || got["message"] != "unicode=こ..界 n=007 value=abcde..fghij error" {
		t.Fatal(got)
	}
	out.Reset()
	l, err = settings(t, "-loggerDisableTimestamps").build()
	if err != nil {
		t.Fatal(err)
	}
	l.output = &out
	l.write(errLevel, now, 1, "%s", "line\nnext\r")
	if !regexp.MustCompile("^ERROR logging_test.go:[0-9]+ line\\\\nnext\\\\r\\n$").Match(out.Bytes()) {
		t.Fatal(out.String())
	}
}

func TestRateLimiting(t *testing.T) {
	var out bytes.Buffer
	l, err := settings(t, "-loggerWarnsPerSecondLimit=7", "-loggerErrorsPerSecondLimit=3", "-loggerFormat=json", "-loggerDisableTimestamps").build()
	if err != nil {
		t.Fatal(err)
	}
	l.output = &out
	for sec := range 3 {
		var wg sync.WaitGroup
		for range 50 {
			wg.Go(func() {
				for _, level := range []severity{info, warn, errLevel, fatal} {
					l.write(level, time.Unix(int64(sec), 0), 1, "test")
				}
			})
		}
		wg.Wait()
	}
	counts := map[string]int{}
	for _, line := range bytes.Split(bytes.TrimSpace(out.Bytes()), []byte{'\n'}) {
		var row map[string]string
		if json.Unmarshal(line, &row) != nil || len(row) != 3 || row["msg"] != "test" {
			t.Fatal(string(line))
		}
		counts[row["level"]]++
	}
	if counts["INFO"] != 150 || counts["WARN"] != 21 || counts["ERROR"] != 9 || counts["FATAL"] != 150 {
		t.Fatal(counts)
	}
}

func TestProcessLogger(t *testing.T) {
	if os.Getenv("OPEN_VLOGS_LOGGING_TEST_CHILD") == "yes" {
		if err := settings(t, "-loggerFormat=json", "-loggerOutput=stdout", "-loggerDisableTimestamps").Install(); err != nil {
			t.Fatal(err)
		}
		Infof("server %s", "ready")
		Warnf("slow")
		Errorf("failed")
		log.Printf("external")
		Fatalf("stop")
		return
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestProcessLogger$")
	cmd.Env = append(os.Environ(), "OPEN_VLOGS_LOGGING_TEST_CHILD=yes")
	var out, errBuf bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err == nil || cmd.ProcessState.ExitCode() != 1 || errBuf.Len() != 0 {
		t.Fatalf("exit %v %s", err, errBuf.String())
	}
	lines := bytes.Split(bytes.TrimSpace(out.Bytes()), []byte("\n"))
	if len(lines) != 5 {
		t.Fatal(out.String())
	}
	for i, level := range []string{"INFO", "WARN", "ERROR", "INFO", "FATAL"} {
		var got map[string]string
		if json.Unmarshal(lines[i], &got) != nil || len(got) != 3 || got["level"] != level || i != 3 && !strings.HasPrefix(got["caller"], "logging_test.go:") {
			t.Fatal(string(lines[i]))
		}
	}
}

func FuzzTruncate(f *testing.F) {
	f.Add("a⭐b", 3)
	f.Add("ありがとうございます", 10)
	f.Fuzz(func(t *testing.T, s string, n int) {
		if !utf8.ValidString(s) || n < 0 {
			return
		}
		out := truncate(s, n)
		if !utf8.ValidString(out) || n > 0 && len(s) > n && len(out) > n+2 || (n == 0 || len(s) <= n) && out != s {
			t.Fatal("invalid truncation")
		}
	})
}
