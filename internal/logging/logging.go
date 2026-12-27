// Package logging provides the common operator-facing server log format.
package logging

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	_ "time/tzdata"
	"unicode/utf8"
)

type Options struct {
	DisableTimestamps                           bool
	Format, JSONFields, Level, Output, Timezone string
	MaxArgLen, ErrorsPerSecond, WarnsPerSecond  int
}

func (o *Options) Flags(fs *flag.FlagSet) {
	fs.BoolVar(&o.DisableTimestamps, "loggerDisableTimestamps", false, "omit timestamps in server logs")
	fs.StringVar(&o.Format, "loggerFormat", "default", "server log format, default or json")
	fs.StringVar(&o.JSONFields, "loggerJSONFields", "", "rename JSON log keys, for example ts:timestamp,msg:message")
	fs.StringVar(&o.Level, "loggerLevel", "INFO", "minimum log severity, INFO, WARN, ERROR, FATAL or PANIC")
	fs.StringVar(&o.Output, "loggerOutput", "stderr", "write server logs to stderr or stdout")
	fs.StringVar(&o.Timezone, "loggerTimezone", "UTC", "IANA timezone or Local for log timestamps")
	fs.IntVar(&o.MaxArgLen, "loggerMaxArgLen", 5000, "retain the ends of longer logged arguments, zero for unlimited")
	fs.IntVar(&o.ErrorsPerSecond, "loggerErrorsPerSecondLimit", 0, "maximum ERROR entries per second, zero for unlimited")
	fs.IntVar(&o.WarnsPerSecond, "loggerWarnsPerSecondLimit", 0, "maximum WARN entries per second, zero for unlimited")
}

type severity int

const (
	info severity = iota
	warn
	errLevel
	fatal
	panicLevel
)

var names = [...]string{"INFO", "WARN", "ERROR", "FATAL", "PANIC"}
var fields = [...]string{"ts", "level", "caller", "msg"}
var current atomic.Pointer[logger]

type logger struct {
	options       Options
	output        io.Writer
	location      *time.Location
	minimum       severity
	keys          [4]string
	mu            sync.Mutex
	second        int64
	warns, errors int
}

func (o Options) build() (*logger, error) {
	l := &logger{options: o, keys: fields, minimum: -1}
	switch o.Output {
	case "stderr":
		l.output = os.Stderr
	case "stdout":
		l.output = os.Stdout
	default:
		return nil, errors.New("loggerOutput must be stderr or stdout")
	}
	if o.Format != "json" && o.Format != "default" {
		return nil, errors.New("loggerFormat must be default or json")
	}
	if o.MaxArgLen < 0 || o.ErrorsPerSecond < 0 || o.WarnsPerSecond < 0 {
		return nil, errors.New("logging limits cannot be negative")
	}
	for i, name := range names {
		if strings.EqualFold(o.Level, name) {
			l.minimum = severity(i)
			break
		}
	}
	if l.minimum < 0 {
		return nil, errors.New("invalid loggerLevel")
	}
	loc, err := time.LoadLocation(o.Timezone)
	if err != nil || o.Timezone == "" {
		return nil, errors.New("invalid loggerTimezone")
	}
	l.location = loc
	if o.JSONFields != "" {
		used := [4]bool{}
		for pair := range strings.SplitSeq(o.JSONFields, ",") {
			source, target, ok := strings.Cut(pair, ":")
			source = strings.TrimSpace(source)
			target = strings.TrimSpace(target)
			if !ok || target == "" || strings.ContainsAny(target, ":\n\r\x00") || !utf8.ValidString(target) {
				return nil, errors.New("invalid loggerJSONFields mapping")
			}
			valid := false
			for i, key := range fields {
				if key == source && !used[i] {
					l.keys[i] = target
					used[i], valid = true, true
					break
				}
			}
			if !valid {
				return nil, errors.New("loggerJSONFields requires distinct source fields ts, level, caller or msg")
			}
		}
		for i, key := range l.keys {
			for _, other := range l.keys[:i] {
				if key == other {
					return nil, errors.New("duplicate loggerJSONFields output key")
				}
			}
		}
	}
	return l, nil
}

// Install is called exactly once, before opening the service listeners.
// Route library diagnostics to the same sink to avoid mixing JSON and text.
func (o Options) Install() error {
	l, err := o.build()
	if err != nil {
		return err
	}
	current.Store(l)
	log.SetFlags(0)
	log.SetPrefix("")
	log.SetOutput(adapter{l})
	return nil
}

type adapter struct{ l *logger }

func (a adapter) Write(b []byte) (int, error) {
	level := info
	s := strings.TrimSuffix(string(b), "\n")
	switch {
	case strings.HasPrefix(s, "http: panic serving"):
		level = errLevel
	case strings.HasPrefix(s, "http: "):
		level = warn
	}
	a.l.write(level, time.Now(), 4, "%s", s)
	return len(b), nil
}

// A per-severity, per-second budget is shared by all request goroutines.
// Filter before formatting, especially when verbose ingestion logging is on.
func (l *logger) allow(s severity, now time.Time) bool {
	if s < l.minimum {
		return false
	}
	if s != warn && s != errLevel {
		return true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if sec := now.Unix(); sec != l.second {
		l.second, l.warns, l.errors = sec, 0, 0
	}
	count, limit := &l.warns, l.options.WarnsPerSecond
	if s == errLevel {
		count, limit = &l.errors, l.options.ErrorsPerSecond
	}
	if limit <= 0 {
		return true
	}
	if *count >= limit {
		return false
	}
	*count++
	return true
}

func truncate(s string, n int) string {
	if n == 0 || len(s) <= n {
		return s
	}
	i, j := n/2, len(s)-n/2
	for i > 0 && !utf8.RuneStart(s[i]) {
		i--
	}
	for j < len(s) && !utf8.RuneStart(s[j]) {
		j++
	}
	return s[:i] + ".." + s[j:]
}

type shortArg struct {
	v     any
	limit int
}

func (a shortArg) Format(state fmt.State, verb rune) {
	// Preserve verbs, width, flags and type-specific formatting before clipping.
	s := fmt.Sprintf(fmt.FormatString(state, verb), a.v)
	_, _ = io.WriteString(state, truncate(s, a.limit))
}

func (l *logger) write(s severity, now time.Time, depth int, format string, args ...any) {
	if !l.allow(s, now) {
		return
	}
	if l.options.MaxArgLen > 0 && len(args) > 0 {
		clipped := make([]any, len(args))
		for i, v := range args {
			clipped[i] = shortArg{v, l.options.MaxArgLen}
		}
		args = clipped
	}
	msg := strings.TrimSuffix(fmt.Sprintf(format, args...), "\n")
	_, file, line, _ := runtime.Caller(depth)
	caller := filepath.Base(file) + ":" + strconv.Itoa(line)
	stamp := ""
	if !l.options.DisableTimestamps {
		stamp = now.In(l.location).Format(time.RFC3339Nano)
	}
	var entry []byte
	if l.options.Format == "json" {
		k := l.keys
		row := map[string]string{k[1]: names[s], k[2]: caller, k[3]: msg}
		if stamp != "" {
			row[k[0]] = stamp
		}
		entry, _ = json.Marshal(row)
	} else {
		if stamp != "" {
			stamp += " "
		}
		msg = strings.ReplaceAll(strings.ReplaceAll(msg, "\r", "\\r"), "\n", "\\n")
		entry = []byte(stamp + names[s] + " " + caller + " " + msg)
	}
	l.mu.Lock()
	_, _ = l.output.Write(append(entry, '\n'))
	l.mu.Unlock()
}

func emit(s severity, format string, args ...any) {
	if l := current.Load(); l != nil {
		l.write(s, time.Now(), 3, format, args...)
	} else {
		log.Printf(format, args...)
	}
}
func Infof(format string, args ...any)  { emit(info, format, args...) }
func Warnf(format string, args ...any)  { emit(warn, format, args...) }
func Errorf(format string, args ...any) { emit(errLevel, format, args...) }
func Fatalf(format string, args ...any) { emit(fatal, format, args...); os.Exit(1) }
func Panicf(format string, args ...any) {
	emit(panicLevel, format, args...)
	panic(fmt.Sprintf(format, args...))
}
