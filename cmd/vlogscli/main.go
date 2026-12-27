// Command vlogscli runs LogsQL queries in a terminal or a pipeline.
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"

	"golang.org/x/term"

	"github.com/louis-co/open-vlogs/internal/buildinfo"
)

func main() {
	os.Exit(run(context.Background(), os.Args[1:], os.LookupEnv, os.Stdin, os.Stdout, os.Stderr))
}

func terminal(r any) bool {
	f, ok := r.(*os.File)
	return ok && term.IsTerminal(int(f.Fd()))
}

func run(ctx context.Context, args []string, env lookupEnv, in io.Reader, out, diag io.Writer) int {
	cfg, err := configure(args, env, diag)
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		fmt.Fprintln(diag, "vlogscli:", err)
		return 2
	}
	if cfg.version {
		fmt.Fprintln(out, "Open VLogs vlogscli", buildinfo.Version)
		return 0
	}
	if cfg.importHistory != "" {
		ctx, stop := signal.NotifyContext(ctx, os.Interrupt)
		defer stop()
		n, err := importVictoriaLogsHistory(ctx, cfg)
		if errors.Is(err, context.Canceled) {
			return 130
		}
		if err != nil {
			fmt.Fprintln(diag, "vlogscli:", err)
			return 1
		}
		fmt.Fprintf(diag, "Imported %d queries into new Open VLogs history.\n", n)
		return 0
	}
	client, err := newClient(cfg)
	if err != nil {
		fmt.Fprintln(diag, "vlogscli:", err)
		return 2
	}
	defer client.CloseIdleConnections()
	s := session{config: cfg, client: client, in: in, out: out, diagnostics: diag, interactive: cfg.query == "" && terminal(in) && terminal(diag), ttyOut: terminal(out)}
	if cfg.tls.insecure {
		fmt.Fprintln(diag, "Warning: TLS certificate verification is disabled.")
	}
	if cfg.query != "" {
		err = s.execute(ctx, cfg.query)
	} else {
		err = s.shell(ctx)
	}
	if err == nil {
		return 0
	}
	if errors.Is(err, context.Canceled) {
		return 130
	}
	fmt.Fprintln(diag, "vlogscli:", s.redact(err.Error()))
	return 1
}

func (s *session) shell(ctx context.Context) error {
	var read func(string) (string, error)
	if s.interactive {
		s.history.secrets = s.config.secrets
		if err := s.history.load(s.config.historyFile); err != nil {
			fmt.Fprintln(s.diagnostics, "History is in memory only:", s.redact(err.Error()))
		}
		fmt.Fprintln(s.diagnostics, "Open VLogs    Type ? for help, q to quit.")
		reader := bufio.NewReader(s.in)
		read = func(prompt string) (string, error) { return s.editLine(reader, prompt) }
	} else {
		sc := bufio.NewScanner(s.in)
		sc.Buffer(make([]byte, 64<<10), maxQueryBytes+1)
		read = func(string) (string, error) {
			if sc.Scan() {
				return sc.Text(), nil
			}
			if err := sc.Err(); err != nil {
				return "", err
			}
			return "", io.EOF
		}
	}
	var statement inputBuffer
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		prompt := ";> "
		if statement.pending() {
			prompt = ".. "
		}
		line, err := read(prompt)
		if errors.Is(err, errEditCanceled) {
			statement = inputBuffer{}
			continue
		}
		eof := errors.Is(err, io.EOF)
		if err != nil && !eof {
			return err
		}
		if !statement.pending() && !eof {
			handled, quit, err := s.control(strings.TrimSpace(line))
			if err != nil {
				if !s.interactive {
					return err
				}
				fmt.Fprintln(s.diagnostics, "vlogscli:", s.redact(err.Error()))
				continue
			}
			if quit {
				return nil
			}
			if handled {
				continue
			}
		}
		list, err := statement.feed(line, eof)
		if err != nil {
			if !s.interactive {
				return err
			}
			fmt.Fprintln(s.diagnostics, "vlogscli:", err)
			statement = inputBuffer{}
			continue
		}
		for _, text := range list {
			s.remember(text)
			if err := s.execute(ctx, text); err != nil {
				if !s.interactive {
					return err
				}
				if errors.Is(err, context.Canceled) {
					fmt.Fprintln(s.diagnostics, "Canceled.")
				} else {
					fmt.Fprintln(s.diagnostics, "vlogscli:", s.redact(err.Error()))
				}
			}
		}
		if eof {
			return nil
		}
	}
}

const helpText = `Enter a LogsQL query. Finish it with a semicolon or an empty line.
  q  \q                 exit
  \s  \m  \c            single JSON, multiline JSON, compact
  \logfmt  \csv         logfmt or CSV
  \tail QUERY;          follow new events (Ctrl+C to stop)
  \histogram QUERY;     show counts per time bucket
  \wrap_long_lines      toggle wrapping in less
  \enable_colors        allow ANSI styles in terminal compact output
  \disable_colors       escape ANSI styles again
  \highlight TEXT       mark literal text in compact/logfmt, empty clears
  \history              list recent queries
  \clear_history        clear saved and in-memory queries
  ?  \h  \?             print this help

Up/Down browse history. Ctrl+R searches backwards. Ctrl+C cancels.
In less, / searches, n finds the next match, arrows scroll and q closes.
`

func (s *session) control(line string) (handled, quit bool, err error) {
	if line == "" {
		return true, false, nil
	}
	cmd, arg := splitCommand(strings.TrimSuffix(line, ";"))
	if line == "q" || line == "q;" {
		return true, true, nil
	}
	if line == "?" {
		cmd = "\\h"
	}
	if !strings.HasPrefix(cmd, "\\") || cmd == "\\tail" || cmd == "\\hist" || cmd == "\\histogram" {
		return false, false, nil
	}
	if arg != "" && cmd != "\\highlight" {
		return true, false, errors.New("unexpected command arguments, type \\? for help")
	}
	var status string
	switch cmd {
	case "\\q", "\\quit":
		return true, true, nil
	case "\\?", "\\help", "\\h":
		fmt.Fprint(s.diagnostics, helpText)
	case "\\s", "\\json":
		s.config.format = "json"
		status = "singleline json output mode"
	case "\\m":
		s.config.format = "pretty"
		status = "multiline json output mode"
	case "\\c":
		s.config.format = "compact"
		s.compactCommand = true
		status = "compact output mode"
	case "\\logfmt":
		s.config.format = "logfmt"
		status = "logfmt output mode"
	case "\\csv":
		s.config.format = "csv"
		status = "CSV output mode"
	case "\\wrap_long_lines":
		s.config.wrap = !s.config.wrap
		status = "wrapping of long lines is disabled"
		if s.config.wrap {
			status = "wrapping of long lines is enabled"
		}
	case "\\enable_colors":
		s.config.colors = true
		status = "enabled colors in compact output mode"
	case "\\disable_color", "\\disable_colors":
		s.config.colors = false
		status = "disabled colors in compact output mode"
	case "\\highlight":
		s.config.highlight = arg
	case "\\history":
		for i, entry := range s.history.queries {
			fmt.Fprintf(s.diagnostics, "%4d  %s\n", i+1, displayText(entry, false))
		}
	case "\\clear_history":
		s.history.queries = nil
		s.history.size = 0
		return true, false, s.history.save()
	default:
		return true, false, errors.New("unknown command, type \\? for help")
	}
	if s.interactive && status != "" {
		fmt.Fprintln(s.diagnostics, status)
	}
	return true, false, nil
}

type inputBuffer struct {
	text  strings.Builder
	quote byte
}

func (q *inputBuffer) pending() bool { return q.text.Len() > 0 }

// Only unquoted terminators split queries. Comments are removed line by
// line, so a semicolon inside a comment cannot submit an incomplete command.
func (q *inputBuffer) feed(line string, eof bool) ([]string, error) {
	if len(line)+q.text.Len() > maxQueryBytes {
		return nil, errors.New("query exceeds 1 MiB")
	}
	var list []string
	finish := func() {
		s := strings.TrimSpace(q.text.String())
		if s != "" {
			list = append(list, s)
		}
		q.text.Reset()
	}
	if eof || (q.quote == 0 && strings.TrimSpace(line) == "") {
		finish()
		return list, nil
	}
	if q.pending() {
		q.text.WriteByte('\n')
	}
	for i := 0; i < len(line); i++ {
		c := line[i]
		if q.quote != 0 {
			q.text.WriteByte(c)
			if c == '\\' && q.quote != 96 && i+1 < len(line) {
				i++
				q.text.WriteByte(line[i])
				continue
			}
			if c == q.quote {
				q.quote = 0
			}
			continue
		}
		switch c {
		case '"', '\'', 96:
			q.quote = c
			q.text.WriteByte(c)
		case '#':
			for i < len(line) && line[i] != '\n' {
				i++
			}
			if q.pending() {
				q.text.WriteByte(' ')
			}
		case ';':
			finish()
		default:
			if !q.pending() && (c == ' ' || c == '\t' || c == '\n') {
				continue
			}
			q.text.WriteByte(c)
		}
	}
	return list, nil
}
