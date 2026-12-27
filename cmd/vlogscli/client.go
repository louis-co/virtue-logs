package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"time"
	"unicode"
)

type operation string

const (
	query         operation = "query"
	tail          operation = "tail"
	histogram     operation = "hits"
	maxQueryBytes           = 1 << 20
)

type session struct {
	config              settings
	client              *http.Client
	in                  io.Reader
	out, diagnostics    io.Writer
	interactive, ttyOut bool
	compactCommand      bool // \c follows vlogscli, -format=compact retains the pipeline format.
	history             history
}

func newClient(c settings) (*http.Client, error) {
	cfg, err := c.tls.config()
	if err != nil {
		return nil, err
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = cfg
	if !c.tcp6 {
		dial := transport.DialContext
		transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
			if network == "tcp" {
				network = "tcp4"
			}
			return dial(ctx, network, address)
		}
	}
	// Explicit targets only. A redirect cannot forward custom headers or
	// credentials to an unintended endpoint.
	return &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, nil
}

func (s *session) form(text string, mode operation) url.Values {
	c := s.config
	if c.since != "" {
		if mode == tail {
			c.tailHistory = c.since
		} else {
			c.start = c.since
		}
	}
	form := url.Values{"query": {text}}
	for key, v := range map[string]string{"start": c.start, "end": c.end} {
		if v != "" {
			form.Set(key, v)
		}
	}
	switch mode {
	case tail:
		for key, v := range map[string]string{"start_offset": c.tailHistory, "offset": c.delay, "refresh_interval": c.refresh} {
			if v != "" {
				form.Set(key, v)
			}
		}
	case histogram:
		form.Set("step", c.step)
		form.Set("fields_limit", strconv.Itoa(c.top))
		for field := range strings.SplitSeq(c.group, ",") {
			if field = strings.TrimSpace(field); field != "" {
				form.Add("field", field)
			}
		}
	default:
		if c.limit > 0 {
			form.Set("limit", strconv.Itoa(c.limit))
		}
		if s.format() == "csv" {
			form.Set("format", "csv")
		}
	}
	return form
}

func (s *session) redact(msg string) string {
	for _, value := range s.config.secrets {
		if value != "" {
			msg = strings.ReplaceAll(msg, value, "[redacted]")
		}
	}
	return displayText(msg, false)
}

func (s *session) execute(parent context.Context, raw string) error {
	text := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(raw), ";"))
	mode := query
	switch {
	case s.config.tail:
		mode = tail
	case s.config.histogram:
		mode = histogram
	}
	if command, rest := splitCommand(text); command == "\\tail" || command == "\\histogram" || command == "\\hist" {
		if command == "\\tail" {
			mode = tail
		} else {
			mode = histogram
		}
		text = rest
	}
	if text == "" {
		return errors.New("enter a LogsQL expression, use * to match every log")
	}
	if len(text) > maxQueryBytes {
		return errors.New("query exceeds 1 MiB")
	}
	if mode == tail && s.format() == "csv" {
		return errors.New("tail needs a streaming format such as json, compact or logfmt")
	}
	endpoint, err := s.config.endpoint(mode)
	if err != nil {
		return err
	}
	signalCtx, stop := signal.NotifyContext(parent, os.Interrupt)
	defer stop()
	ctx := signalCtx
	if s.config.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.config.timeout)
		defer cancel()
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(s.form(text, mode).Encode()))
	if err != nil {
		return errors.New("invalid HTTP endpoint")
	}
	req.Header = s.config.headers.Clone()
	if req.Header == nil {
		req.Header = make(http.Header)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("User-Agent", "open-vlogs/vlogscli")
	if s.interactive {
		fmt.Fprintf(s.diagnostics, "executing [%s]… ", s.redact(text))
	}
	started := time.Now()
	resp, err := s.client.Do(req)
	elapsed := time.Since(started)
	if err != nil {
		if s.interactive {
			fmt.Fprintln(s.diagnostics)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var uerr *url.Error
		if errors.As(err, &uerr) {
			err = uerr.Err
		}
		return fmt.Errorf("request failed: %s", s.redact(err.Error()))
	}
	defer resp.Body.Close()
	if s.interactive {
		if d, err := strconv.ParseFloat(resp.Header.Get("VL-Request-Duration-Seconds"), 64); err == nil && d >= 0 {
			fmt.Fprintf(s.diagnostics, "server duration %.3fs\n", d)
		} else {
			fmt.Fprintf(s.diagnostics, "response headers in %.3fs\n", elapsed.Seconds())
		}
	}
	if resp.StatusCode/100 != 2 {
		msg := ""
		if resp.StatusCode != 401 && resp.StatusCode != 403 {
			b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			if detail := strings.TrimSpace(string(b)); detail != "" {
				msg = ": " + s.redact(detail)
			}
		}
		return fmt.Errorf("HTTP %d %s%s", resp.StatusCode, http.StatusText(resp.StatusCode), msg)
	}
	switch resp.Header.Get("VL-Partial-Response") {
	case "true":
		fmt.Fprintln(s.diagnostics, "Warning: the server returned partial results.")
	case "unknown":
		fmt.Fprintln(s.diagnostics, "Warning: the server cannot guarantee complete results.")
	}
	page := s.newPager(ctx, cancel, mode)
	switch {
	case mode == histogram:
		err = s.renderHistogram(page, resp.Body)
	case s.format() == "csv":
		if !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/csv") {
			return errors.New("server did not return CSV")
		}
		if s.ttyOut {
			err = copyTerminalCSV(page, resp.Body)
		} else {
			_, err = io.Copy(page, resp.Body)
		}
	default:
		err = s.readRows(page, resp.Body, mode)
	}
	if err == nil && resp.Trailer.Get("X-Open-VLogs-Error") != "" {
		err = errors.New("the server ended the response early, results are incomplete")
	}
	err = page.finish(err)
	if signalCtx.Err() != nil {
		return signalCtx.Err()
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return ctx.Err()
	}
	return err
}

func (s *session) readRows(w io.Writer, r io.Reader, mode operation) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), maxLineBytes)
	count := 0
	for sc.Scan() {
		b, err := s.render(sc.Bytes())
		if err != nil {
			return err
		}
		if len(b) == 0 {
			continue
		}
		if _, err = w.Write(b); err != nil {
			return err
		}
		count++
		if mode == tail && s.config.limit > 0 && count >= s.config.limit {
			return nil
		}
	}
	if err := sc.Err(); err != nil {
		return fmt.Errorf("read response: %w", err)
	}
	return nil
}

func copyTerminalCSV(w io.Writer, r io.Reader) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), maxLineBytes)
	for sc.Scan() {
		if _, err := fmt.Fprintln(w, displayText(sc.Text(), false)); err != nil {
			return err
		}
	}
	return sc.Err()
}

func splitCommand(s string) (string, string) {
	i := strings.IndexFunc(s, unicode.IsSpace)
	if i < 0 {
		return strings.ToLower(s), ""
	}
	return strings.ToLower(s[:i]), strings.TrimSpace(s[i:])
}
