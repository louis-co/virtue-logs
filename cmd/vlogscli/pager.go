package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"unicode/utf8"

	"golang.org/x/term"
)

func (s *session) dimensions() (int, int) {
	if out, ok := s.out.(*os.File); ok {
		w, h, err := term.GetSize(int(out.Fd()))
		if err == nil && w > 0 && h > 0 {
			return w, h
		}
	}
	return 80, 24
}

// Buffer at most a screen before deciding to start less. Once the pager
// starts, its pipe supplies natural backpressure to the HTTP response.
type pageWriter struct {
	s            *session
	ctx          context.Context
	cancel       context.CancelFunc
	buffer       bytes.Buffer
	width, lines int
	direct       bool
	pipe         io.WriteCloser
	done         chan error
}

func (s *session) newPager(ctx context.Context, cancel context.CancelFunc, mode operation) *pageWriter {
	w, h := s.dimensions()
	direct := !s.ttyOut || mode == tail || s.config.pager == "never"
	return &pageWriter{s: s, ctx: ctx, cancel: cancel, width: w, lines: max(1, h-2), direct: direct}
}

func (p *pageWriter) Write(b []byte) (int, error) {
	if p.direct {
		return p.s.out.Write(b)
	}
	if p.pipe != nil {
		return p.pipe.Write(b)
	}
	if p.s.config.wrap {
		for line := range bytes.SplitSeq(b, []byte{'\n'}) {
			if n := utf8.RuneCount(line); n > 0 {
				p.lines -= (n - 1) / p.width
			}
		}
	}
	p.lines -= bytes.Count(b, []byte{'\n'})
	if p.s.config.pager == "auto" && p.lines >= 0 && p.buffer.Len()+len(b) <= 256<<10 {
		return p.buffer.Write(b)
	}
	if err := p.start(); err != nil {
		if p.s.config.pager == "always" {
			return 0, fmt.Errorf("start less: %w", err)
		}
		p.direct = true
		if _, err := p.buffer.WriteTo(p.s.out); err != nil {
			return 0, err
		}
		return p.s.out.Write(b)
	}
	if _, err := p.buffer.WriteTo(p.pipe); err != nil {
		return 0, err
	}
	return p.pipe.Write(b)
}

func (p *pageWriter) start() error {
	args := []string{"-R", "-X"}
	if !p.s.config.wrap {
		args = append(args, "-S")
	}
	cmd := exec.CommandContext(p.ctx, "less", args...)
	cmd.Stdout = p.s.out
	cmd.Stderr = p.s.diagnostics
	// Never export datasource authentication or user-defined shell hooks
	// to a child. Disable less shell escapes, history and file opening.
	cmd.Env = []string{"LESSSECURE=1", "LESSHISTFILE=-", "LESSCHARSET=utf-8"}
	for _, key := range []string{"TERM", "LANG", "LC_ALL", "LC_CTYPE", "COLORTERM"} {
		if value, ok := os.LookupEnv(key); ok && !strings.ContainsRune(value, 0) {
			cmd.Env = append(cmd.Env, key+"="+value)
		}
	}
	pipe, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		pipe.Close()
		return err
	}
	p.pipe = pipe
	p.done = make(chan error, 1)
	go func() {
		err := cmd.Wait()
		// Quit immediately releases an upstream server which might be
		// waiting to send another batch or running a slow transformation.
		p.cancel()
		p.done <- err
	}()
	return nil
}

func (p *pageWriter) finish(readErr error) error {
	if p.pipe == nil {
		if p.buffer.Len() > 0 {
			if _, err := p.buffer.WriteTo(p.s.out); err != nil {
				return err
			}
		}
		return readErr
	}
	_ = p.pipe.Close()
	err := <-p.done
	if err != nil {
		return fmt.Errorf("pager exited: %w", err)
	}
	if errors.Is(readErr, context.Canceled) || errors.Is(readErr, os.ErrClosed) || errors.Is(readErr, io.ErrClosedPipe) {
		return nil
	}
	if readErr != nil && p.ctx.Err() != nil {
		var pathErr *os.PathError
		if errors.As(readErr, &pathErr) && pathErr.Op == "write" {
			return nil
		}
	}
	return readErr
}
