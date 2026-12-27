package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"golang.org/x/term"
)

var errEditCanceled = errors.New("line canceled")

// Feed exactly one submitted line into each terminal editor. This preserves
// pasted subsequent commands in the shared reader and lets us distinguish
// Ctrl+C (discard) from Ctrl+D (EOF) when ReadLine returns io.EOF.
type terminalInput struct {
	reader *bufio.Reader
	io.Writer
	canceled bool
}

func (r *terminalInput) Read(p []byte) (int, error) {
	for i := range p {
		b, err := r.reader.ReadByte()
		if err != nil {
			return i, err
		}
		if b == '\n' {
			b = '\r'
		}
		p[i] = b
		if b == 3 {
			r.canceled = true
		}
		if b == 3 || b == 4 || b == '\r' || r.reader.Buffered() == 0 {
			return i + 1, nil
		}
	}
	return len(p), nil
}

func (s *session) editLine(reader *bufio.Reader, prompt string) (line string, err error) {
	fd := int(s.in.(*os.File).Fd())
	previous, err := term.MakeRaw(fd)
	if err != nil {
		return "", err
	}
	defer func() {
		if restoreErr := term.Restore(fd, previous); restoreErr != nil {
			err = restoreErr
		}
	}()
	w, h, err := term.GetSize(fd)
	if err != nil || w < 1 || h < 1 {
		w, h = 80, 24
	}
	return readEdited(reader, s.diagnostics, prompt, &s.history, w, h)
}

func readEdited(reader *bufio.Reader, out io.Writer, prompt string, h *history, width, height int) (string, error) {
	stream := &terminalInput{reader: reader, Writer: out}
	editor := term.NewTerminal(stream, prompt)
	editor.History = h
	_ = editor.SetSize(width, height)
	var needle string
	next := -1
	editor.AutoCompleteCallback = func(line string, pos int, key rune) (string, int, bool) {
		if key != 18 {
			next = -1
			return "", 0, false
		}
		if next < 0 {
			needle = line
			next = 0
		}
		for range h.Len() {
			entry := h.At(next)
			next = (next + 1) % h.Len()
			if strings.Contains(entry, needle) {
				return entry, len(entry), true
			}
		}
		return line, pos, true
	}
	line, err := editor.ReadLine()
	if stream.canceled {
		fmt.Fprint(out, "^C\r\n")
		return "", errEditCanceled
	}
	if errors.Is(err, io.EOF) {
		fmt.Fprint(out, "\r\n")
	}
	return line, err
}
