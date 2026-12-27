package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

const (
	historyMarker     = "Open VLogs query history v1"
	maxHistoryEntries = 500
	maxHistoryBytes   = 2 << 20
	maxHistoryLine    = 64 << 10
)

type history struct {
	path    string
	last    *unix.Stat_t
	queries []string
	size    int
	secrets []string
}

// term.History's Add callback fires on every line, before we know whether
// the user entered a complete query. Save complete expressions ourselves.
func (h *history) Add(string)      {}
func (h *history) Len() int        { return len(h.queries) }
func (h *history) At(i int) string { return h.queries[len(h.queries)-1-i] }

var sensitiveQuery = regexp.MustCompile(`(?i)(authorization|password|passwd|cookie|bearer\s|token|api[._ -]?key|secret|private[._ -]?key|https?://[^/ ]+@)`)

func safeHistoryText(text string) bool {
	if !utf8.ValidString(text) {
		return false
	}
	for _, c := range text {
		if unicode.IsControl(c) && c != '\n' && c != '\t' || unicode.In(c, unicode.Cf, unicode.Zl, unicode.Zp) {
			return false
		}
	}
	return true
}

func (h *history) retain(text string) bool {
	if text == "" || len(text) > maxHistoryLine || sensitiveQuery.MatchString(text) {
		return false
	}
	for _, v := range h.secrets {
		if v != "" && strings.Contains(text, v) {
			return false
		}
	}
	if !safeHistoryText(text) {
		return false
	}
	if h.Len() > 0 && h.At(0) == text {
		return false
	}
	h.queries = append(h.queries, text)
	h.size += len(text)
	for h.Len() > maxHistoryEntries || h.size > maxHistoryBytes {
		h.size -= len(h.queries[0])
		h.queries[0] = ""
		h.queries = h.queries[1:]
	}
	return true
}

func (s *session) remember(text string) {
	if !s.interactive || !s.history.retain(text+";") {
		return
	}
	if err := s.history.save(); err != nil {
		fmt.Fprintln(s.diagnostics, "History is now in memory only:", s.redact(err.Error()))
		s.history.path = ""
	}
}

// Decode into a fresh history. A bad record must not leave a partially
// imported history available for recall or for a later save.
func (h *history) load(path string) error {
	if path == "" || path == "-" {
		return nil
	}
	next := history{path: path, secrets: h.secrets}
	first := true
	err := next.read(context.Background(), path, false, func(line string) error {
		if first {
			first = false
			if line != historyMarker {
				return errors.New("unrecognized history format, existing file left untouched")
			}
			return nil
		}
		var text string
		if !strings.HasPrefix(line, `"`) || !utf8.ValidString(line) || json.Unmarshal([]byte(line), &text) != nil || !safeHistoryText(text) {
			return errors.New("invalid history record")
		}
		next.retain(text)
		return nil
	})
	if err != nil {
		return err
	}
	*h = next
	return nil
}

func importVictoriaLogsHistory(ctx context.Context, cfg settings) (int, error) {
	h := history{secrets: cfg.secrets}
	// The released terminal writes one Go-quoted string per record, oldest
	// first. Commands and unsuccessful queries are included. No file header.
	err := h.read(ctx, cfg.importHistory, true, func(line string) error {
		text, err := strconv.Unquote(line)
		if err != nil || strconv.Quote(text) != line || !safeHistoryText(text) {
			return errors.New("invalid or unsafe VictoriaLogs history record")
		}
		if len(text) <= maxHistoryLine {
			h.retainVictoriaLogsQuery(text)
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	if h.Len() == 0 {
		return 0, errors.New("no eligible queries in VictoriaLogs history")
	}
	// Start with no destination snapshot. Publication must be create-only.
	h.path = cfg.historyFile
	if err := h.write(ctx); err != nil {
		return 0, err
	}
	return h.Len(), nil
}

// Only recall single expressions. Normalize blank-line submissions and
// strip comments using the same rules as typed input. Do not call control
// or execute for any record, even if it looks like a shell command.
func (h *history) retainVictoriaLogsQuery(text string) {
	var q inputBuffer
	list, err := q.feed(text, false)
	if err != nil || q.quote != 0 {
		return
	}
	rest, _ := q.feed("", true)
	list = append(list, rest...)
	if len(list) != 1 {
		return
	}
	query := list[0]
	cmd, arg := splitCommand(query)
	if query == "q" || query == "?" || strings.HasPrefix(cmd, "\\") && (cmd != "\\tail" || arg == "") {
		return
	}
	h.retain(query + ";")
}
