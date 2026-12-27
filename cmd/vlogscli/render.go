package main

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

const maxLineBytes = 16 << 20

type field struct{ key, value string }

func decodeFields(line []byte) ([]field, error) {
	d := json.NewDecoder(bytes.NewReader(line))
	if tok, err := d.Token(); err != nil || tok != json.Delim('{') {
		return nil, errors.New("expected a JSON object")
	}
	var out []field
	for d.More() {
		k, err := d.Token()
		if err != nil {
			return nil, err
		}
		var v string
		if err := d.Decode(&v); err != nil {
			return nil, errors.New("expected string-valued log fields")
		}
		out = append(out, field{k.(string), v})
	}
	if _, err := d.Token(); err != nil {
		return nil, err
	}
	return out, nil
}

func jsonLine(line []byte, pretty bool) ([]byte, error) {
	// JSON permits DEL and C1 controls as literal characters. Write their
	// escape forms so a terminal never interprets them as commands.
	if bytes.IndexFunc(line, func(r rune) bool { return r >= 0x7f && r <= 0x9f }) >= 0 {
		var safe bytes.Buffer
		for _, r := range string(line) {
			if r >= 0x7f && r <= 0x9f {
				fmt.Fprintf(&safe, "\\u%04x", r)
			} else {
				safe.WriteRune(r)
			}
		}
		line = safe.Bytes()
	}
	var buf bytes.Buffer
	var err error
	if pretty {
		err = json.Indent(&buf, line, "", "  ")
	} else {
		err = json.Compact(&buf, line)
	}
	if err != nil {
		return nil, errors.New("invalid JSON response from log server")
	}
	buf.WriteByte('\n')
	return buf.Bytes(), nil
}

func logfmtValue(v string) string {
	if v == "" || strings.IndexFunc(v, func(r rune) bool {
		return r == '=' || r == '"' || r == '\\' || unicode.IsSpace(r) || unicode.IsControl(r)
	}) >= 0 {
		return strconv.Quote(v)
	}
	return v
}

func logfmt(fields []field) string {
	var b strings.Builder
	for i, f := range fields {
		if i > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(logfmtValue(f.key))
		b.WriteByte('=')
		b.WriteString(logfmtValue(f.value))
	}
	return b.String()
}

var sgr = regexp.MustCompile("^\x1b\\[[0-9;:]{0,64}m")

// Do not turn arbitrary log content into terminal commands. Even when
// colors are requested, accept only complete SGR sequences, never OSC,
// cursor movement, erase, clipboard, carriage return or other control bytes.
func displayText(s string, colors bool) string {
	var b strings.Builder
	hasColor := false
	for s != "" {
		if colors && s[0] == 0x1b {
			if code := sgr.FindString(s); code != "" {
				b.WriteString(code)
				hasColor = true
				s = s[len(code):]
				continue
			}
		}
		r, n := utf8.DecodeRuneInString(s)
		s = s[n:]
		switch {
		case r == '\t' || r == '\n':
			b.WriteRune(r)
		case unicode.IsControl(r):
			fmt.Fprintf(&b, "\\x%02x", r)
		default:
			b.WriteRune(r)
		}
	}
	if hasColor {
		b.WriteString("\x1b[0m")
	}
	return b.String()
}

func (s *session) render(line []byte) ([]byte, error) {
	line = bytes.TrimSpace(line)
	if len(line) == 0 {
		return nil, nil
	}
	if line[0] != '{' {
		return nil, errors.New("expected one JSON object per result")
	}
	format := s.format()
	if format == "json" || format == "pretty" {
		return jsonLine(line, format == "pretty")
	}
	if !json.Valid(line) {
		return nil, errors.New("invalid log record")
	}
	fields, err := decodeFields(line)
	if err != nil {
		return nil, err
	}
	var text string
	if format == "compact" {
		stamp, value, n := "", "", 0
		for _, f := range fields {
			if f.key == "_time" {
				stamp = f.value
			} else {
				n++
				value = f.value
			}
		}
		switch {
		case n > 1 && s.compactCommand:
			text = logfmt(fields)
		case n > 1:
			return jsonLine(line, false)
		default:
			text = stamp
			if stamp != "" && n == 1 {
				if s.compactCommand {
					text += "\t"
				} else {
					text += " "
				}
			}
			text = displayText(text+value, s.ttyOut && s.config.colors)
		}
	} else {
		text = logfmt(fields)
	}
	if highlight := s.config.highlight; highlight != "" && s.ttyOut {
		text = strings.ReplaceAll(text, highlight, "\x1b[1;30;103m"+highlight+"\x1b[0m")
	}
	return []byte(text + "\n"), nil
}

func (s *session) format() string {
	if s.config.format != "" {
		return s.config.format
	}
	if s.ttyOut {
		return "pretty"
	}
	return "json"
}

type hitSeries struct {
	Fields     map[string]string `json:"fields"`
	Timestamps []string          `json:"timestamps"`
	Values     []int64           `json:"values"`
	Total      int64             `json:"total"`
}

type hitResponse struct {
	Hits []hitSeries `json:"hits"`
}

func (h hitSeries) label() string {
	if len(h.Fields) == 0 {
		return "All events"
	}
	fields := make([]field, 0, len(h.Fields))
	for _, k := range slices.Sorted(maps.Keys(h.Fields)) {
		fields = append(fields, field{k, h.Fields[k]})
	}
	return logfmt(fields)
}

// Merge adjacent buckets only for the text chart. Machine formats expose
// the original time grid. All series use the same scale and retain zeros.
func (s *session) renderHistogram(w io.Writer, body io.Reader) error {
	b, err := io.ReadAll(io.LimitReader(body, maxLineBytes+1))
	if err != nil {
		return err
	}
	if len(b) > maxLineBytes {
		return errors.New("histogram exceeds 16 MiB, use a larger -step or a shorter time range")
	}
	var payload hitResponse
	if err := json.Unmarshal(b, &payload); err != nil || payload.Hits == nil {
		return errors.New("invalid hits response")
	}
	for _, series := range payload.Hits {
		if len(series.Timestamps) != len(series.Values) {
			return errors.New("mismatched histogram timestamps and counts")
		}
		for _, n := range series.Values {
			if n < 0 {
				return errors.New("invalid negative hit count")
			}
		}
	}
	if s.config.format == "json" || s.config.format == "pretty" {
		line, err := jsonLine(bytes.TrimSpace(b), s.config.format == "pretty")
		if err != nil {
			return err
		}
		_, err = w.Write(line)
		return err
	}
	if s.config.format == "csv" {
		out := csv.NewWriter(w)
		if err := out.Write([]string{"series", "timestamp", "hits"}); err != nil {
			return err
		}
		for _, series := range payload.Hits {
			label := series.label()
			for i, ts := range series.Timestamps {
				if err := out.Write([]string{label, ts, strconv.FormatInt(series.Values[i], 10)}); err != nil {
					return err
				}
			}
		}
		out.Flush()
		return out.Error()
	}
	if len(payload.Hits) == 0 {
		_, err = fmt.Fprintln(w, "No matching events.")
		return err
	}
	var peak int64
	span := 1
	for _, series := range payload.Hits {
		span = max(span, (len(series.Values)+s.config.buckets-1)/s.config.buckets)
	}
	for i := range payload.Hits {
		series := &payload.Hits[i]
		values, stamps := series.Values[:0], series.Timestamps[:0]
		for j := 0; j < len(series.Values); j += span {
			var sum int64
			for _, n := range series.Values[j:min(j+span, len(series.Values))] {
				if sum+n < sum {
					return errors.New("hit count overflow")
				}
				sum += n
			}
			peak = max(peak, sum)
			values = append(values, sum)
			stamps = append(stamps, series.Timestamps[j])
		}
		series.Values, series.Timestamps = values, stamps
	}
	width, _ := s.dimensions()
	digits := len(strconv.FormatInt(peak, 10))
	for i, series := range payload.Hits {
		label := series.label()
		if len(series.Fields) == 0 && s.config.group != "" {
			label = "Other series"
		}
		if i > 0 {
			if _, err := fmt.Fprintln(w); err != nil {
				return err
			}
		}
		interval := displayText(s.config.step, false)
		if span > 1 {
			interval = fmt.Sprintf("%d × %s", span, interval)
		}
		if _, err := fmt.Fprintf(w, "%s  ·  %d events  ·  %s per bar\n", label, series.Total, interval); err != nil {
			return err
		}
		for j, n := range series.Values {
			ts := displayText(series.Timestamps[j], false)
			space := min(80, max(1, width-utf8.RuneCountInString(ts)-digits-5))
			barWidth := 0
			if n > 0 {
				barWidth = max(1, int(float64(n)/float64(peak)*float64(space)+0.5))
			}
			if _, err := fmt.Fprintf(w, "%s  %*d  %s\n", ts, digits, n, strings.Repeat("█", barWidth)); err != nil {
				return err
			}
		}
	}
	return nil
}
