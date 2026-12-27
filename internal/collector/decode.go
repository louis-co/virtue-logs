package collector

import (
	"bytes"
	"encoding/json"
	"maps"
	"math"
	"regexp"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

// A runtime frame is eligible for checkpointing only when no earlier CRI
// fragment is still pending on either stdout or stderr.
type frame struct {
	text, stream                string
	ts                          int64
	end                         int
	cri, partial, invalid, safe bool
	split                       bool // Group ended at the multiline limit before a continuation.
}

// encoding/json's struct matching folds case, so "Log" could overwrite a
// genuine "log". Only unambiguous, exact keys identify a runtime frame.
// Pod sources already have runtime framing and may carry extra metadata.
func dockerFrame(raw []byte, pod bool) (frame, bool) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	if first, err := dec.Token(); err != nil || first != json.Delim('{') {
		return frame{}, false
	}
	var message, stream, stamp string
	var attrs json.RawMessage
	seen := map[string]bool{}
	for dec.More() {
		key, err := dec.Token()
		name, ok := key.(string)
		if err != nil || !ok {
			return frame{}, false
		}
		switch name {
		case "log", "stream", "time", "attrs":
			if seen[name] {
				return frame{}, false
			}
			seen[name] = true
		default:
			if !pod {
				return frame{}, false
			}
		}
		switch name {
		case "log", "stream", "time":
			rawValue, err := dec.Token()
			value, ok := rawValue.(string)
			if err != nil || !ok {
				return frame{}, false
			}
			switch name {
			case "log":
				message = value
			case "stream":
				stream = value
			case "time":
				stamp = value
			}
		default:
			if dec.Decode(&attrs) != nil {
				return frame{}, false
			}
		}
	}
	if end, err := dec.Token(); err != nil || end != json.Delim('}') || len(bytes.TrimSpace(raw[dec.InputOffset():])) != 0 {
		return frame{}, false
	}
	if !seen["log"] || stream != "stdout" && stream != "stderr" {
		return frame{}, false
	}
	ts, err := time.Parse(time.RFC3339Nano, stamp)
	if err != nil {
		return frame{}, false
	}
	return frame{text: strings.TrimSuffix(message, "\n"), stream: stream, ts: ts.UnixNano()}, true
}

func runtimeFrame(raw []byte, strict bool) frame {
	line := string(bytes.TrimSuffix(raw, []byte{'\r'}))
	if len(line) > 0 && line[0] == '{' && strings.Contains(line, "\"stream\"") {
		if docker, ok := dockerFrame(raw, strict); ok {
			return docker
		}
	}
	if cri, ok := criFrame(line); ok {
		return cri
	}
	return frame{text: line, invalid: strict || line == ""}
}

func criFrame(line string) (frame, bool) {
	if len(line) > 20 && line[4] == '-' {
		stamp, tail, _ := strings.Cut(line, " ")
		stream, tail, _ := strings.Cut(tail, " ")
		flag, msg, ok := strings.Cut(tail, " ")
		if ok && (flag == "P" || flag == "F") && (stream == "stdout" || stream == "stderr") {
			if ts, err := time.Parse(time.RFC3339Nano, stamp); err == nil {
				return frame{text: msg, stream: stream, ts: ts.UnixNano(), cri: true, partial: flag == "P"}, true
			}
		}
	}
	return frame{}, false
}

type decodeOptions struct {
	maxLine, maxLines, maxBytes int
	start                       *regexp.Regexp
	pod                         bool
}

type partialFrame struct {
	first frame
	buf   strings.Builder
}

// decode reads a bounded window containing newline-terminated physical lines.
// The uncommitted suffix is re-read on the next pass. No partial parser state
// needs a separate checkpoint and an outage cannot strand a half-written event.
func (d decodeOptions) decode(data []byte, force, more, skipLong bool) (events []frame, consumed int, discarding bool) {
	const maxRecords = 512
	var records []frame
	pending := map[string]*partialFrame{}
	pos := 0
	for pos < len(data) {
		end := bytes.IndexByte(data[pos:], '\n')
		if end < 0 {
			if !skipLong && len(data)-pos <= d.maxLine {
				break
			}
			end = len(data)
			discarding = true
		} else {
			end += pos
		}
		raw := data[pos:end]
		pos = min(end+1, len(data))
		if skipLong {
			skipLong = false
			consumed = pos
			continue
		}
		var line frame
		if len(raw) > d.maxLine {
			// Keep only the CRI header. An oversized P invalidates its
			// record until F, and an oversized F still closes that stream.
			const maxHeader = len(time.RFC3339Nano + " stdout P ")
			line, _ = criFrame(string(raw[:min(len(raw), maxHeader)]))
			line.text = ""
			line.invalid = true
		} else {
			line = runtimeFrame(raw, d.pod)
		}
		line.end = pos
		if line.partial {
			part := pending[line.stream]
			if part == nil {
				part = &partialFrame{first: line}
				pending[line.stream] = part
			}
			if line.invalid || part.buf.Len()+len(line.text) > d.maxLine {
				part.first.invalid = true
			}
			if !part.first.invalid {
				part.buf.WriteString(line.text)
			}
			continue
		}
		// A Docker envelope can have the same stream but is not a CRI F.
		if part := pending[line.stream]; line.cri && part != nil {
			delete(pending, line.stream)
			if line.invalid || part.first.invalid || part.buf.Len()+len(line.text) > d.maxLine {
				line.invalid = true
			} else {
				part.buf.WriteString(line.text)
				line.text = part.buf.String()
				line.ts = part.first.ts
			}
		}
		line.safe = len(pending) == 0
		records = append(records, line)
		if len(records) >= maxRecords {
			break
		}
	}
	// A continuation can move an otherwise safe group end past a pending
	// CRI fragment. Decide whether the window can advance only after grouping.
	atLimit := more || len(records) >= maxRecords
	if d.start != nil {
		records = d.multiline(records, force, atLimit)
	}
	if len(pending) != 0 && (force || atLimit && !hasBoundary(records)) {
		// An unfinished CRI record cannot grow forever. Count it as invalid
		// at the timeout or window bound, preserving other completed records.
		for range pending {
			records = append(records, frame{invalid: true, end: pos, safe: true})
		}
	}
	for len(records) > 0 && !records[len(records)-1].safe {
		records = records[:len(records)-1]
	}
	if len(records) > 0 {
		consumed = records[len(records)-1].end
	}
	if consumed != len(data) {
		discarding = false
	}
	return records, consumed, discarding
}

func hasBoundary(records []frame) bool {
	for _, r := range records {
		if r.safe {
			return true
		}
	}
	return false
}

func (d decodeOptions) multiline(lines []frame, force, atLimit bool) []frame {
	var out []frame
	var start frame
	var b strings.Builder
	count := 0
	flush := func() {
		if count == 0 {
			return
		}
		start.text = b.String()
		out = append(out, start)
		b.Reset()
		count = 0
	}
	for _, line := range lines {
		if line.invalid || len(line.text) > d.maxBytes {
			flush()
			line.invalid = true
			out = append(out, line)
			continue
		}
		if count > 0 {
			if start.stream != line.stream || d.start.MatchString(line.text) {
				flush()
			} else if count >= d.maxLines || b.Len()+len(line.text)+1 > d.maxBytes {
				start.split = true
				flush()
			}
		}
		if count == 0 {
			start = line
		} else {
			b.WriteByte('\n')
		}
		b.WriteString(line.text)
		count++
		start.end, start.safe = line.end, line.safe
	}
	// At a hard limit we cannot wait for another start line if this group
	// is the only possible checkpoint. Otherwise leave the tail for replay.
	if force || count >= d.maxLines || b.Len() >= d.maxBytes || atLimit && !hasBoundary(out) {
		flush()
	}
	return out
}

func (f frame) record(cp *checkpoint, opts ingest.Options, metadata map[string]string, now time.Time) ingest.Record {
	var fields map[string]string
	if strings.HasPrefix(strings.TrimSpace(f.text), "{") {
		fields, _ = logdata.FlattenJSON([]byte(f.text), opts.PreserveJSONKeys)
	}
	if fields == nil {
		fields = map[string]string{"_msg": f.text}
	}
	maps.Copy(fields, metadata)
	if f.stream != "" {
		fields["output_stream"] = f.stream
	}
	ts := f.ts
	if ts == 0 {
		ts = now.UnixNano()
	}
	keys := opts.TimeFields
	for i := 0; i <= len(keys); i++ {
		k := "_time"
		if i < len(keys) {
			k = keys[i]
		}
		if value := fields[k]; value != "" && !logdata.Matches(opts.IgnoreFields, k) {
			if parsed, err := logdata.ParseTime(value, now); err == nil {
				ts = parsed
				delete(fields, k)
				break
			}
		}
	}
	delete(fields, "_time")
	if ts == cp.LastInput && cp.LastOutput < math.MaxInt64 {
		cp.LastOutput++
	} else {
		cp.LastOutput = ts
	}
	cp.LastInput = ts
	return ingest.Record{Timestamp: cp.LastOutput, Fields: fields}
}
