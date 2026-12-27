package migrate

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

const replayValueLimit = 200000

var errReplayFormat = errors.New("invalid, ambiguous or oversized JSON result")
var errReplayCollision = errors.New("ambiguous duplicate JSON key in query row (possible resource/event field collision)")

// Decode both documents and NDJSON rows without float conversion, duplicate
// key overwrites, case folding, or silent replacement of malformed Unicode.
type replayDecoder struct {
	ctx  context.Context
	left int
}

func replayObject(ctx context.Context, b []byte) (map[string]any, error) {
	return (&replayDecoder{ctx, replayValueLimit}).object(b)
}

func (d *replayDecoder) object(b []byte) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	v, err := d.value(dec, 0)
	if err != nil {
		return nil, err
	}
	obj, ok := v.(map[string]any)
	if _, err := dec.Token(); !ok || err != io.EOF {
		return nil, errReplayFormat
	}
	return obj, nil
}

func (d *replayDecoder) valueToken(dec *json.Decoder, depth int) (json.Token, error) {
	if err := d.ctx.Err(); err != nil {
		return nil, err
	}
	d.left--
	if depth > 8 || d.left < 0 {
		return nil, errReplayFormat
	}
	t, err := dec.Token()
	if err != nil {
		return nil, errReplayFormat
	}
	if s, ok := t.(string); ok && strings.ContainsRune(s, utf8.RuneError) {
		return nil, errReplayFormat
	}
	return t, nil
}

func (d *replayDecoder) value(dec *json.Decoder, depth int) (any, error) {
	t, err := d.valueToken(dec, depth)
	if err != nil {
		return nil, err
	}
	switch t {
	case json.Delim('{'):
		obj := map[string]any{}
		for dec.More() {
			k, err := dec.Token()
			key, ok := k.(string)
			_, dup := obj[key]
			if err != nil || !ok || dup || strings.ContainsRune(key, utf8.RuneError) {
				return nil, errReplayFormat
			}
			obj[key], err = d.value(dec, depth+1)
			if err != nil {
				return nil, err
			}
		}
		if end, err := dec.Token(); err != nil || end != json.Delim('}') {
			return nil, errReplayFormat
		}
		return obj, nil
	case json.Delim('['):
		list := []any{}
		for dec.More() {
			elem, err := d.value(dec, depth+1)
			if err != nil {
				return nil, err
			}
			list = append(list, elem)
		}
		if end, err := dec.Token(); err != nil || end != json.Delim(']') {
			return nil, errReplayFormat
		}
		return list, nil
	default:
		return t, nil
	}
}

// Query rows are flat. Keep the first value only to diagnose a duplicate
// after validating the entire line. Never return such a row for comparison.
func (d *replayDecoder) queryRow(line []byte) (map[string]string, error) {
	dec := json.NewDecoder(bytes.NewReader(line))
	dec.UseNumber()
	t, err := d.valueToken(dec, 0)
	if err != nil {
		return nil, err
	}
	if t != json.Delim('{') {
		return nil, errReplayFormat
	}
	row := make(map[string]string)
	var duplicate string
	for dec.More() {
		k, err := dec.Token()
		key, ok := k.(string)
		if err != nil || !ok || key == "" || strings.ContainsRune(key, utf8.RuneError) {
			return nil, errReplayFormat
		}
		v, err := d.valueToken(dec, 1)
		if err != nil {
			return nil, err
		}
		value, ok := v.(string)
		if !ok {
			return nil, errReplayFormat
		}
		if first, exists := row[key]; exists {
			if duplicate != "" || first == value {
				return nil, errReplayFormat
			}
			duplicate = key
			continue
		}
		row[key] = value
	}
	if end, err := dec.Token(); err != nil || end != json.Delim('}') {
		return nil, errReplayFormat
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errReplayFormat
	}
	if duplicate == "" {
		return row, nil
	}
	if err := d.ctx.Err(); err != nil {
		return nil, err
	}
	if !replayLabelMatches(row["_stream"], duplicate, row[duplicate]) {
		return nil, errReplayFormat
	}
	return nil, errReplayCollision
}

func replayLabelMatches(stream, key, first string) bool {
	// Use native record bounds only for the hint. Ordinary query results
	// can contain arbitrary projected strings, including in _stream.
	if first == "" || len(stream) > maxRecordBytes {
		return false
	}
	labels, err := logdata.ParseStream(stream)
	if err != nil || labels[key] != first || len(labels) > 2000 {
		return false
	}
	// Stream escapes can decode to invalid bytes even in valid JSON.
	for k, v := range labels {
		switch k {
		case "_time", "_msg", "_stream", "_stream_id":
			return false
		}
		if len(k) > 128 || v == "" || strings.ContainsRune(k, utf8.RuneError) || strings.ContainsRune(v, utf8.RuneError) {
			return false
		}
	}
	return true
}

// JSON encoding sorts object keys, while preserving types and array order.
// Sort only whole rows or whole series, never the points within a series.
func (r replayRequest) results(ctx context.Context, body []byte) ([]string, error) {
	var rows []string
	add := func(obj any) error {
		if len(rows) >= replayResultLimit {
			return errReplayFormat
		}
		b, err := json.Marshal(obj)
		if err != nil {
			return errReplayFormat
		}
		rows = append(rows, string(b))
		return ctx.Err()
	}
	if r.api == "query" {
		d := replayDecoder{ctx, replayValueLimit}
		collision := false
		for n := 0; len(body) > 0; n++ {
			if n >= replayResultLimit {
				return nil, errReplayFormat
			}
			line, rest, found := bytes.Cut(body, []byte{'\n'})
			if !found {
				return nil, errors.New("unterminated query stream")
			}
			row, err := d.queryRow(line)
			if err == errReplayCollision {
				// A malformed or over-budget suffix takes precedence.
				collision = true
			} else if err != nil {
				return nil, err
			} else if !collision {
				if err := add(row); err != nil {
					return nil, err
				}
			}
			body = rest
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if collision {
			return nil, errReplayCollision
		}
	} else {
		root, err := replayObject(ctx, body)
		if err != nil {
			return nil, err
		}
		var list []any
		if r.api == "hits" {
			if len(root) != 1 {
				return nil, errReplayFormat
			}
			list, _ = root["hits"].([]any)
		} else {
			data, _ := root["data"].(map[string]any)
			kind := "vector"
			if r.api == "stats_query_range" {
				kind = "matrix"
			}
			if len(root) != 2 || root["status"] != "success" || len(data) != 2 || data["resultType"] != kind {
				return nil, errReplayFormat
			}
			list, _ = data["result"].([]any)
		}
		if list == nil {
			return nil, errReplayFormat
		}
		for _, item := range list {
			obj, _ := item.(map[string]any)
			if r.api == "hits" {
				if !validReplayHits(obj) {
					return nil, errReplayFormat
				}
			} else if !validReplayStats(obj, r.api == "stats_query_range") {
				return nil, errReplayFormat
			}
			if err := add(obj); err != nil {
				return nil, err
			}
		}
	}
	if !r.ordered {
		slices.Sort(rows)
	}
	return rows, ctx.Err()
}

func stringFields(obj map[string]any) bool {
	for k, v := range obj {
		if _, ok := v.(string); !ok || k == "" {
			return false
		}
	}
	return obj != nil
}

func validReplayHits(obj map[string]any) bool {
	fields, _ := obj["fields"].(map[string]any)
	ts, _ := obj["timestamps"].([]any)
	values, _ := obj["values"].([]any)
	total, _ := obj["total"].(json.Number)
	remaining, err := strconv.ParseUint(total.String(), 10, 64)
	if len(obj) != 4 || !stringFields(fields) || len(ts) == 0 || len(ts) != len(values) || err != nil {
		return false
	}
	for i, v := range values {
		raw, _ := ts[i].(string)
		t, ok := replayTime(raw)
		n, _ := v.(json.Number)
		count, err := strconv.ParseUint(n.String(), 10, 64)
		if !ok || err != nil || count > remaining {
			return false
		}
		remaining -= count
		ts[i] = t.Format(time.RFC3339Nano)
	}
	return remaining == 0
}

func validReplayStats(obj map[string]any, ranged bool) bool {
	metric, _ := obj["metric"].(map[string]any)
	if len(obj) != 2 || !stringFields(metric) || metric["__name__"] == nil || metric["__name__"] == "" {
		return false
	}
	points := []any{obj["value"]}
	if ranged {
		points, _ = obj["values"].([]any)
	}
	if len(points) == 0 {
		return false
	}
	for _, point := range points {
		pair, _ := point.([]any)
		if len(pair) != 2 {
			return false
		}
		stamp, _ := pair[0].(json.Number)
		value, _ := pair[1].(string)
		pair[0] = replayDecimal(stamp.String())
		switch value {
		case "NaN", "+Inf", "-Inf":
		default:
			pair[1] = replayDecimal(value)
		}
		if pair[0] == "" || pair[1] == "" {
			return false
		}
	}
	return true
}

// Compare decimal coefficients and powers of ten directly. No rounding
// timestamps or large integer samples and no exponent-sized allocations.
var replayNumber = regexp.MustCompile(`^([+-]?)([0-9]+)(?:\.([0-9]+))?(?:[eE]([+-]?[0-9]{1,3}))?$`)

func replayDecimal(raw string) string {
	if len(raw) > 128 {
		return ""
	}
	m := replayNumber.FindStringSubmatch(raw)
	if m == nil {
		return ""
	}
	digits := strings.TrimLeft(m[2]+m[3], "0")
	if digits == "" {
		return "0"
	}
	coef := strings.TrimRight(digits, "0")
	exp, _ := strconv.Atoi(m[4])
	exp += len(digits) - len(coef) - len(m[3])
	if m[1] == "-" {
		coef = "-" + coef
	}
	return coef + "e" + strconv.Itoa(exp)
}
