package ingest

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

func (s *Server) registerDatadog(mux *http.ServeMux) {
	handler := s.HTTP("datadog", s.datadogLogs)
	for _, base := range []string{"", "/insert/datadog"} {
		mux.HandleFunc(base+"/api/v2/logs", handler)
		mux.HandleFunc(base+"/api/v1/validate", func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet && r.Method != http.MethodHead {
				w.Header().Set("Allow", "GET, HEAD")
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			// An agent probes its configured destination. No credentials are
			// recorded here or sent to an external key validation service.
			w.Header().Set("Content-Type", "application/json")
			if r.Method != http.MethodHead {
				_, _ = io.WriteString(w, `{"valid":true}`)
			}
		})
	}
}

func (s *Server) datadogLogs(b *Batch, w http.ResponseWriter, r *http.Request) error {
	if r.Method != http.MethodPost && r.Method != http.MethodPut {
		w.Header().Set("Allow", "POST, PUT")
		w.WriteHeader(http.StatusMethodNotAllowed)
		return nil
	}
	if b.Options.IgnoreFields == nil {
		b.Options.IgnoreFields = s.DatadogOptions.IgnoreFields
	}
	fallback := b.Clock().UnixNano()
	if v := r.Header.Get("DD-Message-Timestamp"); v != "" {
		var err error
		fallback, err = datadogTime(v, fallback)
		if err != nil {
			return errors.New("invalid DD-Message-Timestamp, expected epoch milliseconds")
		}
	}
	src, err := jsonEnvelope(b, r.Body, s.DatadogMaxRequestSize)
	if err != nil {
		return err
	}
	src = bytes.TrimSpace(src)
	// Datadog Agent checks HTTP connectivity with {} before the first
	// log batch. Treat only that sentinel as a successful, empty request.
	if bytes.Equal(src, []byte("{}")) {
		src = []byte("[]")
	}
	if len(src) == 0 || src[0] != '[' || !json.Valid(src) {
		return errors.New("Datadog expects a JSON array of log objects")
	}
	// Process the validated array one item at a time. The Lambda extension
	// sends an object in the message field where ordinary agents send a string.
	dec := json.NewDecoder(bytes.NewReader(src))
	if _, err := dec.Token(); err != nil {
		return err
	}
	var raw json.RawMessage
	for i := 0; dec.More(); i++ {
		if err := dec.Decode(&raw); err != nil {
			return err
		}
		record, err := datadogRecord(raw, fallback)
		if err == nil {
			record.StreamFields = s.DatadogOptions.StreamFields
			err = b.Add(record)
		}
		if err != nil {
			if b.WriteError() == nil {
				b.Skip(err)
			}
			return fmt.Errorf("Datadog record %d: %w", i+1, err)
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_, _ = io.WriteString(w, "{}")
	return nil
}

// Both DD-Message-Timestamp and each payload timestamp are milliseconds.
// Reject overflows before converting to nanoseconds.
func datadogTime(v string, fallback int64) (int64, error) {
	ms, err := strconv.ParseInt(v, 10, 64)
	const scale = int64(time.Millisecond)
	if err != nil || ms > math.MaxInt64/scale || ms < math.MinInt64/scale {
		return 0, errors.New("expected epoch milliseconds")
	}
	if ms == 0 {
		return fallback, nil
	}
	return ms * scale, nil
}

func datadogRecord(raw []byte, fallback int64) (Record, error) {
	if len(raw) > 2<<20 {
		return Record{}, errors.New("Datadog log exceeds 2 MiB")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var obj map[string]any
	if err := dec.Decode(&obj); err != nil || obj == nil {
		return Record{}, errors.New("expected a log object")
	}
	fields := make(map[string]string, len(obj)+4)
	ts := fallback
	// The Lambda extension sends the original telemetry event time inside
	// message, while the regular agent uses a top-level timestamp.
	value, hasTimestamp := obj["timestamp"]
	if !hasTimestamp {
		if message, ok := obj["message"].(map[string]any); ok {
			value, hasTimestamp = message["timestamp"]
		}
	}
	if hasTimestamp {
		num, ok := value.(json.Number)
		if !ok {
			return Record{}, errors.New("timestamp must be an integer in milliseconds")
		}
		var err error
		ts, err = datadogTime(num.String(), fallback)
		if err != nil {
			return Record{}, err
		}
	}
	if value, ok := obj["ddtags"]; ok {
		tags, ok := value.(string)
		if !ok {
			return Record{}, errors.New("expected ddtags string")
		}
		for tag := range strings.SplitSeq(tags, ",") {
			key, val, hasValue := strings.Cut(tag, ":")
			if key == "" {
				continue
			}
			if !hasValue {
				val = "no_label_value"
			}
			if val != "" {
				fields[key] = val
				if len(fields) > 2000 {
					return Record{}, errors.New("too many Datadog tags")
				}
			}
		}
	}
	if value, ok := obj["message"]; ok {
		switch v := value.(type) {
		case string:
			fields["_msg"] = v
		case map[string]any:
			if msg, ok := v["message"].(string); ok {
				fields["_msg"] = msg
			}
			if status, ok := v["status"].(string); ok {
				fields["status"] = status
			}
			if lambda, ok := v["lambda"]; ok {
				labels, ok := lambda.(map[string]any)
				if !ok {
					return Record{}, errors.New("expected a Lambda metadata object")
				}
				for k, x := range labels {
					switch v := x.(type) {
					case string:
						fields[k] = v
					case json.Number:
						fields[k] = v.String()
					case bool:
						fields[k] = strconv.FormatBool(v)
					case nil:
						continue
					default:
						return Record{}, errors.New("Lambda metadata requires scalar values")
					}
				}
			}
		default:
			return Record{}, errors.New("expected a string or serverless message object")
		}
	}
	// Explicit agent fields take precedence over a same-named tag.
	for key, value := range obj {
		switch key {
		case "timestamp", "message", "ddtags":
			continue
		}
		v, ok := value.(string)
		if !ok {
			return Record{}, fmt.Errorf("expected a string for Datadog label %q", key)
		}
		fields[key] = v
	}
	return Record{Fields: fields, Timestamp: ts}, nil
}
