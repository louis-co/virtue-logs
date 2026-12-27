package ingest

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strings"
)

// SplunkProbe responds to Docker's connection check. It requires exactly
// HTTP 200 before starting the container. The probe accepts no events.
func SplunkProbe(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodOptions {
		return false
	}
	switch strings.TrimPrefix(r.URL.Path, "/insert/splunk") {
	case "/services/collector", "/services/collector/event", "/services/collector/event/1.0":
		w.Header().Set("Allow", "POST, OPTIONS")
		w.WriteHeader(http.StatusOK)
		return true
	}
	return false
}

func (s *Server) registerSplunk(mux *http.ServeMux) {
	handler := s.HTTP("splunk", s.splunkHEC)
	for _, base := range []string{"/services/collector", "/insert/splunk/services/collector"} {
		for _, suffix := range []string{"", "/event", "/event/1.0", "/raw", "/raw/1.0"} {
			mux.HandleFunc(base+suffix, handler)
		}
		mux.HandleFunc(base+"/health", s.splunkHealth)
		mux.HandleFunc(base+"/health/1.0", s.splunkHealth)
		if s.SplunkACK != nil {
			mux.HandleFunc(base+"/ack", s.HTTP("splunk_ack", s.splunkPoll))
		}
	}
}

func (s *Server) splunkHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead && r.Method != http.MethodPost {
		w.Header().Set("Allow", "GET, HEAD, POST")
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	body := `{"text":"HEC is healthy","code":17}`
	if s.Write == nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		body = `{"text":"Server is busy","code":9}`
	}
	if r.Method != http.MethodHead {
		_, _ = io.WriteString(w, body)
	}
}

func (s *Server) splunkDefaults(b *Batch, r *http.Request) {
	if b.policy == nil && r.Header.Get("AccountID") == "" && r.Header.Get("ProjectID") == "" {
		b.Tenant = s.SplunkTenant
	}
	o, defaults := &b.Options, s.SplunkOptions
	if o.StreamFields == nil {
		o.StreamFields = defaults.StreamFields
		if o.StreamFields == nil {
			o.StreamFields = []string{"host", "source", "sourcetype"}
		}
	}
	if o.TimeFields == nil {
		o.TimeFields = defaults.TimeFields
		if o.TimeFields == nil {
			o.TimeFields = []string{"time"}
		}
	}
	if o.MsgFields == nil {
		o.MsgFields = defaults.MsgFields
		if o.MsgFields == nil {
			// Docker embeds parsed JSON under event.line and falls back to
			// a literal string on unstructured lines in the same batch.
			o.MsgFields = []string{"event", "event.log", "event.line", "event.message",
				"event.line._msg", "event.line.message", "event.line.msg", "event.line.log"}
		}
	}
	if o.IgnoreFields == nil {
		o.IgnoreFields = defaults.IgnoreFields
	}
	if o.PreserveJSONKeys == nil {
		o.PreserveJSONKeys = defaults.PreserveJSONKeys
	}
}

func (s *Server) splunkHEC(b *Batch, w http.ResponseWriter, r *http.Request) error {
	if SplunkProbe(w, r) {
		return nil
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		w.WriteHeader(http.StatusMethodNotAllowed)
		return nil
	}
	s.splunkDefaults(b, r)
	w.Header().Set("Content-Type", "application/json")
	raw := strings.HasSuffix(strings.TrimSuffix(r.URL.Path, "/1.0"), "/raw")
	ack := s.SplunkACK
	var id uint64
	var committed bool
	if ack != nil {
		w.Header().Set("Cache-Control", "no-store")
		owner, ok := b.ackOwner(w, r)
		if !ok {
			b.Skip(errors.New("invalid HEC receipt channel"))
			return nil
		}
		if b.Options.Debug {
			b.Skip(errors.New("debug mode cannot acknowledge writes"))
			hecError(w, 400, 6, "Invalid data format")
			return nil
		}
		id, ok = ack.reserve()
		if !ok {
			w.Header().Set("Retry-After", "1")
			hecError(w, 503, 9, "Server is busy")
			return nil
		}
		defer func() {
			if !committed {
				// The outer HTTP handler always flushes. A failed envelope
				// must not cause another write after releasing its slot.
				b.pending, b.bytes = nil, 0
			}
			ack.finish(id, owner, committed)
		}()
		b.strictWrite = ack.write
	} else if raw && r.Header.Get("X-Splunk-Request-Channel") == "" && r.URL.Query().Get("channel") == "" {
		b.Skip(errors.New("missing HEC data channel"))
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"text":"Data channel is missing","code":10}`)
		return nil
	}
	body, err := jsonEnvelope(b, r.Body, s.SplunkMaxRequestSize)
	if err != nil {
		return err
	}
	if raw {
		err = splunkRaw(b, r, body)
	} else {
		err = splunkEvents(b, body)
	}
	if err != nil {
		if b.WriteError() != nil {
			return b.WriteError()
		}
		b.Skip(err)
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"text":"Invalid data format","code":6}`)
		return nil
	}
	if ack != nil {
		if b.skipped != 0 || b.received == 0 && len(b.pending) == 0 {
			hecError(w, 400, 6, "Invalid data format")
			return nil
		}
		// Complete this request's last strict write before exposing a receipt.
		// HTTP's final flush is then empty or returns the same sticky error.
		if err := b.Flush(); err != nil {
			return err
		}
		committed = true
		_, _ = fmt.Fprintf(w, `{"text":"Success","code":0,"ackId":%d}`, id)
	} else {
		_, _ = io.WriteString(w, `{"text":"Success","code":0}`)
	}
	return nil
}

// HEC accepts adjacent JSON objects without requiring separators. Decoding
// lines would lose records from batches sent by Docker's Splunk driver.
func splunkEvents(b *Batch, body []byte) error {
	dec := json.NewDecoder(bytes.NewReader(body))
	var raw json.RawMessage
	for i := 1; ; i++ {
		err := dec.Decode(&raw)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("HEC event %d: %w", i, err)
		}
		if len(raw) > 2<<20 {
			return errors.New("HEC event exceeds 2 MiB")
		}
		fields, err := b.Fields(raw)
		if err != nil {
			return fmt.Errorf("HEC event %d: %w", i, err)
		}
		if err := b.Add(Record{Fields: fields}); err != nil {
			if b.WriteError() != nil {
				return b.WriteError()
			}
			// A bad timestamp in one valid object must not discard the rest.
			b.Skip(err)
		}
	}
}

// Raw HEC is an extension. It uses LF framing and request metadata rather
// than guessing event boundaries or implementing Splunk props.conf rules.
func splunkRaw(b *Batch, r *http.Request, body []byte) error {
	q := r.URL.Query()
	meta := make(map[string]string, 5)
	for _, key := range []string{"host", "index", "source", "sourcetype", "time"} {
		if v := q.Get(key); v != "" {
			meta[key] = v
		}
	}
	reader := newJSONLineReader(bytes.NewReader(body), b.LineLimit())
	for {
		line, err := reader.next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if len(line) == 0 {
			continue
		}
		fields := maps.Clone(meta)
		fields["_msg"] = string(line)
		if err := b.Add(Record{Fields: fields}); err != nil {
			return err
		}
	}
}
