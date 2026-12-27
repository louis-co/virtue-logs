package ingest

import (
	"bytes"
	"encoding/json"
	"fmt"

	collector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	logs "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/protobuf/encoding/protowire"
)

// The generated types preserve repeated attributes, but separate the body
// from them. Remember only records that depart from body-first order.
type otlpOrder struct {
	selecting  bool
	beforeBody map[*logs.LogRecord]int
}

func (o *otlpOrder) needed(r *logs.LogRecord) bool {
	if r.Body == nil || len(r.Attributes) == 0 {
		return false
	}
	if r.Body.GetKvlistValue() != nil {
		return true
	}
	// A scalar maps to _msg by default, or body with a selector.
	// An explicit _msg can also compete with a selected body.
	for _, a := range r.Attributes {
		if a.Key == "_msg" || o.selecting && a.Key == "body" {
			return true
		}
	}
	return false
}

func (o *otlpOrder) remember(r *logs.LogRecord, n int) {
	if n == 0 {
		return
	}
	if o.beforeBody == nil {
		o.beforeBody = make(map[*logs.LogRecord]int)
	}
	o.beforeBody[r] = n
}

// Walk only the length-delimited envelopes of an already validated export.
// Skip unknown and wrong-wire-type fields just like the generated decoder.
// A zero field number signals exhaustion.
type otlpWire []byte

func (w *otlpWire) nextBytes(want protowire.Number) (protowire.Number, otlpWire) {
	for len(*w) > 0 {
		num, typ, n := protowire.ConsumeTag(*w)
		if n < 0 {
			break
		}
		*w = (*w)[n:]
		if typ == protowire.BytesType && (want == 0 || num == want) {
			value, size := protowire.ConsumeBytes(*w)
			if size < 0 {
				break
			}
			*w = (*w)[size:]
			return num, value
		}
		size := protowire.ConsumeFieldValue(num, typ, *w)
		if size < 0 {
			break
		}
		*w = (*w)[size:]
	}
	return 0, nil
}

func (o *otlpOrder) protobuf(data otlpWire, req *collector.ExportLogsServiceRequest) error {
	for _, group := range req.ResourceLogs {
		_, resource := data.nextBytes(1)
		for _, scope := range group.ScopeLogs {
			_, records := resource.nextBytes(2)
			for _, r := range scope.LogRecords {
				_, record := records.nextBytes(2)
				if !o.needed(r) {
					continue
				}
				n := 0
				for {
					num, _ := record.nextBytes(0)
					if num == 5 {
						o.remember(r, n)
						break
					}
					if num == 6 {
						n++
					}
					if num == 0 || n > len(r.Attributes) {
						return fmt.Errorf("invalid OTLP record order")
					}
				}
			}
		}
	}
	return nil
}

// JSON has one attributes array. Look only at top-level property names,
// including escaped names, not strings or keys inside AnyValue objects.
func (o *otlpOrder) jsonRecord(raw []byte, r *logs.LogRecord) error {
	if !o.needed(r) {
		return nil
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	if _, err := d.Token(); err != nil {
		return err
	}
	var skip json.RawMessage
	for d.More() {
		key, err := d.Token()
		if err != nil {
			return err
		}
		switch key {
		case "attributes":
			o.remember(r, len(r.Attributes))
			return nil
		case "body":
			return nil
		}
		if err := d.Decode(&skip); err != nil {
			return err
		}
	}
	return nil
}
