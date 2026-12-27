package ingest

import (
	"maps"
	"slices"
	"unicode/utf8"

	"github.com/louis-co/open-vlogs/internal/logdata"
	collector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
)

// otlpWriter is private to one export. Every committed batch owns its
// dictionary and scalar bytes.
type otlpWriter struct {
	rows                       logdata.OTLPPacker
	active                     bool
	selected                   map[string]string
	selectors                  []string
	remaining                  int
	stream, event, eventStream string
}

func (b *Batch) otlpWriter(req *collector.ExportLogsServiceRequest) *otlpWriter {
	o := b.Options
	if b.server.WritePacked == nil || b.server.RejectStreamConflict != nil || b.server.ReportOTLPCollision != nil || b.policy != nil || b.strictWrite != nil || o.Debug ||
		len(o.MsgFields)+len(o.ExtraFields)+len(o.IgnoreFields)+len(o.DecolorizeFields)+len(o.PreserveJSONKeys) != 0 ||
		len(o.StreamFields) > 32 || !utf8.ValidString(b.server.DefaultMsg) {
		return nil
	}
	for _, k := range o.StreamFields {
		if k == "_msg" || k == "_stream_id" || k == "_time" || k == "_stream" {
			return nil
		}
	}
	n := 0
	for _, group := range req.GetResourceLogs() {
		for _, scope := range group.GetScopeLogs() {
			n += len(scope.GetLogRecords())
		}
	}
	if n <= 1 {
		return nil
	}
	w := &otlpWriter{selectors: slices.Clone(o.StreamFields), remaining: n}
	slices.Sort(w.selectors)
	w.rows.MaxFields = min(b.server.MaxFields, 2000)
	if w.rows.MaxFields <= 0 {
		w.rows.MaxFields = 1000
	}
	w.rows.Clock = b.Clock
	w.rows.DefaultMsg = b.server.DefaultMsg
	if w.rows.DefaultMsg == "" {
		w.rows.DefaultMsg = missingMessage
	}
	b.packer = &w.rows
	return w
}

func (w *otlpWriter) startResource() {
	w.stream, w.event, w.eventStream = "", "", ""
}

func (w *otlpWriter) labels(resource map[string]string, keys []string, event string) string {
	const maxCachedLabels = 4096
	if w.selectors != nil {
		// Explicit selectors use visible fields. A log attribute may shadow
		// its resource value, so check all selected values before reuse.
		for _, k := range w.selectors {
			if resource[k] != w.rows.Get(k) {
				if w.selected == nil {
					w.selected = make(map[string]string, len(w.selectors))
				}
				for _, key := range w.selectors {
					w.selected[key] = w.rows.Get(key)
				}
				return logdata.Stream(w.selected, w.selectors)
			}
		}
		keys = w.selectors
	} else if event != "" {
		if event == w.event {
			return w.eventStream
		}
		labeled := maps.Clone(resource)
		labeled["event_name"] = event
		stream := logdata.Stream(labeled, append(keys, "event_name"))
		// Retain at most one bounded event label set for this resource.
		if len(stream) <= maxCachedLabels {
			w.event, w.eventStream = event, stream
		}
		return stream
	}
	if w.stream == "" {
		stream := logdata.Stream(resource, keys)
		if len(stream) <= maxCachedLabels {
			w.stream = stream
		}
		return stream
	}
	return w.stream
}

// otlpFields lets the same mapper write to the normalizer or the compact
// scope template. If the name budget is exhausted, continue on a map.
type otlpFields struct {
	message *otlpMessage
	row     map[string]string
	packed  *logdata.OTLPPacker
}

func (f *otlpFields) set(k, v string) {
	if f.packed != nil {
		if f.packed.Set(k, v) {
			return
		}
		f.materialize()
	}
	if f.message != nil {
		f.message.observe(k, v, f.row[k])
	}
	f.row[k] = v
}

func (f *otlpFields) get(k string) string {
	if f.packed != nil {
		return f.packed.Get(k)
	}
	return f.row[k]
}

func (f *otlpFields) materialize() map[string]string {
	if f.packed != nil {
		f.row = f.packed.Materialize()
		f.packed = nil
	}
	return f.row
}
