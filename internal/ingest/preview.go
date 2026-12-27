package ingest

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/admission"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

const maxPreviewBytes = 256 << 10

// PreviewHandler decodes a small, uncompressed sample without access to
// storage. Only the configured public schemas are available. A private
// decoder keeps insertion accounting, stream caches, and debug logging
// separate from the running receiver.
func (s *Server) PreviewHandler(bounds func() (int64, int64)) http.HandlerFunc {
	paths := map[string]string{
		"jsonline":      "/insert/jsonline",
		"elasticsearch": "/insert/elasticsearch/_bulk",
		"loki":          "/insert/loki/api/v1/push",
		"opentelemetry": "/insert/opentelemetry/v1/logs",
		"datadog":       "/insert/datadog/api/v2/logs",
		"splunk":        "/insert/splunk/services/collector/event",
		"journald":      "/insert/journald/upload",
		"native":        "/insert/native",
		"syslog":        "syslog",
	}
	var gate admission.Gate
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		path, ok := paths[r.PathValue("source")]
		if !ok {
			http.NotFound(w, r)
			return
		}
		if v := r.Header.Get("Content-Encoding"); v != "" && !strings.EqualFold(v, "identity") {
			http.Error(w, "preview expects uncompressed sample data", http.StatusUnsupportedMediaType)
			return
		}
		if r.URL.Query().Has("debug") || r.Header.Get("VL-Debug") != "" {
			http.Error(w, "debug logging unavailable in preview", http.StatusBadRequest)
			return
		}
		if err := gate.Enter(r.Context(), min(2, s.Capacity()), time.Second); err != nil {
			http.Error(w, "too many previews in progress", http.StatusTooManyRequests)
			return
		}
		defer gate.Leave()
		limit := min(s.RequestLimit(), int64(maxPreviewBytes))
		data, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
		if err != nil || int64(len(data)) > limit {
			http.Error(w, "cannot read sample or sample exceeds "+strconv.FormatInt(limit, 10)+" bytes", http.StatusRequestEntityTooLarge)
			return
		}
		id, err := logdata.TenantFromHeader(r.Header)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		out := previewResult{Tenant: id.String(), Rows: []map[string]string{}}
		var earliest, latest int64
		if bounds != nil {
			earliest, latest = bounds()
			out.TimeWindow = &previewWindow{Earliest: logdata.FormatTime(earliest), Latest: logdata.FormatTime(latest)}
		}
		budget := maxPreviewBytes
		decoder := s.previewDecoder(func(_ context.Context, t logdata.Tenant, rows []logdata.Row) error {
			out.Tenant = t.String()
			out.Parsed += len(rows)
			for _, row := range rows {
				if window := out.TimeWindow; window != nil {
					if row.Time < earliest {
						window.Expired++
					} else if row.Time > latest {
						window.Future++
					}
				}
				if len(out.Rows) >= 10 || budget <= 0 {
					continue
				}
				budget -= row.Size()
				if budget < 0 {
					continue
				}
				out.Rows = append(out.Rows, row.Fields)
			}
			return nil
		})
		decoder.ReportOTLPCollision = func(key string) {
			if len(out.Collisions) < 8 && !slices.Contains(out.Collisions, key) {
				out.Collisions = append(out.Collisions, key)
				out.ConsistentPrefix = decoder.OpenTelemetryConsistentPrefix
			}
		}
		if path == "syslog" {
			// Run the stream framer with default RFC3164 and RFC5424 settings.
			// No socket is opened and no listener-specific tenant is inherited.
			l := SyslogListener{server: decoder, ctx: r.Context(), cfg: SyslogConfig{Tenant: id, Network: "tcp", Timezone: time.UTC}}
			l.receive(bytes.NewReader(data), nil, bufio.NewReader(nil))
			out.Skipped = int(decoder.Metrics()["syslog"].Invalid)
		} else {
			mux := http.NewServeMux()
			decoder.RegisterJSON(mux)
			decoder.RegisterTelemetry(mux)
			decoder.RegisterJournal(mux)
			decoder.RegisterNative(mux)
			req := r.Clone(r.Context())
			req.URL.Path = path
			req.URL.RawPath = ""
			req.ContentLength = int64(len(data))
			req.RequestURI = req.URL.RequestURI()
			req.Body = io.NopCloser(bytes.NewReader(data))
			resp := response{header: make(http.Header)}
			mux.ServeHTTP(&resp, req)
			out.Skipped, _ = strconv.Atoi(resp.header.Get("X-Open-VLogs-Skipped"))
			if resp.status >= 400 {
				out.Error = strings.TrimSpace(string(resp.body.Bytes()[:min(1024, resp.body.Len())]))
				if out.Error == "" {
					out.Error = http.StatusText(resp.status)
				}
			}
		}
		if out.Parsed == 0 && out.Error == "" {
			out.Error = "sample contains no valid events"
		}
		w.Header().Set("Content-Type", "application/json")
		if out.Error != "" {
			w.WriteHeader(http.StatusBadRequest)
		}
		_ = json.NewEncoder(w).Encode(out)
	}
}

type previewResult struct {
	Collisions       []string            `json:"collisions,omitempty"`
	ConsistentPrefix bool                `json:"consistent_prefix,omitempty"`
	Tenant           string              `json:"tenant"`
	Parsed           int                 `json:"parsed"`
	Skipped          int                 `json:"skipped"`
	Rows             []map[string]string `json:"rows"`
	Error            string              `json:"error,omitempty"`
	TimeWindow       *previewWindow      `json:"time_window,omitempty"`
}

type previewWindow struct {
	Earliest string `json:"earliest"`
	Latest   string `json:"latest"`
	Expired  int    `json:"expired"`
	Future   int    `json:"future"`
}

// Copy only the immutable receive settings. The original gate and atomic
// counters must never be copied and the real sink must never be invoked.
func (s *Server) previewDecoder(capture Sink) *Server {
	return &Server{
		Write: capture, Now: s.Now, MaxLineBytes: s.MaxLineBytes, MaxFields: s.MaxFields,
		MaxRequestBytes: min(int64(maxPreviewBytes), s.RequestLimit()), DefaultMsg: s.DefaultMsg,
		Journal: s.Journal, ElasticVersion: s.ElasticVersion, NativeMaxRequestSize: s.NativeMaxRequestSize,
		DatadogOptions: s.DatadogOptions, DatadogMaxRequestSize: s.DatadogMaxRequestSize,
		SplunkTenant: s.SplunkTenant, SplunkOptions: s.SplunkOptions, SplunkMaxRequestSize: s.SplunkMaxRequestSize,
		LokiDisableMessageParsing: s.LokiDisableMessageParsing, LokiMessageFieldsPrefix: s.LokiMessageFieldsPrefix,
		LokiMaxRequestSize: s.LokiMaxRequestSize, OpenTelemetryConsistentPrefix: s.OpenTelemetryConsistentPrefix,
		OpenTelemetryMaxRequestSize: s.OpenTelemetryMaxRequestSize,
		InternStringDisableCache:    true,
	}
}
