package collector

import (
	"compress/gzip"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/metrics"
)

func (o RelayOptions) Report(q *Queue, s *ingest.Server, extra []string, readers ...*Files) []byte {
	r := metrics.New(o.ExposeMetadata, extra)
	metrics.AppendProcess(r)
	q.appendMetrics(r, o.ShowURL)
	o.Pusher.Append(r)
	if o.HTTP != nil {
		o.HTTP.Append(r)
	}
	admission := s.Queue()
	r.Gauge("ovagent_insert_capacity", "Concurrent ingestion slots.", s.Capacity())
	r.Gauge("ovagent_insert_active", "Ingestion slots in use.", admission.Active)
	r.Gauge("ovagent_insert_waiting", "Requests waiting for an ingestion slot.", admission.Waiting)
	r.Counter("ovagent_insert_queued_total", "Requests queued for an ingestion slot.", admission.Queued)
	r.Counter("ovagent_insert_timeouts_total", "Requests timing out in the ingestion queue.", admission.Timeouts)
	for _, f := range readers {
		if reason := f.stats.paused.Load(); reason != nil {
			r.Gauge("ovagent_collector_paused", "Collection paused by a current input failure.", 1, "source", f.protocol, "reason", reason.code)
		} else {
			r.Gauge("ovagent_collector_paused", "Collection paused by a current input failure.", 0, "source", f.protocol, "reason", "none")
		}
		r.Gauge("ovagent_collector_files_open", "Open log files.", f.stats.Open.Load(), "source", f.protocol)
		for _, pair := range []struct {
			name, help string
			value      uint64
		}{
			{"rows_total", "Log lines read.", f.stats.Lines.Load()},
			{"rows_skipped_total", "Skipped log lines.", f.stats.Skipped.Load()},
			{"rows_quarantined_total", "Oversized log events committed to local quarantine.", f.stats.Quarantined.Load()},
			{"multiline_splits_total", "Multiline events split at a configured limit.", f.stats.Splits.Load()},
			{"rotations_total", "Observed file rotations.", f.stats.Rotations.Load()},
			{"truncations_total", "Observed file truncations.", f.stats.Truncations.Load()},
			{"failures_total", "Collection failures.", f.stats.Failures.Load()},
			{"watch_relists_total", "Kubernetes watch restarts.", f.stats.WatchRestarts.Load()},
			{"watch_failures_total", "Kubernetes watch failures.", f.stats.WatchFailures.Load()},
		} {
			r.Counter("ovagent_collector_"+pair.name, pair.help, pair.value, "source", f.protocol)
		}
	}
	byProtocol := s.Metrics()
	for _, protocol := range slices.Sorted(maps.Keys(byProtocol)) {
		m := byProtocol[protocol]
		r.Counter("ovagent_ingested_rows_total", "Accepted rows by input protocol.", m.Ingested, "protocol", protocol)
		r.Counter("ovagent_invalid_rows_total", "Invalid rows by input protocol.", m.Invalid, "protocol", protocol)
		r.Counter("ovagent_failed_rows_total", "Failed writes by input protocol.", m.Failures, "protocol", protocol)
	}
	return r.Bytes()
}

func (q *Queue) appendMetrics(r *metrics.Report, show bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	risk := 0
	if q.uncertain {
		risk = 1
	}
	schemaConflict := 0
	if q.labelConflict {
		schemaConflict = 1
	}
	r.Gauge("ovagent_mirror_label_conflict", "Verified relay refused an incompatible stream label on this spool.", schemaConflict)
	r.Gauge("ovagent_mirror_uncertain", "A previous delivery outcome prevents live verification on this spool.", risk)
	if q.hold != nil {
		r.Gauge("ovagent_mirror_hold_expires_timestamp_seconds", "Automatic end of the current delivery hold, or zero.", q.hold.expires.Unix())
		r.Gauge("ovagent_mirror_buffered_rows", "New rows queued since the current delivery hold began.", q.hold.buffered)
	} else {
		r.Gauge("ovagent_mirror_hold_expires_timestamp_seconds", "Automatic end of the current delivery hold, or zero.", 0)
		r.Gauge("ovagent_mirror_buffered_rows", "New rows queued since the current delivery hold began.", 0)
	}
	r.Gauge("ovagent_quarantine_rows", "Undelivered records awaiting offline recovery.", q.held.rows)
	r.Gauge("ovagent_quarantine_bytes", "Native bytes awaiting offline recovery.", q.held.bytes)
	r.Gauge("ovagent_quarantine_limit_bytes", "Maximum native bytes retained in quarantine.", q.held.limit)
	r.Counter("ovagent_queue_rejected_rows_total", "Rows rejected by a full forwarding queue or a verified mirror label conflict.", q.refused)
	for i, t := range q.targets {
		origin := "secret-url"
		if show {
			if u, err := url.Parse(t.cfg.URL); err == nil && u.User == nil {
				origin = u.Scheme + "://" + u.Host
			}
		}
		id := fmt.Sprintf("%d:%s", i+1, origin)
		r.Gauge("vlagent_remotewrite_pending_data_bytes", "Compressed bytes awaiting confirmation.", t.pendingBytes, "url", id)
		r.Gauge("vlagent_remotewrite_pending_packets", "Unacknowledged packets.", len(t.pending), "url", id)
		r.Counter("vlagent_remotewrite_packets_dropped_total", "Packets discarded by policy.", t.droppedPackets, "url", id)
		r.Counter("vlagent_remotewrite_rows_dropped_total", "Rows discarded by policy.", t.droppedRows, "url", id)
		r.Counter("vlagent_remotewrite_bytes_dropped_total", "Compressed queue bytes including headers discarded as whole packets by policy.", t.droppedBytes, "url", id)
		r.Counter("ovagent_remote_overflow_packets_total", "Optional packets discarded locally on overflow.", t.overflow.packets, "url", id)
		r.Counter("ovagent_remote_overflow_rows_total", "Optional rows discarded locally on overflow.", t.overflow.rows, "url", id)
		r.Counter("ovagent_remote_overflow_bytes_total", "Optional compressed queue bytes discarded locally on overflow.", t.overflow.bytes, "url", id)
		r.Counter("ovagent_remote_overflow_uncertain_packets_total", "Overflow packet subset with possible remote delivery.", t.uncertainDrops.packets, "url", id)
		r.Counter("ovagent_remote_overflow_uncertain_rows_total", "Overflow row subset with possible remote delivery.", t.uncertainDrops.rows, "url", id)
		r.Counter("ovagent_remote_overflow_uncertain_bytes_total", "Overflow byte subset with possible remote delivery.", t.uncertainDrops.bytes, "url", id)
		r.Counter("vlagent_remotewrite_rows_sent_total", "Rows confirmed by a receiver.", t.sentRows, "url", id)
		r.Counter("vlagent_remotewrite_bytes_sent_total", "Bytes confirmed by a receiver.", t.sentBytes, "url", id)
		r.Counter("vlagent_remotewrite_retries_total", "Delivery retries scheduled, including local failures.", t.retries, "url", id)
		t.delivery.appendMetrics(r, id)
		r.Gauge("vlagent_remotewrite_rate_limit", "Configured compressed bytes per second, zero if unlimited.", t.cfg.RateLimit, "url", id)
		r.Gauge("vlagent_remotewrite_queues", "Configured delivery workers.", q.queues, "url", id)
		r.Gauge("ovagent_remote_last_http_status", "Most recent receiver HTTP status.", t.status, "url", id)
		r.Gauge("ovagent_remote_capacity_bytes", "Maximum queue bytes, zero if only the packet limit applies.", t.cfg.MaxDiskBytes, "url", id)
		r.Gauge("ovagent_remote_inflight_packets", "Packets claimed by workers.", t.claimed, "url", id)
		if t.oauth != nil {
			r.Counter("ovagent_remote_oauth2_requests_total", "OAuth2 token requests.", t.oauth.requests.Load(), "url", id)
			r.Counter("ovagent_remote_oauth2_failures_total", "OAuth2 token request failures.", t.oauth.failures.Load(), "url", id)
		}
		if t.service != nil {
			r.Counter("ovagent_remote_srv_lookups_total", "DNS SRV service lookups.", t.service.lookups.Load(), "url", id)
			r.Counter("ovagent_remote_srv_failures_total", "Failed DNS SRV lookups.", t.service.failures.Load(), "url", id)
		}
	}
}

type measuredResponse struct {
	http.ResponseWriter
	status int
	size   uint64
}

func (w *measuredResponse) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *measuredResponse) WriteHeader(code int) {
	if code >= 200 && w.status == 0 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}
func (w *measuredResponse) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	n, err := w.ResponseWriter.Write(b)
	w.size += uint64(n)
	return n, err
}
func recordHTTP(stats *metrics.HTTP, next http.Handler) http.Handler {
	if stats == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &measuredResponse{ResponseWriter: w}
		next.ServeHTTP(rec, r)
		if rec.status == 0 {
			rec.status = http.StatusOK
		}
		stats.Record(r.Pattern, rec.status, rec.size, time.Since(start))
	})
}

func writeReport(w http.ResponseWriter, r *http.Request, data []byte, disabled bool) {
	if !disabled && r.Method != "HEAD" {
		w.Header().Add("Vary", "Accept-Encoding")
		if wantsGzip(r.Header.Values("Accept-Encoding")) {
			w.Header().Set("Content-Encoding", "gzip")
			z, _ := gzip.NewWriterLevel(w, gzip.BestSpeed)
			_, _ = z.Write(data)
			_ = z.Close()
			if rec, ok := w.(*measuredResponse); ok {
				rec.size = uint64(len(data))
			}
			return
		}
	}
	_, _ = w.Write(data)
}

func wantsGzip(values []string) bool {
	wildcard := false
	for _, line := range values {
		for pair := range strings.SplitSeq(line, ",") {
			name, params, _ := strings.Cut(pair, ";")
			name = strings.TrimSpace(name)
			if !strings.EqualFold(name, "gzip") && name != "*" {
				continue
			}
			ok := true
			for param := range strings.SplitSeq(params, ";") {
				k, v, found := strings.Cut(strings.TrimSpace(param), "=")
				if found && strings.EqualFold(k, "q") {
					quality, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
					ok = err == nil && quality > 0 && quality <= 1
				}
			}
			if name != "*" {
				return ok
			}
			wildcard = ok
		}
	}
	return wildcard
}
