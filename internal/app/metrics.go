package app

import (
	"maps"
	"net/http"
	"runtime"
	rmetrics "runtime/metrics"
	"slices"
	"strconv"
	"time"

	"github.com/louis-co/open-vlogs/internal/admission"
	"github.com/louis-co/open-vlogs/internal/metrics"
	"github.com/louis-co/open-vlogs/internal/store"
)

func (a *App) metrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", metrics.ContentType)
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(a.collect(nil))
}

func (a *App) collect(extra []string) []byte {
	r := metrics.New(a.cfg.Metrics.ExposeMetadata, extra)
	r.Gauge("open_vlogs_build_info", "Open VLogs build identity.", 1, "version", Version)
	r.Gauge("process_start_time_seconds", "Server start time in Unix seconds.", a.start.Unix())
	metrics.AppendProcess(r)
	r.Gauge("go_goroutines", "Current number of Go goroutines.", runtime.NumGoroutine())
	r.Gauge("go_gomaxprocs", "Logical processors available to the Go scheduler.", runtime.GOMAXPROCS(0))
	samples := []rmetrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}, {Name: "/gc/cycles/total:gc-cycles"}}
	rmetrics.Read(samples)
	r.Gauge("go_memstats_heap_alloc_bytes", "Heap bytes allocated to Go objects.", samples[0].Value.Uint64())
	r.Counter("open_vlogs_go_gc_cycles_total", "Completed Go garbage collection cycles.", samples[1].Value.Uint64())
	if a.cfg.Access != nil {
		if st := a.cfg.Access.status(); st.Generation > 0 {
			r.Gauge("open_vlogs_access_generation", "Effective access policy generation.", st.Generation)
			r.Gauge("open_vlogs_access_identities", "Identities in the active policy.", st.Identities)
			r.Gauge("open_vlogs_access_loaded_timestamp_seconds", "Time the active policy took effect.", st.LoadedAt.Unix())
			r.Counter("open_vlogs_access_reloads_total", "Access policy reload attempts.", st.Reloads)
			r.Counter("open_vlogs_access_reload_errors_total", "Failed access policy reload attempts.", st.Failures)
			success := 0
			if st.LastSuccess {
				success = 1
			}
			r.Gauge("open_vlogs_access_reload_successful", "Whether the last access policy load succeeded.", success)
		}
	}
	a.httpStats.Append(r)
	a.push.Append(r)
	a.ingestMetrics(r)
	a.searchMetrics(r)
	if db := a.cfg.DB; db != nil {
		storageMetrics(r, db)
	}
	if a.cfg.Cluster != nil {
		for i, node := range a.cfg.Cluster.Nodes() {
			id := strconv.Itoa(i)
			r.Counter("open_vlogs_node_requests_total", "Internal HTTP requests per storage node.", node.Requests, "node", id)
			r.Counter("open_vlogs_node_failures_total", "Failed internal requests per storage node.", node.Failures, "node", id)
			r.Counter("open_vlogs_node_events_inserted_total", "Events written per storage node.", node.Inserted, "node", id)
			r.Counter("open_vlogs_node_events_rerouted_total", "Events rerouted per storage node.", node.Rerouted, "node", id)
			r.Counter("open_vlogs_node_events_read_total", "Raw events received from each storage node.", node.Read, "node", id)
			r.Counter("open_vlogs_node_reduced_scans_total", "Completed distributed aggregation scans per storage node.", node.ReducedScans, "node", id)
			r.Counter("open_vlogs_node_reduced_groups_total", "Intermediate groups received in completed distributed aggregation scans.", node.ReducedGroups, "node", id)
			r.Counter("open_vlogs_node_reduced_rows_total", "Matched events represented by completed distributed aggregation scans.", node.ReducedRows, "node", id)
			r.Gauge("open_vlogs_node_active_requests", "Current requests per storage node.", node.Active, "node", id)
			r.Gauge("open_vlogs_node_insert_slots_used", "Write and flush slots in use per storage node.", node.ActiveInserts, "node", id)
			r.Gauge("open_vlogs_node_insert_slots_limit", "Write and flush slot limit per storage node.", node.InsertLimit, "node", id)
			r.Gauge("open_vlogs_node_state", "Last observed storage node state.", 1, "node", id, "state", node.State)
		}
	}
	if a.rules != nil {
		snapshot := a.rules.Snapshot()
		total, failed, firing, pending := 0, 0, 0, 0
		for _, g := range snapshot.Groups {
			for _, rule := range g.Rules {
				total++
				if rule.LastError != "" {
					failed++
				}
				for _, alert := range rule.Alerts {
					switch alert.State {
					case "pending":
						pending++
					case "firing":
						firing++
					}
				}
			}
		}
		r.Gauge("open_vlogs_rules", "Loaded rules.", total)
		r.Gauge("open_vlogs_rules_failed", "Rules with an evaluation error.", failed)
		r.Gauge("open_vlogs_alerts", "Current alerts by state.", firing, "state", "firing")
		r.Gauge("open_vlogs_alerts", "Current alerts by state.", pending, "state", "pending")
	}
	return r.Bytes()
}

func admissionMetrics(r *metrics.Report, op, prefix string, capacity int, s admission.Stats) {
	r.Gauge(prefix+"_capacity", "Configured concurrency limit.", capacity)
	r.Gauge(prefix+"_current", "Occupied concurrency slots.", s.Active)
	r.Counter(prefix+"_limit_reached_total", "Requests which had to wait for a slot.", s.Queued)
	r.Counter(prefix+"_limit_timeout_total", "Requests rejected after a queue timeout.", s.Timeouts)
	r.Gauge("open_vlogs_waiting_requests", "Requests currently waiting for a slot.", s.Waiting, "operation", op)
	r.Counter("open_vlogs_queue_wait_seconds_total", "Time spent waiting for a slot.", s.QueueTime.Seconds(), "operation", op)
}

func (a *App) ingestMetrics(r *metrics.Report) {
	s := a.cfg.Ingest
	admissionMetrics(r, "insert", "vm_concurrent_insert", s.Capacity(), s.Queue())
	active, capacity := s.SmallCommits()
	r.Gauge("open_vlogs_small_commit_active", "Small inserts holding a separate commit slot.", active)
	r.Gauge("open_vlogs_small_commit_capacity", "Separate slots for small local inserts awaiting commit.", capacity)
	m, excess := s.MetricsByReason()
	r.Counter("vl_rows_dropped_total", "Rows skipped by reason.", excess, "reason", "too_many_fields")
	for _, name := range slices.Sorted(maps.Keys(m)) {
		c := m[name]
		r.Counter("vl_rows_ingested_total", "Rows accepted by the protocol, including debug rows.", c.Ingested+c.Debug, "type", name)
		r.Counter("vl_bytes_ingested_total", "Estimated normalized input bytes, including debug rows.", c.Bytes+c.DebugBytes, "type", name)
		for _, entry := range []struct {
			reason string
			count  uint64
		}{{"invalid", c.Invalid}, {"debug", c.Debug}, {"write_error", c.Failures}} {
			r.Counter("vl_rows_dropped_total", "Rows skipped by reason.", entry.count, "reason", entry.reason, "type", name)
		}
		n, elapsed := s.FlushStats(name)
		r.Summary("vl_insert_flush_duration_seconds", "Seconds spent writing batches to the configured sink.", n, elapsed.Seconds(), "type", name)
	}
	packets, failed, large := s.TransportStats()
	r.Counter("vl_too_long_lines_skipped_total", "Oversized JSON Lines and syslog records skipped.", large)
	r.Counter("vl_udp_requests_total", "Received syslog datagrams.", packets, "type", "syslog")
	r.Counter("vl_udp_errors_total", "Failed syslog datagrams and socket errors.", failed, "type", "syslog")
}

func (a *App) searchMetrics(r *metrics.Report) {
	s := a.cfg.Search
	t := &s.Totals
	admissionMetrics(r, "select", "vl_concurrent_select", s.Capacity(), s.Queue())
	r.Counter("vl_select_requests_total", "Requests received at query endpoints.", s.Requests.Load())
	r.Counter("vl_select_errors_total", "Query requests that failed.", s.Failed.Load())
	r.Gauge("vl_select_active_queries", "Running query requests.", s.Active.Load())
	r.Gauge("vl_live_tailing_requests", "Active live-tail requests.", t.Tails.Load())
	r.Counter("vl_slow_queries_total", "Requests over the configured slow-query threshold.", t.Slow.Load())
	pool := s.MemoryPool()
	r.Counter("vl_query_memory_limit_reached_total", "Reservations denied by the shared query memory limit.", pool.Rejected())
	r.Gauge("vl_query_memory_limit_bytes", "Shared limit on retained state across running queries.", pool.Limit())
	r.Gauge("vl_query_memory_usage_bytes", "Bytes reserved by running queries.", pool.Used())
	r.Counter("open_vlogs_select_memory_rejections_total", "Requests rejected for exceeding any query memory budget, including the sample workspace.", t.MemoryRejected.Load()+a.sampleSearch.Totals.MemoryRejected.Load())
	limit := s.MaxMemory
	if limit <= 0 {
		limit = 256 << 20
	}
	r.Gauge("open_vlogs_query_stage_memory_limit_bytes", "Configured memory limit per blocking query stage.", limit)
	r.Counter("open_vlogs_select_timeouts_total", "Select requests that timed out.", t.TimedOut.Load())
	r.Counter("open_vlogs_select_partial_total", "Requests with partial storage results.", t.Partial.Load())
	r.Counter("open_vlogs_select_skipped_blocks_total", "Blocks skipped by storage pruning.", t.BlocksSkipped.Load())
	r.Counter("open_vlogs_select_duration_seconds_total", "Wall-clock seconds spent handling query requests.", float64(t.ElapsedNanos.Load())/1e9)
	r.Histogram("vl_storage_per_query_found_rows", "Result rows per executed query.", &t.Found)
	r.Histogram("vl_storage_per_query_processed_rows", "Rows scanned per executed query.", &t.Read)
	r.Histogram("vl_storage_per_query_processed_blocks", "Blocks read per executed query.", &t.Blocks)
	r.Histogram("vl_storage_per_query_read_values", "Column values visited per executed query.", &t.Values)
	r.Histogram("vl_storage_per_query_total_read_bytes", "Column bytes read from files per query.", &t.Bytes)
	r.Histogram("vl_storage_per_query_timestamps_read_bytes", "Encoded timestamp bytes read per query.", &t.TimestampBytes)
	r.Histogram("vl_storage_per_query_uncompressed_values_processed_bytes", "Uncompressed encoded column bytes processed per query.", &t.Decoded)
}

func storageMetrics(r *metrics.Report, db *store.DB) {
	s := db.Status()
	r.Gauge("vl_storage_rows", "Rows in active storage including pending batches.", s.Rows)
	r.Gauge("vl_storage_size_bytes", "Active part and write log bytes.", s.Bytes)
	r.Gauge("vl_storage_parts", "Immutable parts in active storage.", s.Parts)
	r.Gauge("vl_storage_blocks", "Immutable blocks in active storage.", s.Blocks)
	r.Gauge("vl_storage_partitions", "Active UTC partitions.", len(s.Partitions))
	r.Gauge("vl_partitions", "Active UTC partitions.", len(s.Partitions))
	r.Gauge("vl_storage_pending_rows", "Rows awaiting a part checkpoint.", s.Pending)
	r.Gauge("vl_pending_rows", "Rows awaiting a part checkpoint.", s.Pending, "type", "storage")
	r.Gauge("vl_storage_free_disk_space_bytes", "Available disk bytes.", s.FreeBytes)
	r.Gauge("vl_free_disk_space_bytes", "Available disk bytes.", s.FreeBytes)
	r.Gauge("vl_total_disk_space_bytes", "Filesystem capacity in bytes.", s.DiskBytes)
	r.Counter("vl_storage_failed_flushes_total", "Background flush failures.", s.FailedFlushes)
	r.Gauge("vl_storage_live_tails", "Active storage subscribers.", s.Subscribers)
	r.Counter("vl_rows_dropped_total", "Rows skipped by reason.", s.Expired, "reason", "too_small_timestamp")
	r.Counter("vl_rows_dropped_total", "Rows skipped by reason.", s.Future, "reason", "too_big_timestamp")
	readOnly := 0
	if s.ReadOnly {
		readOnly = 1
	}
	r.Gauge("vl_storage_is_read_only", "One when free space prevents local writes.", readOnly)
	if s.Rows > 0 {
		r.Gauge("vl_storage_log_min_timestamp_seconds", "Oldest event in active storage.", float64(s.FirstTime)/1e9)
		r.Gauge("vl_storage_log_max_timestamp_seconds", "Newest event in active storage.", float64(s.LastTime)/1e9)
	}
	if n, err := db.SnapshotCount(); err == nil {
		r.Gauge("vl_snapshots", "Published local snapshots.", n)
	}
	r.Gauge("vl_compressed_data_size_bytes", "Immutable part bytes including indexes.", s.PartBytes, "type", "storage")
	if s.UnknownBytesRows == 0 {
		r.Gauge("vl_uncompressed_data_size_bytes", "Normalized source bytes in immutable parts.", s.RawBytes, "type", "storage")
	}
	r.Gauge("open_vlogs_unknown_size_rows", "Legacy rows whose original normalized size was not recorded.", s.UnknownBytesRows)
	buffered := 0
	if s.Buffered {
		buffered = 1
	}
	r.Gauge("open_vlogs_storage_buffered_writes", "One if recent local writes can be lost on crash before a flush.", buffered)
	r.Gauge("open_vlogs_wal_bytes", "Current write log size, including retained sealed prefixes.", s.WALBytes)
	r.Gauge("open_vlogs_pending_bytes", "Normalized bytes awaiting a part checkpoint.", s.PendingBytes)
	r.Gauge("open_vlogs_compressed_buffer_bytes", "Accounted memory for compressed batches awaiting a checkpoint.", s.StagedBytes)
	r.Counter("open_vlogs_wal_syncs_total", "Successful durable sync groups.", s.WALSyncs)
	r.Counter("open_vlogs_wal_transactions_total", "Transactions committed by durable syncs.", s.WALTransactions)
	r.Gauge("vl_active_force_merges", "Manual compaction operations in progress.", s.ActiveForceMerges)
	r.Gauge("vl_active_merges", "Part rewrites in progress.", s.ActiveMerges, "type", "storage")
	r.Counter("vl_merges_total", "Completed part rewrites including deletion.", s.Merges, "type", "storage")
	r.Counter("vl_rows_merged_total", "Rows read by completed part rewrites.", s.MergedRows, "type", "storage")
	r.Summary("vl_merge_duration_seconds", "Duration of completed rewrites.", s.Merges, time.Duration(s.MergeNanos).Seconds(), "type", "storage")
	r.Summary("vl_merge_bytes", "Input bytes for completed rewrites.", s.Merges, s.MergedBytes, "type", "storage")
	c := db.CacheStats()
	r.Gauge("vm_cache_entries", "Number of cached objects.", c.Entries, "type", "storage/columns")
	r.Gauge("vm_cache_size_bytes", "Estimated decoded cache footprint.", c.Bytes, "type", "storage/columns")
	r.Gauge("vm_cache_size_max_bytes", "Configured decoded cache budget.", c.Capacity, "type", "storage/columns")
	r.Counter("vm_cache_requests_total", "Cache lookups.", c.Hits+c.Misses, "type", "storage/columns")
	r.Counter("vm_cache_misses_total", "Cache lookups which required decoding.", c.Misses, "type", "storage/columns")
	r.Counter("open_vlogs_cache_evictions_total", "Decoded columns evicted for space.", c.Evictions)
}
