# Monitor an Open VLogs node

Every server exposes Prometheus text on `GET /metrics`. Scrape each process separately. When [access policy](operations.md#authentication-and-isolation) is configured, only administrators or the dedicated metrics key may scrape. Use `-metrics.exposeMetadata` to add a single `HELP` and `TYPE` pair per family. Metrics work behind `-http.pathPrefix`.

```sh
curl -fsS http://127.0.0.1:9428/metrics
```

Application counters cover the life of the process. Operating-system counters can span several processes. Storage gauges include all tenants on that node. A router has no local data gauges. The sample workspace does not contribute to live ingestion, storage or LogsQL counters. Its HTTP requests use a separate `/sample` label. The HTTP counters group by registered paths. A wildcard covers unmatched, blocked and redirected requests. No event, query text, credentials, user-supplied index, receiver URL or absolute file path becomes a label.

The [monitoring guide](integrations/monitoring.md) shows how to provision a 27-panel Grafana dashboard and validate 15 Prometheus health rules against storage nodes and routers.

## Read the signals

The [ingestion metrics guide](ingestion-metrics.md) covers the timestamp and field-limit reasons and how to count malformed JSON Lines. For request failure rates use `open_vlogs_http_status_errors_total` with `vl_http_requests_total`. A partially successful batch can increment `vl_http_errors_total` more than once.

| Question | Signals and interpretation |
| --- | --- |
| Are inserts making progress? | `vl_rows_ingested_total` and `vl_bytes_ingested_total` count protocol-accepted rows and estimated normalized bytes by `type`. They include debug rows. Check `vl_rows_dropped_total` for debug, invalid input, write failures, retention, future timestamps and excess fields. Local persistence can be checked independently with `vl_storage_rows` and `open_vlogs_wal_transactions_total`. |
| Are requests queued? | Inspect `vm_concurrent_insert_current`, `vl_concurrent_select_current`, their `_capacity` and `_limit_timeout_total` siblings and `open_vlogs_waiting_requests`. `open_vlogs_queue_wait_seconds_total` accumulates wait time by operation. |
| What does a query cost? | `vl_storage_per_query_processed_rows`, `_found_rows`, `_processed_blocks`, `_read_values` and `_total_read_bytes` are histograms. Their `_bucket` series use inclusive `le` boundaries. The byte counter reflects reads of encoded columns, including compressed sections in memory, so a cache hit can process rows without reading their encoded bytes. `vl_slow_queries_total` excludes live tails. |
| Is the node at risk of filling the disk? | Alert on `vl_storage_is_read_only` and changes in `vl_free_disk_space_bytes`. Inspect `vl_pending_rows`, `vl_storage_failed_flushes_total`, `open_vlogs_wal_bytes` and `vl_snapshots`. Hard links in snapshots can keep data on disk after compaction. The filesystem total also includes other applications. |
| Are we keeping up with compression? | Compare `vl_uncompressed_data_size_bytes` with `vl_compressed_data_size_bytes`. Both cover committed disk parts only. `vl_storage_pending_rows` and `open_vlogs_pending_bytes` cover both hot rows and compressed sections awaiting a checkpoint. `open_vlogs_compressed_buffer_bytes` estimates memory charged to the compressed sections. The source estimate includes normalized fields and the stored total includes indexes. If old parts lack source byte counts, the first gauge is omitted and `open_vlogs_unknown_size_rows` reports the extent. |
| Are caches and merges working? | `vm_cache_requests_total`, `vm_cache_misses_total` and `vm_cache_size_bytes` use `type="storage/columns"`. `vl_merge_duration_seconds` and `vl_merge_bytes` report completed rewrites, including physical deletion. Compare `open_vlogs_wal_transactions_total` with `open_vlogs_wal_syncs_total` to measure shared disk syncs. |
| Is the cluster healthy? | `open_vlogs_node_state` names the last known state, using a zero-based node index. Check `open_vlogs_node_failures_total`, `open_vlogs_node_events_rerouted_total` and `open_vlogs_select_partial_total`. A failed connection before a write can be rerouted. Ambiguous acknowledgements are never silently replayed. |
| Did the storage nodes aggregate my query? | Compare the changes in `open_vlogs_node_reduced_scans_total`, `open_vlogs_node_reduced_rows_total` and `open_vlogs_node_reduced_groups_total` on the querying router. These count completed scans, matching events and intermediate groups received per peer. `open_vlogs_node_events_read_total` counts raw rows separately. Inspect one tier at a time to avoid double-counting. |
| Did the access policy load? | With `-auth.file`, a zero `open_vlogs_access_reload_successful` indicates the previous policy is still active after a failed attempt. Compare `open_vlogs_access_reload_errors_total` and `open_vlogs_access_reloads_total`. The effective `open_vlogs_access_generation`, `open_vlogs_access_identities` and `open_vlogs_access_loaded_timestamp_seconds` change only on a policy change. No credential values or identity names are exported. |
| Are alerts evaluating? | `open_vlogs_rules`, `open_vlogs_rules_failed` and `open_vlogs_alerts` appear on a server running the [rule engine](integrations/alerts.md). Rule states distinguish pending and firing. |

Use these expressions in a Prometheus-compatible monitoring service that is scraping the node.

```promql
sum by (type) (rate(vl_rows_ingested_total[5m]))
sum by (reason) (increase(vl_rows_dropped_total[15m]))
histogram_quantile(0.95, sum by (le) (rate(vl_storage_per_query_processed_rows_bucket[5m])))
rate(vl_http_request_duration_seconds_sum[5m]) / rate(vl_http_request_duration_seconds_count[5m])
```

The [VictoriaLogs metric inventory](https://docs.victoriametrics.com/victorialogs/metrics/) is a compatibility target. These labels reflect this engine's actual storage and execution model. There is no separate index database. Volume and partition gauges describe local active data, and the storage type labels group immutable parts together. Adapt dashboards that depend on vendor-specific part classes or indexed stream counts.

## Process and Linux resource readings

The server and `ovagent` include these readings in scrapes and pushes. On Linux and macOS, `process_cpu_seconds_total` counts user and system CPU seconds and `process_max_fds` reports the finite soft file descriptor limit. The following signals require Linux. A missing sample can indicate an unsupported controller, restricted filesystem or incomplete reading. A measured zero appears as zero.

| Series | Source and scope |
| --- | --- |
| `vm_max_map_count` | The positive per-process limit from `/proc/sys/vm/max_map_count`. This [VictoriaLogs gauge name](https://docs.victoriametrics.com/victorialogs/metrics/#vm_max_map_count) triggers a Prometheus naming lint for its `_count` suffix. Prometheus can scrape and query it. |
| `open_vlogs_process_mapped_areas` | All [virtual memory areas](https://docs.kernel.org/filesystems/proc.html) in `/proc/self/maps`, including anonymous memory. Compare this gauge with the limit. |
| `vm_mmapped_files` | File-backed areas with nonzero inode in the same sample. Several regions of one file count separately. This includes the executable and libraries, so the scope is broader than files mapped by the storage engine alone. |
| `process_cgroup_cpu_throttled_seconds_total` | CPU quota throttling for the process's current cgroup. Converts [v1 `throttled_time`](https://docs.kernel.org/scheduler/sched-bwc.html) from nanoseconds or [v2 `throttled_usec`](https://docs.kernel.org/admin-guide/cgroup-v2.html) from microseconds. A five-minute rate gives throttled CPU seconds per second. It can exceed one. |
| `process_pressure_cpu_waiting_seconds_total`, `process_pressure_cpu_stalled_seconds_total` | [CPU pressure](https://docs.kernel.org/accounting/psi.html) from the v2 group's `cpu.pressure`. Waiting means at least one runnable task lacked CPU time. Stalled means all non-idle tasks stalled together. |
| `open_vlogs_host_pressure_cpu_waiting_seconds_total` | Host-wide CPU waiting time from `/proc/pressure/cpu`. Processes sharing a host or cgroup can report identical counters. Avoid summing those shared readings across instances. |
| `process_resident_memory_bytes`, `process_resident_memory_anon_bytes`, `process_virtual_memory_bytes`, `process_num_threads`, `process_open_fds` | The process's memory and thread gauges from `/proc/self/status`, plus the descriptor count from `/proc/self/fd` during sampling. The anonymous resident value is part of the resident total. |
| `process_memory_host_bytes` | Kernel `MemTotal` from `/proc/meminfo`. A container can have a lower memory limit. |

The collector resolves the CPU group through `/proc/self/cgroup` and `/proc/self/mountinfo`, accepting mounts under `/sys/fs/cgroup` only. On hybrid systems an explicit v1 CPU controller takes precedence. If the group cannot be resolved, its metrics are omitted. The collector never substitutes an enclosing group's counters.

Procfs sampling is shared for five seconds per process. The collector streams the maps file with a 64 MiB read limit and a 16 KiB line limit, caps the descriptor scan at 131,072 entries and reads at most 1 MiB of mount information. Exceeding a limit drops the affected measurements for that refresh. It never exports filenames, mapping addresses or cgroup paths.

## Optional periodic push

This example requires a local receiver that accepts gzip-compressed Prometheus text via HTTP POST. Open VLogs does not initiate a push without a destination.

```sh
bin/open-vlogs -metrics.exposeMetadata \
  -pushmetrics.url=http://127.0.0.1:9091/metrics/job/open-vlogs \
  -pushmetrics.extraLabel='cluster="local"' \
  -pushmetrics.interval=10s
```

Repeat `-pushmetrics.url` to send each report to multiple receivers. Repeat `-pushmetrics.extraLabel` with unique names unclaimed by server metrics. Those labels are added only to pushes. `-pushmetrics.disableCompression` selects plaintext exposition over the configured transport. Use HTTPS for remote receivers. With any configured header, plain HTTP is restricted to loopback. Use `-pushmetrics.header=Authorization:env:OV_METRICS_AUTH` to read a complete authorization header value from the environment. For private URLs use `-pushmetrics.url=env:OV_METRICS_URL`. Headers apply to **all** configured destinations. Do not mix receivers with different credentials.

The server bypasses environment proxies and refuses redirects. Each interval sends one current snapshot to all destinations in parallel. Requests time out after the smaller of the configured interval and 30 seconds. A failure is counted and the next interval sends the latest snapshot. There is no delivery queue. `open_vlogs_push_errors_total` and `open_vlogs_push_last_success_seconds` use destination indexes without exposing URLs.

## Verify

```sh
go test -race ./internal/metrics ./internal/app
go build -o bin/open-vlogs ./cmd/open-vlogs
uv run --isolated --no-project --with prometheus-client==0.23.1 python tests/metrics/smoke.py
```

The optional process test starts a loopback receiver, accepts synthetic data, runs 24 queries and creates a snapshot. The receiver first returns HTTP 503. The test checks recovery, parses both reports using the Prometheus Python client, compares counts and verifies that push-only labels and request data stay out of the local scrape.
