# Concurrent ingestion and queries

The [mixed benchmark](../tests/performance/mixed/) replays one synthetic HTTP workload against two **separate, sequential local processes**, Open VLogs with synced writes and VictoriaLogs with release defaults. Within each run, writers and query workers operate concurrently. A third, optional Open VLogs run measures memory acknowledgments.

Use this to check whether interactive queries still complete, see new data and return correct results while a sender is busy. Use the [storage tests](benchmarks.md) and [public query families](benchmark-workloads.md) for isolated ingest and read measurements.

## Run a paired check

Build from the repository root with the project Go toolchain. Supply a trusted local [VictoriaLogs v1.57.0 executable](https://github.com/VictoriaMetrics/VictoriaLogs/releases/tag/v1.57.0). The driver also accepts v1.56.0 to reproduce earlier measurements. The driver checks the reported version and hashes both binaries. It accepts local executables only. No dataset downloads, external endpoints or credentials are involved.

```sh
mkdir -p bin
go build -trimpath -o bin/open-vlogs ./cmd/open-vlogs
go build -trimpath -o bin/mixed ./tests/performance/mixed
export OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod
bin/mixed -binary bin/open-vlogs -reference "$OPEN_VLOGS_TEST_REFERENCE_BINARY" \
  -rows 6000 -batch 250 -queries 200 -duration 2500ms \
  -writers 2 -readers 2 -cpus 2 -seed 20261225 \
  -require-live -include-buffered > mixed.json
```

Progress goes to standard error. Save standard output as JSON. Check the exit code, the top-level `valid` flag and every run's errors and warnings before using its timings. After a process starts, the driver verifies its temporary storage path through `/flags` before writing. For Open VLogs it also checks the requested durability. Servers bind to OS-assigned ports on `127.0.0.1`. The client disables proxies, redirects and HTTP compression. Every run gets a fresh temporary store that is removed after the restart audit.

| Label | What a successful request means |
| --- | --- |
| `open-vlogs-sync` | The default local mode explicitly sets `-storage.durability=sync`. It syncs the write-ahead log before acknowledgment. |
| `victorialogs` | The reference release uses its own acknowledgment behavior. Visibility can lag acceptance. No equivalence of persistence guarantees is assumed. |
| `open-vlogs-buffered` | `-include-buffered` adds a separate store running `-storage.durability=buffered`. This acknowledges rows in memory. Crashes can lose acknowledged events before a successful seal. See [persistence settings](operations.md#buffered-local-ingestion). |

## Replay and correctness

* The [generator](../tests/performance/mixed/fixture.go) encodes ordinary JSON Lines once before either server starts. Each event carries a sequence number, message, app, region, severity, status, duration, accounting units and synthetic trace ID. The SHA-256 covers all encoded events in generation order. The driver submits `app,region` as stream fields for tenant `28:4`. The data spans eight apps and four regions.
* The default event clock starts at `2024-01-02T00:00:00.000123Z`, with a 10 ms step between positions. Override `-start` and `-event-step` to adjust the data range. Every 47th positive live offset repeats its entire preceding event, including timestamp and sequence, even across batch boundaries. Wall-clock pacing is independent of the event clock.
* Before timing, the driver loads 256 baseline rows, forces a flush, checks the count and validates a known trace. Those rows make even the first query meaningful. `-rows` counts only the additional live events.
* The [scheduler](../tests/performance/mixed/sample.go) releases all workers from one start barrier. Requests are assigned to workers by fixed index. Each pool spreads its waves uniformly from zero through `-duration`. Each worker waits for its previous response and validation before issuing the next scheduled request. No samples are intentionally skipped or retried. Different response times can change actual arrival order. With `-duration 0` the workers run unpaced. Slow readers can continue after the last write.
* The [live checks](../tests/performance/mixed/validate.go) allow arbitrary visibility order. The baseline is the lower bound. The upper bound comes from batches submitted by the time validation begins. The driver checks totals and the three disjoint severity counts, each service's count and exact unit sum, a full-text error phrase count, the newest 12 rows in order, and a fixed baseline trace. Returned events must match their generated fields, timestamps, stream labels and allowed multiplicity. The engine-specific `_stream_id` must be present. These checks can catch impossible snapshots without assuming read-after-acknowledgment consistency.
* Once every worker finishes, the driver forces a flush and checks the exact total and all five query answers against the complete dataset. It shuts down gracefully, reopens the same store and streams every row through an order-independent check of the generated fields and duplicate counts. This verifies clean restart behavior. A power-loss test would require a different procedure.

A failed request, a partial response, a validation error, missing work or zero successful read/write HTTP overlaps invalidates the run. `-require-live` also requires a totals or grouped service query to return more than the baseline **before the last write response**. Without this flag a baseline-only observation produces a warning. This matters in bursts shorter than a server's visibility delay.

## Reading the report

For each element of `arms`, inspect `target` for version and binary hash, then `mixed` for the timed work.

| Field | Measurement |
| --- | --- |
| `writes`, `reads`, `reads_by_family` | Planned and completed attempts, successful requests, failures, status counts, bounded error examples and per-second rates. Status `transport` indicates that no HTTP status was received. HTTP 200 with an invalid answer counts as an error. Query family rates use the overall read window. |
| `successful_latency_ms` | Nearest-rank p50, p95, p99 and maximum for successful full HTTP responses. The timer includes client and network overhead, ending before query answer validation. |
| `schedule_lag_ms`, `successful_scheduled_to_response_ms` | For paced runs, delay from the planned start to actual dispatch and total time from the planned start to the response. A high scheduling delay exposes a busy client or an insufficient pool even when HTTP latency is low. |
| `successful_reads_overlapping_write_http`, `overlap_latency_ms` | Count and latency of successful reads whose measured intervals intersect at least one successful write request. Reads in gaps between scheduled write waves can have very different costs. |
| `first_observed_live_ms`, `max_live_rows_observed_before_last_write_response` | Time from the barrier to the first population query to report live data, and the largest live population seen by such a query before writes finished. The observation includes sampling cadence and query time. It cannot establish the precise instant of visibility. |
| `ack_rows_per_s` | Successfully acknowledged live rows divided by wall time from the barrier through the last write response. |
| `through_flush_rows_per_s` | Same numerator divided by wall time through completion of all workers and `/internal/force_flush`. `post_write_drain_ms` and `force_flush_ms` separate the remaining client work from the flush. Exact post-flush checks and restart are timed outside this rate. |

`mixed_process` and `restart_process` give per-server user and system CPU milliseconds. On Linux and macOS they include peak resident bytes. On Linux, peak RSS comes from `/proc/<pid>/status` (VmHWM) immediately before shutdown. This excludes the driver’s pre-exec footprint and can miss a higher peak during shutdown. On macOS it includes shutdown. The first process includes startup, preparation, measured traffic, post-flush checks and shutdown. The second includes recovery and the full audit. Neither includes the Go driver's CPU or memory. `data_bytes_after_shutdown` sums regular file lengths before reopening the store. No host-level cache eviction or forced merging takes place.

## Repeat at another load

Use a quiet host. Keep the same seed, binaries, event clock and request counts. Reverse the first two runs to check host-order effects. The optional buffered comparison always runs last.

```sh
bin/mixed -rows 50000 -batch 500 -writers 4 -readers 4 -queries 1000 \
  -duration 10s -cpus 4 -require-live > mixed-a.json
bin/mixed -rows 50000 -batch 500 -writers 4 -readers 4 -queries 1000 \
  -duration 10s -cpus 4 -require-live -reference-first > mixed-b.json
```

The driver and each server have independent `GOMAXPROCS` settings from `-cpus`. They share host CPU and disk. A paced run tests a chosen load and an unpaced burst exercises a finite backlog. Neither establishes a long-term capacity ceiling. Keep enough samples per family for meaningful tails. For fewer than 100 samples the nearest-rank p99 equals the observed maximum.

Limits are 500,000 live rows, 16–8,192 rows per request, 1–32 workers in each pool, 10–100,000 queries and 1–128 Go processors per process. Provide at least two waves per pool. Use at most an hour of pacing and seven days of event timestamps within the last 19 years. The store retention period is 20 years with a 1 s in-memory flush interval. The input is held in memory with a 256 MiB encoded-size cap. Each HTTP request has a 45 s timeout. A run has five minutes beyond the offered interval for all setup, backlog and verification work.

## Local smoke result

A small development run used the first command above on Darwin/arm64 with Go 1.26.12, Open VLogs `0.1.0+e650d6951bd0.modified` and VictoriaLogs v1.56.0. The 1,447,099-byte input had SHA-256 `146a8b1b024217a7e38ce06ed5999ddbf6fcfab26cd3cbfe7c1db6df69da0e9c`. Each run completed 24/24 live POSTs, 200/200 measured reads, 24 overlapping reads and five exact post-flush answers. Each restart recovered all 6,256 events, including 127 duplicate copies.

| Arm | Ack rows/s | Through flush rows/s | Read p50 ms | p95 ms | p99 ms | Max ms | First live observation ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Open VLogs sync | 2,391 | 2,380 | 0.274 | 2.913 | 7.262 | 9.181 | 53.3 |
| VictoriaLogs | 2,398 | 2,396 | 0.315 | 1.256 | 1.625 | 45.945 | 1,058.0 |
| Open VLogs buffered | 2,398 | 2,383 | 0.308 | 1.896 | 2.231 | 3.134 | 1.4 |

This one 2.5 s sample was paced at 2,400 rows/s and 80 queries/s. The synced run had the lowest median but higher p95 and p99. The reference had a later first observation and the largest individual outlier. The sample is too short for a general performance ranking.

## Test the driver

```sh
GOMAXPROCS=2 go test -race -short ./tests/performance/mixed
OPEN_VLOGS_MIXED_BINARY="$PWD/bin/open-vlogs" GOMAXPROCS=2 \
  go test -race -count=1 -run '^TestMixedLoopback$' ./tests/performance/mixed
```

The short tests exercise deterministic generation, overlapping intervals, percentile arithmetic, changed rows, lost duplicates, stale populations, partial responses and HTTP errors. The optional process test also requires `OPEN_VLOGS_TEST_REFERENCE_BINARY`. It launches all three local modes with synthetic rows and verifies temporary-store cleanup.
