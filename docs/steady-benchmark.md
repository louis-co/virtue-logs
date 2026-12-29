# Paced and unpaced structured ingestion

The [driver](../tests/performance/steady) checks whether a server keeps up with a fixed arrival rate, then verifies the data after a clean shutdown and restart. Set `-rate 0` for a separate saturation experiment. For search latency during ingestion use the [concurrent driver](mixed-benchmark.md). For other data distributions see the [storage tests](benchmarks.md) and [query workloads](benchmark-workloads.md).

The instructions below use our in-process synthetic workload. For the same driver with the upstream VictoriaMetrics generator and its six read workloads, follow the [file-backed replay instructions](upstream-benchmark.md).

## Reproduce a run

Use a quiet Linux or macOS host with local disk space, Go, and trusted local builds of Open VLogs and [VictoriaLogs v1.57.0](https://github.com/VictoriaMetrics/VictoriaLogs/releases/tag/v1.57.0). The previous v1.56.0 release is accepted for historical comparisons. Verify provenance before execution. The driver records versions and binary SHA-256 digests. It creates fresh temporary directories and binds to ephemeral loopback ports. Each server is stopped, restarted for verification and removed before starting the next arm.

```sh
mkdir -p bin
go build -trimpath -o bin/open-vlogs ./cmd/open-vlogs
go build -trimpath -o bin/steady ./tests/performance/steady
export OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod
OPEN_VLOGS_CANONICAL_BINARY="$PWD/bin/open-vlogs" \
  go test -race -count=1 ./tests/performance/steady
bin/steady -rows 1200000 -rate 120000 -batch 1000 -writers 8 -cpus 8 > paced.json
bin/steady -rows 1200000 -rate 0 -batch 1000 -writers 8 -cpus 8 \
  -reference-first > saturation.json
```

Repeat both commands with the opposite server order. Use `-include-buffered` to append a third, volatile Open VLogs run. The default Open VLogs arm syncs a write log before acknowledging a request. Buffered mode can lose acknowledged writes after a crash. The VictoriaLogs arm uses its own defaults. A successful restart in this test proves persistence through clean shutdown only.

Start small. The paced example takes roughly ten seconds per arm plus flush, shutdown and verification. Change `-rows` in proportion to `-rate` to keep the planned duration constant. There are no retries. On any failure use the error on stderr or in the JSON report, and discard incomplete comparisons. Only accept exit code zero and `valid: true`.

## What arrives

The synthetic corpus takes its shape from VictoriaMetrics' [structured ingestion study](https://victoriametrics.com/blog/structured-log-ingestion-benchmark/). It has 125 hosts and 40 app labels per host, 5,000 host/app streams, and 34 JSON fields per event. Each cycle covers all streams, in a seeded permutation with a changing starting point. Messages, numeric fields, repeated Kubernetes labels, network addresses, trace IDs and sequence numbers give the generator its own value distributions. The example averages about 960 bytes per JSON line. The original study used a different generator, workload stages, server version and infrastructure. Its published figures cannot be directly compared with this local replay.

The generator sends plain JSON Lines to `/insert/jsonline` with `_stream_fields=host,app`, `_msg_field=message` and `_time_field=timestamp`. Event time starts at `2024-01-02T00:00:00.000123Z`, steps by 10 µs and stays independent of wall time. Both servers use a 20-year retention period and a five-second in-memory flush interval. Input equality covers the exact bytes of every batch. The ordered digest hashes each zero-based batch index and byte length as two little-endian uint64s followed by that batch's SHA-256. Concurrency can change arrival order.

The default seed is 20261225. Supported ranges are 5,000–25,000,000 rows, 32–8,192 rows per batch, 1–64 writers, 1–128 Go processors, and 0–10,000,000 offered rows/s. Allow at least one full batch per writer. The planned duration is limited to one hour and event time to one day. Initial producer buffers are capped at 256 MiB. The free-space check requires at least 3 GiB. Raise the threshold with `-min-free-gib`. Disk availability is checked before startup and sampled every 250 ms during writing and verification. This guard cannot reserve space or prevent a sudden large write.

## Interpret the report

* Each writer owns every W-th batch. It sends its next request at the scheduled deadline or as soon as the previous request and generation allow. Missed deadlines accumulate as `schedule_lag_ms`, with no discarded batches. The first deadline is time zero. Compare `ack_rows_by_second` with the offered rate, allowing for the final partial second. A short burst or an overloaded run with growing lag cannot establish a sustainable rate.
* Each writer primes up to three bodies before the clock starts. The bounded generator continues on the same machine. `prewarm_ms` is excluded. `generator_stalls` and summed writer wait time expose producer bottlenecks. `batch_ms` measures full POST round trips. Quantiles use nearest ranks. Both the driver and the current server use `-cpus` as GOMAXPROCS, with no dedicated cores.
* `ack_rows_per_second` ends at the last successful acknowledgement. `through_flush_rows_per_second` includes a synchronous request to `/internal/force_flush`. `through_shutdown_rows_per_second` also includes driver bookkeeping and clean process exit. The denominator starts at the same instant each time. CPU time covers the full server lifetime. On Linux, peak RSS comes from `/proc/<pid>/status` (VmHWM) immediately before shutdown. This excludes the driver’s pre-exec footprint and can miss a higher peak during shutdown. On macOS it includes shutdown. The restart and all correctness queries have separate measurements.
* `after_shutdown.data_bytes` sums the lengths of all regular files in the data directory, including indexes, metadata, and any remaining write logs. `compression_ratio` is uncompressed JSON Lines bytes divided by that total. `allocated_bytes` counts filesystem blocks. Links, sparse files, clones and filesystem compression can affect these values. The filename categories are heuristic. Sampled live peaks can miss short spikes. The final snapshot is taken before restart.
* Verification checks total rows, distinct streams, exact count, minimum, maximum and sum of sequence numbers per time bucket, plus an unordered projection of every sequence ID checked with a bit set. Duplicate and missing sequences fail independently. Five rows are also checked field by field, including timestamps, stream labels and the presence of a stream ID. Full field equality for every row and crash recovery are outside this benchmark.
