# Replaying public VictoriaLogs query families

Use the [paired driver](../tests/performance/canonical/benchmark.py) to check whether a change in Open VLogs affects workloads you use in VictoriaLogs. It sends the same generated JSON Lines to each binary and checks every HTTP response against answers computed from the source events. It covers **24 named queries** across three synthetic workloads. No public dataset, existing database, credentials or running service is required.

For a separate write benchmark with 5,000 interleaved streams and per-second delivery counts, see [structured ingestion](steady-benchmark.md).

## How to run

Use Python 3.9+ on macOS or Linux, a local disk, a Go toolchain suitable for this repository and a trusted local [VictoriaLogs v1.57.0 release](https://github.com/VictoriaMetrics/VictoriaLogs/releases/tag/v1.57.0). The previous v1.56.0 release is also supported for reproducing earlier runs. The driver checks the reported release tag and records both binary hashes. Verify the release provenance yourself before executing it. From the repository root, run a short functional check first.

```sh
mkdir -p bin
go build -trimpath -o bin/open-vlogs ./cmd/open-vlogs
export OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod
OPEN_VLOGS_CANONICAL_BINARY="$PWD/bin/open-vlogs" \
  python3 -B -m unittest discover -s tests/performance/canonical -v
python3 -B tests/performance/canonical/benchmark.py \
  --rows 5000 --batch 512 --writers 2 --cpus 2 --runs 3 > smoke.json
```

The five offline tests run without either binary. The sixth needs both variables and exercises all three workloads with 501 rows each. The benchmark itself always requires both binaries. Use `--binary` and `--reference` to supply alternate local paths. The reference must identify itself as the pinned release.

For a larger comparison, repeat the same seed with reversed process order. Keep the host quiet, retain both JSON files, and record CPU model, memory, filesystem, disk type, free space and power settings alongside them.

```sh
python3 -B tests/performance/canonical/benchmark.py \
  --rows 100000 --batch 1000 --writers 2 --cpus 2 --runs 41 \
  --seed 20261225 > pair-a.json
python3 -B tests/performance/canonical/benchmark.py \
  --rows 100000 --batch 1000 --writers 2 --cpus 2 --runs 41 \
  --seed 20261225 --reference-first > pair-b.json
```

Select one shape with `--workload kubernetes`, `--workload jetstream` or `--workload hits`. The default `all` generates one workload at a time. `--rows` means events **per workload**. The bounds are 500 to 1,000,000 events, 16 to 8,192 rows per POST, 1 to 16 writers, 1 to 128 Go processors and 1 to 200 repeated passes. The input file is capped at 1 GiB. Budget space for that file and two temporary databases, plus space for compaction. The Python process keeps an offset index, active request buffers and exact aggregation state, including unique-user sets. Start small when memory is tight.

## Which queries correspond to my traffic?

| Workload | Schema and stream choices | Questions exercised |
| --- | --- | --- |
| `kubernetes` | 33 fields, around 945 bytes per event. The labels are `host,app`. The sender maps `timestamp` and `message`. | Newest 100 errors over five minutes, hourly error counts per app and in one app, a missing word over 24 hours, the newest 100 matches for a common word over one hour, and one-minute buckets over one hour. |
| `jetstream` | Nested commit records, microsecond `time_us` and labels `kind,commit.collection,commit.operation`. | JSONBench Q1–Q5 families. Collection totals, creations and distinct authors, feed activity by UTC hour, earliest posting authors, and the three longest posting spans. |
| `hits` | 28 flat fields including 18-digit user IDs, page URLs, phrases and device attributes. `EventTime` is the timestamp, `AdvEngineID,CounterID` define streams. | ClickBench Q1, 2, 3, 5, 7, 8, 9, 11, 13, 20, 21, 22 and 25. Counts, numeric aggregation, distinct users, date extrema, attribution and region rankings, device and phrase rankings, exact ID, URL substring search, grouped minimum URL and earliest phrases. |

The [structured-log benchmark](https://github.com/VictoriaMetrics/logs-benchmark) models 125 Kubernetes hosts running 40 apps each. Our [generator](../tests/performance/canonical/workloads.py) cycles through a seeded shuffle of the 5,000 host/app combinations. With fewer rows only a subset appears. The two-hour synthetic interval ends at 02:00 UTC. Query windows follow the [published VictoriaLogs adapter](https://github.com/VictoriaMetrics/logs-benchmark/blob/main/internal/systems/victorialogs.go). The one-app query picks the app with most errors in the last hour. The long absent-word query also spans time outside the fixture. Frequencies, field distributions, messages and event rates are local approximations.

[JSONBench](https://github.com/ClickHouse/JSONBench) uses a corpus of one billion Bluesky events. This driver generates only synthetic commit events for posts, reposts, likes, follows and blocks during one UTC day. It follows the VictoriaLogs [loader](https://github.com/ClickHouse/JSONBench/blob/main/victorialogs/load_data.sh) and [query families](https://github.com/ClickHouse/JSONBench/blob/main/victorialogs/queries.logsql). No identities, text or links come from the original corpus. Fabricated identifiers exercise string cardinality and nesting.

[ClickBench](https://github.com/ClickHouse/ClickBench) uses real web analytics and a much wider schema. Our two-day subset follows its VictoriaLogs [loader](https://github.com/ClickHouse/ClickBench/blob/main/victorialogs/load) and selects 13 of the [43 query families](https://github.com/ClickHouse/ClickBench/blob/main/victorialogs/queries.sql), numbered from one. Inputs use reserved `.invalid` domains. Widths vary in pairs to give an exact integer mean. Q13 ranks groups explicitly to handle ties reproducibly. The nested and web workloads use explicit aliases and secondary sort keys where needed. The reports contain the exact LogsQL for every case. These adaptations, scale, client and cache treatment preclude direct comparison with either public leaderboard.

## What the driver measures

Each pair uses the [existing loopback runner](../tests/performance/run.py) to start one server at a time on an ephemeral port with a private store, tenant `28:4` and a five-second in-memory flush interval. The effective retention is 20 years to include fixed timestamps starting on 2024-01-02 UTC. `--cpus` sets `GOMAXPROCS` for each child. CPU affinity, other processes and OS file caching stay under host control. All requests use uncompressed HTTP. Generation, binary hashing and the initial server startup run outside ingest timing.

| Report field | Interpretation |
| --- | --- |
| `input` | SHA-256, NDJSON bytes, actual stream and event counts, first and last time, request path and batch count. Each worker reads pre-encoded batches from the same temporary file. |
| `ingest.ack_ms`, `ack_rows_per_s` | Wall time from dispatch through all successful HTTP acknowledgments, including file reads, worker overhead and HTTP. `batch_ack` gives the per-request median and p95 after reading the batch. Acknowledgment policies vary between engines. Open VLogs uses its default local durability. |
| `through_flush_*`, `through_shutdown_*` | Cumulative ingest time and rows/s including a successful `/internal/force_flush`, then graceful shutdown. `flush_ms` and `shutdown_ms` give the increments. |
| `end_to_end_*` | Cumulative through reopening the same store and verifying row count, distinct streams, and earliest and latest timestamps. Includes process startup, the readback query and answer validation. A restart check alone says little about power-loss behavior. |
| `storage` | File lengths after the readback process exits, including metadata, indexes and any WAL. Also records allocated blocks in bytes, bytes per event and `compression_ratio` equal to raw NDJSON bytes divided by file lengths. Excludes the fixture and process logs. No forced merge or long compaction wait. |
| `peak_rss`, `cpu_seconds` | Individual server high-water resident bytes and lifetime user plus system CPU seconds. On Linux, peak RSS comes from `/proc/<pid>/status` (VmHWM) immediately before shutdown. This excludes the driver’s pre-exec footprint and can miss a higher peak during shutdown. On macOS it includes shutdown. Recorded separately for ingest, readback, every isolated query and the shared query process. `max_process_peak_rss` is the highest of these. Driver memory, whole-node consumption and peak temporary disk writes are outside this measurement. |
| `process_cold_ms` | First LogsQL request in a newly launched process for that specific query. Only a health check ran first. Startup is reported separately. OS page cache may already be warm. |
| `first_ms` | First pass in another shared process. Earlier cases may have warmed indexes or file pages. |
| `p50_ms`, `p95_ms`, `samples_ms` | Median, nearest-rank 95th percentile and raw timings from seeded, shuffled passes in the shared process. Both first samples are excluded. With fewer than 20 repeats the reported p95 is the maximum. |

Every measured query spans HTTP dispatch through receipt of the last response byte. Parsing and checking happen after that timer. There are no retries. The driver rejects partial responses and requires exact string-valued rows, preserving duplicates and explicit order. For full log lines it requires a nonempty engine-specific `_stream_id` and compares all other fields including `_stream`. Each query and restart check must match its generated answer on both engines. A mismatch aborts the run before any JSON report is emitted. These checks validate the selected results, without attempting a complete row-by-row migration audit. For a data move see the [migration procedure](migration.md).

Reports use `workloads.<name>.engines.open_vlogs` and `workloads.<name>.engines.victorialogs`. The sibling `open_vlogs_over_victorialogs` divides each Open VLogs measurement by VictoriaLogs. Values below one mean less elapsed time, storage or peak memory for those metrics. For throughput a higher ratio means more rows per second. Inspect raw values and both orders before interpreting ratios, especially when operating near timer resolution. To read the repeated latencies from one file, run the following in the same directory.

```sh
python3 - pair-a.json <<'PY'
import json, sys
with open(sys.argv[1]) as f:
    workloads = json.load(f)["workloads"]
print("workload query engine p50_ms p95_ms")
for kind, data in workloads.items():
    for query in data["checks"]:
        for engine, values in data["engines"].items():
            q = values["queries"][query]
            print(kind, query, engine, q["p50_ms"], q["p95_ms"])
PY
```

## Relating this to published claims

The [VictoriaLogs product page](https://victoriametrics.com/products/victorialogs/) advertises upper bounds of 93% lower RAM, 90% lower storage, 50:1 compression and 290× query speed, plus 3× ingestion throughput. Its headline does not specify a shared baseline and workload for all five figures. The [technical overview](https://docs.victoriametrics.com/victorialogs/#features) gives separate resource comparisons with products such as Elasticsearch and Loki. The [benchmark links](https://docs.victoriametrics.com/victorialogs/#benchmarks) lead to comparisons involving several different systems. None of those numbers establishes a target ratio between Open VLogs and VictoriaLogs.

The [published ingestion study](https://victoriametrics.com/blog/structured-log-ingestion-benchmark/) used VictoriaLogs **v1.53.0** on an isolated 8-vCPU, 32 GB node. It stepped offered load by 10,000 lines/s every ten minutes. The [three-run results](https://github.com/VictoriaMetrics/logs-benchmark/blob/main/results/2026-10-ingest/README.md) report a median sustained ceiling of 120,000 stored lines/s and 15.7× compression after disk use stabilized. The benchmark repository describes the query study as work in progress. This local driver runs short bursts followed by reads on one host, measures process RSS, and never drops system caches. It does not estimate the sustained ceiling, test mixed traffic or compare any third engine. For broader local shapes and durability modes see [the storage benchmarks](benchmarks.md).
