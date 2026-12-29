# Reproducing the storage tests

The [synchronous small-write comparison](small-writes.md) measures single-event HTTP latency and throughput with 1–64 writers and verifies every row after restart.

The [portability and batching tests](portability.md) check restarts across macOS, Linux and FreeBSD, exercise changing schemas and compare single-event writes with larger batches.

The [Linux JSONBench replay](linux-jsonbench.md) compares two Virtue revisions and VictoriaLogs on one million real Bluesky events, with five queries and a count check after restart.

The [VictoriaMetrics generator replay](upstream-benchmark.md) uses a pinned upstream generator, the original JSON encoder and six query families. It checks identical batch digests and verifies every event timestamp after restart.

The [structured ingestion benchmark](steady-benchmark.md) replays 5,000 streams at a fixed arrival rate or without pacing. It checks every sequence number after restart.

The [concurrent benchmark](mixed-benchmark.md) measures query tails during writes, visibility lag and exact row multiplicities after restart.

The [additional workload suite](benchmark-workloads.md) checks 24 Kubernetes, Jetstream and web-analytics queries drawn from published VictoriaLogs benchmark families. It generates its own events and runs each cold query in a fresh process.

Use a quiet machine with local disk space, Go and Python 3.9 or later on macOS or Linux. These tests launch the supplied executables on ephemeral loopback ports. They create and remove temporary data. They never connect to an existing log server. The comparison executable is optional.

## HTTP workload

```sh
mkdir -p bin
go build -trimpath -o bin/open-vlogs ./cmd/open-vlogs
python3 tests/performance/run.py --rows 100000 --runs 21 > service.json
```

To compare against a trusted local [VictoriaLogs release](https://github.com/VictoriaMetrics/VictoriaLogs/releases/tag/v1.57.0), set `OPEN_VLOGS_TEST_REFERENCE_BINARY`. Repeat with reversed server order to expose timing noise.

```sh
export OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod
for kind in service wide sparse
do
  python3 tests/performance/run.py --kind "$kind" --rows 100000 --runs 21 > "$kind-a.json"
  python3 tests/performance/run.py --kind "$kind" --rows 100000 --runs 21 --reference-first > "$kind-b.json"
done
```

The driver generates the events once and reuses the same bytes for each server. It identifies the input by SHA-256 and records the version and hash of each executable. Supply `--day YYYY-MM-DD` (UTC today or one of the preceding six calendar days) to keep event times identical across repeated runs. Keep separate records for different reference releases. By default four writers send 1,000-row JSON Lines requests, using `service` and `region` as stream labels. Events are one millisecond apart on the preceding UTC day, shuffled within batches. The fixture includes eight services, four regions, three levels, mixed message templates, durations, statuses, users, unique traces and sequence numbers. The wide case adds 48 nested dimensions, optional keys and request metadata. The sparse case rotates through 200 keys and emits exception details only on errors. Adjust `--seed`, `--batch`, `--writers`, `--runs` and `--cpus` as needed. The last flag sets `GOMAXPROCS`, without pinning cores or setting a memory limit.

### What each measurement means

- `ack_rows_per_s` ends when every HTTP request has succeeded. This includes the client and network stack. Different servers can acknowledge at different stages of persistence.
- `through_shutdown_rows_per_s` includes the forced flush request and graceful process exit. Neither rate alone proves identical durability. Open VLogs syncs its write log before successful local commits.
- `data_bytes` sums file lengths in the database after shutdown. This differs from allocated filesystem blocks and peak space needed during compaction.
- Both process records include lifetime CPU time and peak resident bytes. On Linux, peak RSS comes from `/proc/<pid>/status` (VmHWM) immediately before shutdown. This excludes the driver’s pre-exec footprint and can miss a higher peak during shutdown. On macOS it includes shutdown. The Python driver holds the generated input in memory. Very wide or large runs need extra RAM.
- A **new process** opens the stored data. Each query has one initial sample, then randomly interleaved repetitions. The initial samples may benefit from the OS file cache or preceding queries. The driver records all warm samples as well as medians and nearest-rank 95th percentiles. Times cover a full HTTP response before JSON validation.

Use `--include-buffered` to run a third process with `-storage.durability=buffered`. The label `open-vlogs` always means the default synced local write-ahead log. The separate `open-vlogs-buffered` arm acknowledges memory and can lose recent writes on a crash. All arms must complete the flush, exit and restart checks. Compare both ingestion rates, especially when changing acknowledgment policies. [Persistence settings and limits](operations.md#buffered-local-ingestion).

Every query must produce the expected result on every repetition. The assertions cover the global count, a unique trace, newest 100 sequence IDs, two-word phrase count, two-field filter count, a narrow time range, exact grouped sums and counts, and chart totals per level. An incorrect result or a partial response stops the run. The workload does not establish performance on a production dataset, a distributed cluster, mixed sustained reads and writes or arbitrary LogsQL.

## What survives an acknowledged write

The [recovery comparison](../tests/performance/ack_recovery.py) starts fresh servers on loopback. Each arm receives eight identical 1,024-row JSON Lines batches for one tenant. The driver restarts each server from its own disk directory and compares every event, including timestamps, duplicate counts, message, application fields and stream labels. The engine-specific stream ID must be present but need not match across products. The server order alternates each run.

```sh
make server
OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod \
  python3 tests/performance/ack_recovery.py --runs 3
```

On 26 December 2026 Open VLogs `c048419` and the [packaged build `c720c34`](measurements/c720c34/acknowledgements.txt) each produced these counts in three runs against VictoriaLogs v1.57.0 on macOS ARM64. Both servers used four Go processors and a five-second in-memory flush interval. The driver used a single HTTP connection and sent the final request only after all previous requests had succeeded. No retry, upstream queue or replication was involved.

| Stop condition | Open VLogs rows recovered | VictoriaLogs rows recovered |
| --- | ---: | ---: |
| Graceful shutdown | 8,192 | 8,192 |
| Kill immediately after final successful HTTP response | 8,192 | 0 |
| Force flush, verify all 8,192 searchable, then kill | 8,192 | 0 |
| Kill 12 seconds after the final successful response | 8,192 | 8,192 |

VictoriaLogs documents [forced flush](https://docs.victoriametrics.com/victorialogs/#forced-flush) for search visibility and [`-inmemoryDataFlushInterval`](https://docs.victoriametrics.com/victorialogs/#list-of-command-line-flags) for periodic disk persistence. The test reports either immediate result for the reference server. It requires exact recovery after a graceful or delayed stop for both systems and after every stop for Open VLogs. In particular, the result above describes a fresh burst inside one interval. A busier server can persist data earlier. These counts do not estimate the fraction of a day's logs at risk.

Open VLogs uses [synced writes](operations.md#buffered-local-ingestion) by default. Waiting for disk can increase response latency for small writes. A process kill keeps the host and filesystem running. A host power failure, disk loss, an acknowledgement lost in transit or a receiver which accepted only part of a malformed request would need different checks.

## Upgrade drill

Use two **Open VLogs** executables. The following example builds the original writer from this repository's history without changing the working tree.

```sh
before=$(mktemp -d)
git archive 73ce9ea | tar -x -C "$before"
(cd "$before" && go build -trimpath -o previous ./cmd/open-vlogs)
go build -trimpath -o bin/open-vlogs ./cmd/open-vlogs
python3 tests/performance/upgrade.py --from-binary "$before/previous"
```

To test `OVL2` and `OWL2` instead, repeat the commands with `git archive 9c9144d` in place of `git archive 73ce9ea`. Use `git archive 2b90c76` for a mixed `OVL3` and `OWL2` store or `git archive 762cd03` for `OVL3` and `OWL3`. Each invocation uses a fresh working directory.

The drill terminates the old process abruptly with 4,096 sealed rows and another 4,096 acknowledged rows in the write log. It checks every field, duplicate multiplicity and all eight queries after recovery. The new server writes a second copy, merges old and new parts and restarts. The final comparison requires exactly 16,384 rows with unchanged fields. The drill uses an empty disposable store, leaving the build folder under `$before` for inspection.
