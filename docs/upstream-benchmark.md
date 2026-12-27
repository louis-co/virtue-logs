# Replaying the VictoriaMetrics structured log generator

This is a local head-to-head test of two single-node servers with identical HTTP request bodies. The fixture uses the original [VictoriaMetrics synthetic generator and JSON encoder](https://github.com/VictoriaMetrics/logs-benchmark/tree/7f1a6921b2abcc82b14ca98f4bb24ad0abe6a732/internal/source/synthetic) and the six [VictoriaLogs adapter queries](https://github.com/VictoriaMetrics/logs-benchmark/blob/7f1a6921b2abcc82b14ca98f4bb24ad0abe6a732/internal/systems/victorialogs.go). The queries are used under the [upstream MIT license](../tests/performance/steady/fixture/LICENSE).

The [published ingestion study](https://victoriametrics.com/blog/structured-log-ingestion-benchmark/) used longer stages, dedicated infrastructure and other versions. Our driver fixes the input order, runs the servers one at a time, requests a flush, stops each server, and restarts it for read tests. These results only characterize the conditions recorded in each run.

## Local comparison on 26 December 2026

The packaged Open VLogs server `c720c34` and VictoriaLogs v1.57.0 received the same 4,800,000 events (4,450,904,254 bytes) in 5,000 streams. This test used an Apple M6 with 16 GiB of memory, macOS ARM64, 8 Go processors per server, 32 senders and 2,000 events per request with no rate limit. Open VLogs waited for local disk sync. VictoriaLogs used its default write policy. The [process crash comparison](benchmarks.md#what-survives-an-acknowledged-write) measures what those responses guaranteed in a separate test.

[Run A](measurements/c720c34/replay-a.json) ran Open VLogs first. [Run B](measurements/c720c34/replay-b.json) reversed the order. Both runs verified the same ordered batch digest and every event timestamp after a clean restart. Neither reported a generator stall. MB below means 1,000,000 bytes. Disk counts logical file sizes after shutdown. CPU time adds user and system time for the ingesting server.

| Measurement | Open VLogs A | VictoriaLogs A | Open VLogs B | VictoriaLogs B |
| --- | ---: | ---: | ---: | ---: |
| Acknowledged rows/s | 1,007,843 | 396,228 | 1,132,280 | 403,639 |
| Rows/s including shutdown | 991,400 | 322,080 | 1,117,642 | 328,699 |
| Median batch response (ms) | 59.40 | 154.65 | 52.61 | 151.61 |
| 95th percentile batch response (ms) | 89.18 | 249.96 | 78.92 | 243.01 |
| Disk (MB) | 220.5 | 602.8 | 220.7 | 596.9 |
| Compression ratio | 20.18× | 7.38× | 20.17× | 7.46× |
| Peak resident memory during ingestion (MB) | 227.1 | 1,040.5 | 228.8 | 1,254.0 |
| Ingestion CPU seconds | 20.53 | 92.56 | 20.01 | 92.30 |

Each query had a first request followed by 21 timed warm samples. The table shows warm medians in milliseconds. The raw reports include first requests, percentiles and every sample.

| Query | Open VLogs A | VictoriaLogs A | Open VLogs B | VictoriaLogs B |
| --- | ---: | ---: | ---: | ---: |
| Recent errors | 3.043 | 20.458 | 2.283 | 22.675 |
| Errors by app | 2.527 | 17.699 | 2.507 | 16.551 |
| One app's errors | 0.818 | 4.992 | 0.794 | 4.534 |
| Absent phrase | 0.434 | 14.924 | 0.445 | 13.965 |
| Common word | 2.397 | 37.459 | 2.852 | 52.613 |
| Minute buckets | 0.678 | 23.386 | 0.591 | 22.151 |

**Single-event clients pay a substantial cost.** A separate [service log test](benchmarks.md) used 4,096 requests from one sender, each waiting for the response before sending the next event. Median response times were 2.998 vs 0.099 ms in [run A](measurements/c720c34/single-a.json) and 2.994 vs 0.098 ms in [run B](measurements/c720c34/single-b.json). That yielded 323–330 events/s for Open VLogs and 8,766–8,789 for VictoriaLogs. Applications that cannot batch should check this limit first.

```sh
python3 tests/performance/run.py --kind service --rows 4096 --batch 1 --writers 1 --runs 9 --cpus 8
python3 tests/performance/run.py --kind service --rows 4096 --batch 1 --writers 1 --runs 9 --cpus 8 --reference-first
```

These short synthetic runs support a comparison for this workload. They cannot establish sustained production rates, behavior under competing queries, or a universal speedup.

## Reproduce

Use a trusted local build of [VictoriaLogs v1.57.0](https://github.com/VictoriaMetrics/VictoriaLogs/releases/tag/v1.57.0). The fixture script needs Git, a Go toolchain capable of building the pinned upstream module and network access to obtain missing dependencies. It archives just the generator sources and module manifests at the specified commit into a temporary directory. Generation, source verification and database startup are outside the ingestion timer. No upstream dependency enters the Open VLogs server. Allow space for 4.45 GB of input in addition to the temporary database, Go caches and 3 GiB minimum free disk reserve.

```sh
mkdir -p bin
go build -trimpath -o bin/open-vlogs ./cmd/open-vlogs
go build -trimpath -o bin/steady ./tests/performance/steady
export OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod
scratch=$(mktemp -d)
git clone https://github.com/VictoriaMetrics/logs-benchmark.git "$scratch/upstream"
tests/performance/steady/fixture/generate.sh "$scratch/upstream" 4800000 > "$scratch/events.ndjson"
export OPEN_VLOGS_TEST_UPSTREAM="$scratch/events.ndjson"
OPEN_VLOGS_CANONICAL_BINARY="$PWD/bin/open-vlogs" \
  go test -count=1 -race ./tests/performance/steady
for n in 1200000 4800000
do
  bin/steady -upstream "$scratch/events.ndjson" -rows "$n" -batch 2000 \
    -writers 32 -cpus 8 -rate 0 -query-runs 21 > "upstream-$n-a.json"
  bin/steady -upstream "$scratch/events.ndjson" -rows "$n" -batch 2000 \
    -writers 32 -cpus 8 -rate 0 -query-runs 21 -reference-first > "upstream-$n-b.json"
done
```

To check scheduling, repeat with `-rate 180000`. At that rate 4.8M rows cover about 27 seconds. A short paced run cannot establish a three-hour sustained rate. Use the [steady test guide](steady-benchmark.md) for acknowledgment, flush and shutdown timing, CPU, peak RSS, allocated vs logical disk, write durability and pacing definitions. Leave the Open VLogs default sync policy enabled for the main comparison. Each server uses its normal acknowledgement semantics.

## Longer runs with limited space

Pipe exactly the requested number of events to `-upstream -`. For example, with the same upstream checkout and executable paths as above, run this command in a shell with pipeline error handling enabled.

```sh
set -o pipefail
n=25000000
tests/performance/steady/fixture/generate.sh "$scratch/upstream" "$n" |
  bin/steady -upstream - -rows "$n" -batch 2000 -writers 32 -cpus 8 \
    -rate 0 -query-runs 21 > upstream-long.json
```

The driver stages requests once in a private temporary file. It checks free space before every write and syncs the file before starting either server. Each batch uses S2 when it fits the unused tail of its request buffer, or the original bytes otherwise. The driver rejects extra or missing lines. It removes the staged file on exit.

The report includes `input.staged_bytes` and the number of `input.s2_batches` when present. The staged file is outside the database footprint. Both servers receive the original uncompressed JSON. File reads, decompression and batch digest checks take place on the driver during replay after priming. Compare runs using the same staging method and inspect generator stalls. Leave room for the temporary file, the larger of the two databases during ingestion and the free space reserve. Staging size depends on the input and batch size. With the pinned 25M-row corpus and 2,000 rows per batch, 23,180,924,243 input bytes occupied 3,769,105,525 bytes in the temporary replay file.

## Input identity

The fleet has 125 hosts and 40 apps. Eight generators seeded 1 through 8 share a fleet seeded 1. Output is interleaved round-robin with timestamps starting at `2024-01-02T00:00:00.000123Z` and increasing by 1 ms. The logical time grid makes every event distinguishable without inserting any extra field. Requests use JSON Lines with `_stream_fields=host,app`, `_msg_field=message` and `_time_field=timestamp`. Senders run concurrently so HTTP arrival order can differ. No failed write is retried.

The driver reads the requested prefix of the file, indexes its byte ranges, computes expected answers, then checks each batch digest again before sending. Each writer reserves two bounded buffers and primes one request before timing. File reads and hashing during replay can limit throughput. Check the reported waits and compare the per-arm batch fingerprints. The independent `input_sha256` covers the exact prefix, including newlines. The driver reports `verified_generator_revision` only for a matching known prefix.

| Rows | Input SHA-256 |
| ---: | --- |
| 64,000 | `63d32992a655b319ba15ce0f1813f357b0b42b0f49754d44aedc42c063e13ebd` |
| 1,200,000 | `875a5df49fe3692635dc3bdeca1844f81e4f2bb86f764a6519b24cc02a7ccf98` |
| 4,800,000 | `3f950a5daa88588482e271d7b50fbadc5a11d3028a4c2dc8321d42b995109ae9` |
| 25,000,000 | `487dc849445cabbe3db7f9ce645b49f1c04283cd633d1a3ada24b64f7641f8dc` |

## Reads and integrity

All windows end half a millisecond after the final event. The first pass runs in this order after one process restart. Earlier queries can populate caches for later queries, and the OS file cache remains warm. Each subsequent pass shuffles the six requests with a fixed seed. Each sample covers the complete HTTP response. Answer validation runs outside that timer. Treat high percentiles from small samples as descriptive.

| Request | Window | Checked answer |
| --- | --- | --- |
| Recent errors | 5 min | Up to 100 latest error events in timestamp order |
| Errors by app | 1 hour | All app counts, independent of group order |
| One app's errors | 1 hour | Exact count for the first source app selected by stream label |
| Absent phrase | 24 hours | Zero matches for the upstream needle |
| Common word | 1 hour | Up to 100 latest messages containing the word `program` |
| Minute buckets | 1 hour | Every minute and its event count |

The driver checks complete returned events against the input, renames time and message fields according to the insert parameters, and requires the reconstructed stream and a nonempty engine-specific stream ID. It also checks total rows, distinct streams, every timestamp against a bit set, and five full records spread across the input. A missing, duplicate or off-grid event fails the run. Clean restart coverage does not prove power-loss durability or every value of every field.
