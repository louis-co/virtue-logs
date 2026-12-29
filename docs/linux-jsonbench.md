# One million Bluesky events on Linux

The [original macOS comparison](upstream-benchmark.md) used generated structured logs. This replay uses the first public [JSONBench Bluesky shard](https://github.com/ClickHouse/JSONBench/tree/e63711f32fe8f15f47125c0aca755c40e3dd9c52) and its five VictoriaLogs queries. It measures one dataset size on a shared host. The request batching, warmup and timing rules below are specific to this test.

[Raw runs and hashes](measurements/04a91e9/linux-jsonbench.jsonl) · [Replay driver](../tests/performance/canonical/jsonbench.py)

## What changed

The launch build expanded a packed batch into maps when it encountered an array of objects. [PR #4](https://github.com/louis-co/virtue-logs/pull/4) decodes just the complex array and keeps the surrounding events packed. This cuts work in the parser and lets storage consume the compact batch directly. The [packed writer](sources/packed-json.md) still validates keys, preserves number spelling and copies normalized values into storage-owned buffers.

Median acknowledged throughput rose 57% over the launch build. VictoriaLogs ingested faster and used about 4% less disk than the patched build. Virtue used less peak memory during ingestion and more in the separate query process.

| Median of three fresh stores | Virtue 005d070 | Virtue 04a91e9 | VictoriaLogs v1.57.0 |
| --- | ---: | ---: | ---: |
| Rows/s through last HTTP success | 183,789 | 288,424 | 464,756 |
| Rows/s through flush and shutdown | 182,146 | 281,942 | 385,821 |
| Ingest process CPU seconds | 6.239 | 2.323 | 4.382 |
| Ingest peak RSS, MB | 189.2 | 122.3 | 375.2 |
| Data directory after shutdown, MB | 125.6 | 125.7 | 121.0 |
| Readback peak RSS, MB | 166.0 | 166.1 | 111.3 |

Each server used its default acknowledgement policy. Virtue syncs the local write-ahead log before acknowledging accepted rows. The two servers can have different amounts of work outstanding at the last HTTP response. The second throughput row includes the explicit flush and clean exit. Neither row measures crash recovery or a sustained ingestion ceiling.

## Warm queries

Every process reopened its own store and returned exactly 1,000,000 rows in the count check. All nine runs returned matching result sets for [Q1–Q5](https://github.com/ClickHouse/JSONBench/blob/e63711f32fe8f15f47125c0aca755c40e3dd9c52/victorialogs/queries.logsql). The driver compares all fields and duplicate multiplicities after sorting result rows. It does not check output ordering or independently verify the full contents of each event.

| Median latency, ms | Virtue 005d070 | Virtue 04a91e9 | VictoriaLogs v1.57.0 |
| --- | ---: | ---: | ---: |
| Q1 · Events by collection | 0.184 | 0.194 | 0.348 |
| Q2 · Creations and distinct authors | 38.447 | 37.106 | 45.100 |
| Q3 · Feed activity by hour | 3.586 | 3.557 | 7.889 |
| Q4 · First three posting authors | 21.701 | 20.984 | 17.125 |
| Q5 · Three longest posting spans | 9.862 | 9.493 | 22.963 |

Each query ran once to warm up, followed by five timed requests per run in fixed query order. Values are medians across 15 loopback measurements including body transfer and excluding client JSON decoding. The OS page cache stayed warm. A sub-millisecond result can be sensitive to loopback overhead and scheduling.

## Environment and method

- Alpine Linux 3.22.8, kernel 6.12.123-0-virt, arm64, Python 3.12.16, four virtual CPUs and 6 GiB RAM under Apple Virtualization on an Apple M6. The guest used ext4 on a virtual block device. The host was shared with other work. Absolute rates and sync costs can differ substantially on other disks.
- Go 1.27.5 for both Virtue builds. The reference is the released Linux arm64 VictoriaLogs v1.57.0 binary. Each server used `GOMAXPROCS=2`, a 20-year retention period and a five-second flush interval. Only one server ran at a time. Each engine ran first, second and third once.
- The Python driver held 480,778,277 uncompressed bytes in memory before timing. Four writers sent 5,000 original lines per POST with `_time_field=time_us` and `_stream_fields=kind,commit.collection,commit.operation`. It rejected responses reporting skipped lines. No events were rewritten.
- RSS is the server's Linux VmHWM read immediately before SIGINT. It excludes the Python driver and can miss a higher peak during shutdown. CPU includes shutdown. Disk is the sum of regular file lengths after clean exit. MB means 1,000,000 bytes. The second process includes startup, the count check and all queries.

## Reproduce

Run from this repository with the [Linux RSS fix](https://github.com/louis-co/virtue-logs/pull/5), Python 3.11 or newer, Git, Go and a trusted local VictoriaLogs v1.57.0 binary. The driver verifies the compressed shard and query file hashes. The two Virtue revisions must be available locally. If the patched commit is absent, fetch it with `git fetch origin pull/4/head`.

```sh
set -eu
work=$(mktemp -d)
for revision in 005d070673dca5cecc6bd96f3af69e43258c1a7d 04a91e9e00118fef348382e6ff8f973c43fd6157; do
  git worktree add --detach "$work/src" "$revision"
  (cd "$work/src" && CGO_ENABLED=0 go build -trimpath -o "$work/$revision" ./cmd/open-vlogs)
  git worktree remove "$work/src"
done
curl -fL https://clickhouse-public-datasets.s3.amazonaws.com/bluesky/file_0001.json.gz -o "$work/events.gz"
curl -fL https://raw.githubusercontent.com/ClickHouse/JSONBench/e63711f32fe8f15f47125c0aca755c40e3dd9c52/victorialogs/queries.logsql -o "$work/queries.logsql"
python3 tests/performance/canonical/jsonbench.py \
  --data "$work/events.gz" --queries "$work/queries.logsql" \
  --baseline "$work/005d070673dca5cecc6bd96f3af69e43258c1a7d" \
  --candidate "$work/04a91e9e00118fef348382e6ff8f973c43fd6157" \
  --reference "$OPEN_VLOGS_TEST_REFERENCE_BINARY" > "$work/results.jsonl"
```

Use the output only if the driver exits successfully. The first JSON line describes the workload. The next nine contain the binary identities, timing samples, byte counts and result digests. Divide 1,000,000 by `ack_s` or `shutdown_s` for the two rates.
