# What survived restart and what slowed ingestion

[Measurements](measurements/d7f0588/) · [Server revision](https://github.com/louis-co/virtue-logs/commit/d7f058831a52603c23fe2d81bce948997f2d6ff7) · [Executable hashes](measurements/d7f0588/binaries.json) · [Repeat the tests](#repeat-the-tests)

All **358 restart cases** matched the expected values and duplicate counts. The largest performance gap was a single writer sending one event per request. With synchronous acknowledgments, Virtue handled about 125 such requests/s on the Linux VM and 258 on macOS. Batching made a large difference on both.

## Where the server ran

All runs used one Apple M6 host with 16 GiB of RAM and Go 1.27.5. The guests used Apple Virtualization. Virtual disks share the host's physical storage. These numbers cannot isolate an OS effect or predict performance on a dedicated server.

| Environment | Storage | Cases | Valid rows checked |
| --- | --- | ---: | ---: |
| [macOS 27 arm64](measurements/d7f0588/darwin-schema.jsonl) | APFS | 65 | 248,876 |
| [Alpine Linux arm64, 4 vCPUs, 6 GiB](measurements/d7f0588/linux-schema.jsonl) | ext4 | 65 | 248,876 |
| [Alpine Linux arm64, 1 vCPU, 1 GiB](measurements/d7f0588/linux-limited-schema.jsonl) | ext4 | 65 | 248,876 |
| [FreeBSD 14.4 arm64, 4 vCPUs, 3 GiB](measurements/d7f0588/freebsd-schema.jsonl) | UFS | 65 | 248,876 |
| [Linux, small and boundary profiles](measurements/d7f0588/linux-ram-schema.jsonl) | tmpfs | 26 | 98,870 |
| Linux, six emulated CPU targets, short burst profile | ext4 | 72 | 6,816 |

Linux used Alpine 3.22.8 with kernel 6.12.123-0-virt. The 1 GiB guest ran the server with GOMEMLIMIT=96MiB, GOGC=100, at most two concurrent inserts and one concurrent search. The Go memory target is soft. The six emulated Linux builds were amd64, 386, arm (GOARM=5), s390x, ppc64le and riscv64. QEMU 10 user mode ran each server on the arm64 guest kernel. Use the emulated results for correctness only.

The server compiled for all nine [release targets](build.md), plus freebsd-arm64, linux-ppc64le and linux-riscv64. Darwin, FreeBSD and OpenBSD on amd64 were compile-only. **Windows amd64 failed to build** because storage uses Unix-specific file and disk APIs in `internal/store/orphan.go` and `space_other.go`. This experiment covers the server executable. It does not certify release bundles or native execution on other hardware.

## What the restart checks cover

The [driver](../tests/performance/portability.py) starts a fresh store per case. It checks the HTTP status and both row-count headers on 15,893 requests, then reopens each store with partial responses disabled. It compares a multiset of SHA-256 hashes of normalized rows, including timestamps, stream labels and repeated identical events. It checks the generated stream ID's length only. The 1,101,190 expected rows include intentional duplicates. All 290 malformed lines were reported skipped, and neighboring valid rows survived.

| Profile | GOMAXPROCS | Writers | Valid rows per full POST | Exit | Variation |
| --- | ---: | ---: | ---: | --- | --- |
| serial | 1 | 1 | 1 | clean | Single events |
| small | 1 | 1 | 31 | clean | gzip, 16 MiB memory setting, 256 KiB hot buffer |
| burst | 4 | 8 | 257 | SIGKILL | Concurrent uncompressed writes |
| boundary | 2 | 2 | 1,025 | SIGKILL | gzip, one bad line per POST, compressed buffer disabled |
| buffered | 2 | 4 | 128 | clean | Buffered acknowledgments |
| evolution | 2 | 4 | 333 | SIGKILL | gzip, 50,000 rows with changing keys and value types |

Twelve fixtures exercise flat records, nested arrays of objects, Unicode and escapes, changing keys, 164 extra fields, 13 levels of nesting, unique streams, mixed types, large integers, unordered timestamps in five formats, 64 KiB messages and duplicate rows. The evolving fixture uses custom timestamp and message fields. Four profiles also replay [Loghub](https://github.com/logpai/loghub/tree/dd61d0952749ee7963bde24220d1be5ede023033) messages.

In 193 cases the driver killed the server after the last successful response, before requesting a flush. This tests process failure with the OS still running. It cannot establish power-loss safety, retry idempotency or buffered crash durability. The correctness driver opens a connection per request. Its timings include that overhead.

## Batch size on 24,000 Loghub messages

Each source contributes 2,000 original messages. Only the message text comes from Loghub. The driver adds source, sequence and timestamp fields. These are twelve message sources with one JSON envelope. The input digest was identical across both systems and engines.

Each cell shows **thousands of rows/s through the last HTTP response / through forced flush and clean exit**. Each rate is the arithmetic mean of two short trials with reversed engine order, fresh stores and GOMAXPROCS=2. The [timing driver](../tests/performance/loghub.py) reuses HTTP connections and verifies every row after restart. Virtue syncs its WAL before acknowledgment. VictoriaLogs v1.57.0 used its defaults. Their responses can leave different amounts of outstanding work.

| Batch | Writers | Linux Virtue | Linux VictoriaLogs | macOS Virtue | macOS VictoriaLogs |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 1 | 8 / 8 | 268 / 106 | 17 / 16 | 323 / 139 |
| 64 | 4 | 33 / 31 | 361 / 121 | 65 / 58 | 512 / 158 |
| 512 | 1 | 64 / 57 | 410 / 133 | 130 / 111 | 631 / 171 |
| 512 | 4 | 175 / 132 | 471 / 144 | 356 / 253 | 637 / 182 |
| 2,048 | 1 | 114 / 94 | 388 / 147 | 224 / 175 | 555 / 176 |
| 2,048 | 4 | 257 / 175 | 405 / 134 | 481 / 306 | 640 / 191 |

VictoriaLogs acknowledged faster in every configuration above. At 2,048 rows and four writers, Virtue completed flush and shutdown sooner on both systems. This short replay includes fixed shutdown costs and cannot measure sustained capacity. See the individual [Linux](measurements/d7f0588/linux-loghub.jsonl) and [macOS](measurements/d7f0588/darwin-loghub.jsonl) runs.

## One array of objects per thousand records

The [parser benchmark](../internal/ingest/jsonline_arrays_benchmark_test.go) sends the same 1,000-record batch with an optional array at index 0, 500 or 999. It measures the HTTP handler with in-memory write callbacks, excluding storage. Every run delivered 100% of rows through the packed writer. Median rates over five 500 ms trials with GOMAXPROCS=2 were within 5% of the baseline.

| Million rows/s | No array | First | Middle | Last |
| --- | ---: | ---: | ---: | ---: |
| [Linux](measurements/d7f0588/linux-arrays.txt) | 3.67 | 3.74 | 3.76 | 3.69 |
| [macOS](measurements/d7f0588/darwin-arrays.txt) | 4.25 | 4.06 | 4.12 | 4.13 |

## Other workloads

- **Service, wide and sparse events** covered eight combinations of schema, batch, concurrency and GOMAXPROCS. The [Linux](measurements/d7f0588/linux-paired.jsonl) and [macOS](measurements/d7f0588/darwin-paired.jsonl) reports contain 96 engine runs totaling 6,124,800 rows, including Virtue buffered and both default configurations. Each run checks eight queries after restart. For single-event service writes, the two-trial means in rows/s were 125 (sync), 5,767 (buffered) and 5,795 (VictoriaLogs) on Linux, and 258, 7,155 and 6,588 on macOS. Buffered mode can lose acknowledged rows on a crash. On wide records at eight writers and 1,000 rows per request, synchronous Virtue averaged 221k rows/s on Linux and 421k on macOS against 198k and 195k for VictoriaLogs.
- **Kubernetes, Jetstream and web analytics** each used 20,000 generated events. Both engines passed all 24 query checks on each system. Virtue had lower median warm latency on 24 of 24 queries on [Linux](measurements/d7f0588/linux-canonical.json) and 23 of 24 on [macOS](measurements/d7f0588/darwin-canonical.json), where the numeric hits query took 2.06 times as long. This was a single fixed-order comparison with five warm samples per query. A fresh process leaves the OS page cache intact. See the [larger public JSONBench replay](linux-jsonbench.md) for a different workload.
- **Concurrent reads and writes** used four readers and four writers. All 4,800 reads succeeded across twelve runs, with 1,452 overlapping a write request. Every run verified 60,256 rows after restart. See [Linux A](measurements/d7f0588/linux-mixed-1.json), [Linux B](measurements/d7f0588/linux-mixed-2.json), [macOS A](measurements/d7f0588/darwin-mixed-1.json) and [macOS B](measurements/d7f0588/darwin-mixed-2.json).
- **Additional checks** included 28 [fuzz targets](measurements/d7f0588/fuzz.json) on macOS with four seconds per target and two workers. All 4,111,940 executions completed without a reported failure. The [cluster smoke](../tests/cluster/smoke.py) and [interrupted migration](../tests/cluster/rebalance.py) tests passed on macOS and in the 1 GiB guest. They used loopback networking. The migration resumed 1,254 of 2,064 rows with zero duplicate appends.

## Repeat the tests

Use a disposable directory for outputs. Run from the repository root with Go, Python 3.9+ and a Unix-like OS. Each driver starts its own local servers and deletes the temporary stores. Without Loghub the restart driver runs 61 cases.

```sh
work=$(mktemp -d)
server="$work/open-vlogs"
CGO_ENABLED=0 go build -trimpath -o "$server" ./cmd/open-vlogs
python3 -B tests/performance/portability.py --binary "$server" > "$work/synthetic.jsonl"
go test -run '^$' -bench '^BenchmarkJSONLineArrays$/(Plain1000|ObjectFirst|ObjectMiddle|ObjectLast)$' \
  -benchmem -benchtime=500ms -cpu=2 -count=5 ./internal/ingest
```

For the public messages, fetch the pinned samples to a local directory. The repository stores only measurements and hashes. Check [Loghub's terms](https://github.com/logpai/loghub/tree/dd61d0952749ee7963bde24220d1be5ede023033) before using the data.

```sh
rev=dd61d0952749ee7963bde24220d1be5ede023033
mkdir "$work/loghub"
for source in Android Apache BGL HDFS HPC Hadoop Linux Mac OpenSSH OpenStack Windows Zookeeper
do
  curl -fsSL "https://raw.githubusercontent.com/logpai/loghub/$rev/$source/${source}_2k.log" \
    -o "$work/loghub/$source.log" || exit 1
done
python3 -B tests/performance/portability.py --binary "$server" \
  --loghub "$work/loghub" > "$work/schema.jsonl"
```

Use repeated `--profile` options to select profiles. The tmpfs run set TMPDIR to a 512 MiB tmpfs and selected `--profile small --profile boundary`. The QEMU runs used `--profile burst --smoke` without Loghub. Supply an executable wrapper as the binary for emulators or extra environment settings. The driver starts the server with a clean environment. Use `exec` so signals reach the server directly. For example, the 1 GiB run used this wrapper with an absolute server path.

```sh
#!/bin/sh
export GOMEMLIMIT=96MiB GOGC=100
exec /absolute/path/to/open-vlogs -maxConcurrentInserts=2 -search.maxConcurrentRequests=1 "$@"
```

For the paired runs, point `reference` to a trusted [VictoriaLogs v1.57.0 executable](https://github.com/VictoriaMetrics/VictoriaLogs/releases/tag/v1.57.0) for the current platform. The service, wide and sparse tests use the previous UTC day to stay inside retention. The published runs use December 28, 2026. Compare input hashes within a sweep.

```sh
reference=/absolute/path/to/victoria-logs-prod
python3 -B tests/performance/loghub.py --binary "$server" --reference "$reference" \
  --loghub "$work/loghub" > "$work/loghub.jsonl"
sh tests/performance/paired.sh "$server" "$reference" > "$work/paired.jsonl"
python3 -B tests/performance/canonical/benchmark.py --binary "$server" --reference "$reference" \
  --rows 20000 --runs 5 --batch 512 --writers 4 --cpus 2 > "$work/canonical.json"
go build -o "$work/mixed" ./tests/performance/mixed
for order in 1 2
do
  "$work/mixed" -binary "$server" -reference "$reference" -writers 4 -readers 4 \
    -cpus 2 -queries 400 -duration 3s -rows 60000 -include-buffered \
    -reference-first="$(test "$order" = 2 && echo true || echo false)" > "$work/mixed-$order.json"
done
```
