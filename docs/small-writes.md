# Synchronous small writes

[Raw measurements](measurements/2c94398/) · [Replay driver](../tests/performance/small_writes.py) · [Admission limits](operations.md)

The benefit comes from overlapping requests. A client sending one row and waiting for the response still pays for a disk sync on every request. If latency permits, send [multiple rows per request](portability.md#batch-size-on-24000-loghub-messages). Independent producers can also write concurrently. Keep the default synced storage when acknowledged rows must survive a server crash.

## What changes

- A single in-window row skips building and sorting a map of days. It uses the same size checks, WAL encoding and commit path as a batch.
- When all default insert slots are busy, up to 32 small local JSON Lines requests can move from parsing to waiting for commit. The original limit still applies to parsing. No extra goroutines or background acknowledgments are involved. A positive `-maxConcurrentInserts` keeps its hard limit.
- The existing group commit queue uses recent same-day overlap and the previous commit duration. When the previous commit took at least 3 ms and a group starts its wait with at most 16 KiB, the leader can wait up to 1.2 ms instead of 0.6 ms for peers. The group wakes early at its target. A first request or a serial workload has no intentional wait. A burst followed by a lone request can incur the extra wait.

Each transaction still has its own sequence number and checksum. The writer appends frames and calls the same file sync before publishing rows and completing requests. A failed sync returns an error. The on-disk format and recovery logic are unchanged.

## Single-row HTTP results

Arrows show the merged baseline followed by the proposed build. Both used GOMAXPROCS=4 and automatic admission. Ratios use unrounded rates. At 64 writers the mean number of transactions per sync rose from 7.8 to 29.4 on Linux and from 8.0 to 30.4 on macOS in the trials that recorded WAL metrics.

| Writers | Linux requests/s | Ratio | Linux p95, ms | macOS requests/s | Ratio | macOS p95, ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 122 → 119 | 0.98× | 9.5 → 9.6 | 277 → 273 | 0.98× | 4.1 → 4.1 |
| 4 | 381 → 404 | 1.06× | 18.9 → 11.3 | 903 → 937 | 1.04× | 5.8 → 5.5 |
| 8 | 583 → 663 | 1.14× | 20.6 → 19.6 | 1,426 → 1,540 | 1.08× | 8.6 → 7.6 |
| 16 | 891 → 1,290 | 1.45× | 23.3 → 19.2 | 2,148 → 2,474 | 1.15× | 8.5 → 10.0 |
| 32 | 1,146 → 3,051 | 2.66× | 38.8 → 14.9 | 2,206 → 4,526 | 2.05× | 17.1 → 10.2 |
| 64 | 806 → 3,104 | 3.85× | 141.8 → 38.8 | 2,290 → 6,944 | 3.03× | 31.5 → 13.8 |

Rates are the median of four trials, in requests/s. Each request contains one nested JSON event. Tail latency is the median of the four per-trial p95s. A shared host and short runs make small differences noisy. The same disk backs the VM and the Mac. Absolute rates depend on storage and the client's ability to keep requests in flight.

## Controls and recovery

| GOMAXPROCS | Writers | Rows per POST | Limit | Linux requests/s | macOS requests/s |
| ---: | ---: | ---: | --- | ---: | ---: |
| 1 | 16 | 1 | auto | 270 → 1,245 | 351 → 456 |
| 4 | 32 | 4 | auto | 1,242 → 2,324 | 2,186 → 4,384 |
| 4 | 32 | 32 | auto | 892 → 824 | 1,829 → 1,949 |
| 4 | 16 | 1 | 8 | 1,080 → 1,068 | 2,094 → 2,110 |

The 32-row bodies exceeded the 4 KiB threshold. They ran 8% slower on Linux and 7% faster on macOS. With the explicit limit of eight, both builds averaged 7.8 transactions per sync on Linux. A serial writer saw no throughput gain, even though median preparation time on macOS fell from 408 to 339 ns and allocations fell from ten to six per row before the disk check.

- The [Linux](measurements/2c94398/linux.jsonl) and [macOS](measurements/2c94398/darwin.jsonl) tables cover 160 fresh stores and 1,009,664 recovered rows across both builds. Half the trials killed the server after the final response with no intervening flush or metrics request. The others checked WAL counters and shut down cleanly. All normalized fields and duplicate counts matched after restart. A separate [macOS run overlapping VM activity](measurements/2c94398/darwin-overlap.jsonl) is excluded from the tables.
- In [12 Linux](measurements/2c94398/linux-inflight.jsonl) and [12 macOS](measurements/2c94398/darwin-inflight.jsonl) process kills during active writes, the new build recovered all 18,449 acknowledged events exactly once. Another 60 attempted events survived without a confirmed response. Retrying ambiguous writes can still produce duplicates. Process kills leave the host and disk cache running and do not test physical power loss.
- The candidate also passed all 61 synthetic [portability cases](portability.md) on each OS with 152,876 valid rows and 34 reported skips per system.

## Reproduce

The comparison uses the server from [dec223c](https://github.com/louis-co/virtue-logs/commit/dec223c5972e962a5e2a10ec7a7f7cbb91ec06dc) and the changes in 2c94398, on an Apple M6 with 16 GiB RAM. Builds used Go 1.27.5 with CGO disabled. macOS 27 arm64 used local APFS. Alpine Linux 3.22.8 arm64 ran kernel 6.12.123 in an Apple Virtualization guest with four vCPUs, 6 GiB and an ext4 virtual disk.

The measured candidate binaries were built before commit, and the Linux baseline used a Go source overlay for the original code. Build each revision in a separate clean checkout with `CGO_ENABLED=0 go build -trimpath -o /path/to/output ./cmd/open-vlogs`. From the checkout containing the new driver run the following.

```sh
python3 -B tests/performance/small_writes.py --base /path/to/base \
  --candidate /path/to/candidate --runs 4 > small-writes.jsonl
python3 -B tests/performance/inflight.py --binary /path/to/candidate
python3 -B tests/performance/portability.py --binary /path/to/candidate
go test -race ./internal/admission ./internal/ingest ./internal/store ./internal/app
go test -run '^$' -bench '^BenchmarkPrepareSingleRow$' -benchmem ./internal/store
```

Each trial starts with a new store. The client reuses a connection per writer, sends the same prebuilt request bodies to each build, and alternates build order. The timer includes client startup, sending the requests and checking HTTP status and both receipt counts. Restart and readback happen outside the timer. Each trial sends the larger of 256 requests and 48 per writer. The driver records the executable and input hashes. Compare rates within the same environment and configuration. To reproduce the baseline microbenchmark, copy the new `internal/store/small_write_test.go` into the baseline checkout first. The Go microbenchmark stops at the free-space check and isolates preparation overhead from disk time.
