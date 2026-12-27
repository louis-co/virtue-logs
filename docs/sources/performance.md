# JSON ingestion performance

This study measures the ordinary row decoder at `7973c8a` inside the Open VLogs HTTP handler. See the [packed JSON Lines study](packed-json.md) for the newer batch format and the [earlier decoder study](json-performance.md) for a different baseline. For timings that include a real HTTP listener, persistence, indexing and queries, use the [whole-server benchmark](../benchmarks.md).

## What was measured

[BenchmarkJSONLineWorkloads](../../internal/ingest/jsonline_workload_test.go) sends 1,000 synthetic records at a time to `/insert/jsonline?_stream_fields=service,region` with tenant headers. Each timed operation constructs a request, routes it through the registered HTTP handler, resolves options, normalizes records, calls a counting sink and checks the HTTP response. The benchmark verifies tenant and total accepted row count. The input is built outside the timed loop and repeated identically across versions.

- **Service** uses eight services, four regions, mixed levels, HTTP statuses, durations, user IDs, distinct trace IDs and sequence numbers. Timestamps are one millisecond apart and shuffled within the request.
- **Sparse** rotates through 200 additional names and sends a nested exception on server errors.
- **Wide** adds 48 nested dimensions, one optional field and request metadata. **WidePlus** doubles the dimension count to 96, crossing the previous scalar decoder's 64-member cutoff.
- **Policy** applies an ignored field, message decolorization, an extra field and an overriding write policy to the service workload.

These shapes follow the [Python generator](../../tests/performance/run.py), using a deterministic Go generator with a different random sequence. The benchmark includes field enforcement but uses no login, network socket, compression, storage, sync or retries. Its sink counts rows in memory. Production requests still follow the same authorization and commit path.

## Local results

Medians of six runs per version on an Apple M6 with macOS arm64 and Go 1.26.12, one Go CPU, 500 ms per sub-benchmark. Each pair alternated which version ran first. Both test binaries used the same source snapshot at `d54d66e` and the same benchmark file. The candidate replaced only the ingestion and log-data files listed below. Other processes could run on the machine. The CPU was not pinned.

| Shape | Baseline rows/s | Candidate rows/s | Throughput ratio | Allocated bytes, before → after | Allocations, before → after |
| --- | ---: | ---: | ---: | ---: | ---: |
| Service | 540,868 | 750,008 | 1.39× | 964,900 → 906,130 | 13,765 → 11,916 |
| Sparse | 507,866 | 705,102 | 1.39× | 990,587 → 931,492 | 14,862 → 12,979 |
| Wide | 119,991 | 230,638 | 1.92× | 5,686,476 → 5,229,640 | 44,750 → 14,520 |
| WidePlus | 26,372 | 139,164 | 5.28× | 32,021,132 → 5,237,864 | 465,349 → 15,958 |
| Policy | 421,478 | 483,597 | 1.15× | 1,071,506 → 1,012,508 | 16,823 → 14,922 |

Allocated bytes and allocation counts are per 1,000-row request. The throughput ratio is candidate median divided by baseline median. These results compare two Open VLogs revisions. The largest jump occurs where the new 128-member scan replaces the previous general decoder.

In the [smaller request tests](../../internal/ingest/jsonline_benchmark_test.go), the median throughput ratios were 1.50× for flat records, 1.41× for nested records and 1.09× for one record per request. The [standalone parser tests](../../internal/logdata/json_benchmark_test.go) ran for 300 ms each, six times on each version. Nested objects took 862 ns before and 864 ns after, and objects with arrays took 3,055 ns before and 3,064 ns after. Both changes were under 1% with identical allocations.

## Why the cost changed

- The scalar scanner collects up to 128 members across eight object levels. Compact offsets and a path stack by nesting depth bound temporary space. Larger or deeper objects, arrays, preserved objects, escaped names and duplicates still go through the general decoder. The scanner threshold does not raise the configured field, line or record size limits.
- Sibling checks hash the entire key and compare bytes on every candidate match. The parser still rejects ambiguous flattened paths. Numbers keep their input spelling. The small-integer shortcut applies only to two ASCII digits with a nonzero leading digit.
- The per-batch cache separates 128 field-name positions from 128 value slots. Reuse requires a byte-for-byte match including the entire parent path. Up to eight slots were checked in the 32-entry stream cache for this study. The current ordinary decoder uses 128 stream slots. Both canonical labels and tenant must match. The combined retained text budget remains 256 KiB.
- The JSON decoder measures user fields as it builds the result. When a transform or unmeasured input requires a field scan, the normalizer counts the transformed values there instead. Message and timestamp remapping subtracts source fields. Forced fields replace prior sizes. The four reserved fields contribute their final values exactly once.

In separate three-second CPU profiles, the wide case spent 10.26% of baseline samples in `Row.Size` including its callees. The revised profile had no samples there. `StringCache.intern` fell from 22.19% to 9.87% of cumulative samples. In WidePlus, the general decoder accounted for 79.73% before and did not appear after. These percentages describe separate sampled profiles and can overlap. They do not predict disk or network costs.

## Reproduce

Run from the repository root. For a quick measurement of your checkout, use the first command. For the paired comparison, use a disposable source copy and run both binaries in the same environment.

```sh
go test -run '^$' -bench '^BenchmarkJSONLineWorkloads$' -cpu 1 \
  -count 6 -benchtime=500ms -benchmem ./internal/ingest
```

```sh
work=$(mktemp -d)
git archive d54d66e | tar -x -C "$work"
git archive 7973c8a internal/ingest/jsonline_workload_test.go | tar -x -C "$work"
(cd "$work" && go test -c -o baseline ./internal/ingest)
git archive 7973c8a internal/ingest/batch.go internal/ingest/jsonline.go \
  internal/logdata/json.go internal/logdata/row.go | tar -x -C "$work"
(cd "$work" && go test -c -o candidate ./internal/ingest)
for i in 1 2 3 4 5 6; do
  case $i in
    1|3|5) set -- baseline candidate ;;
    *) set -- candidate baseline ;;
  esac
  for version in "$@"; do
    "$work/$version" -test.run '^$' -test.cpu 1 -test.benchmem \
      -test.bench '^BenchmarkJSONLine(Workloads|s)$' -test.benchtime=500ms \
      > "$work/$version.$i.txt"
  done
done
grep 'BenchmarkJSONLineWorkloads' "$work"/*.txt
```

For CPU and allocation profiles, use the same binaries and select one shape at a time. Keep these runs separate from timed comparisons. Remove the temporary directory when you finish reviewing it.

```sh
for version in baseline candidate; do
  "$work/$version" -test.run '^$' -test.cpu 1 -test.benchtime=3s \
    -test.bench '^BenchmarkJSONLineWorkloads$/^Wide$' \
    -test.cpuprofile="$work/$version.cpu" -test.memprofile="$work/$version.mem"
  go tool pprof -top "$work/$version" "$work/$version.cpu"
  go tool pprof -top -alloc_objects "$work/$version" "$work/$version.mem"
done
```

## Correctness checks

```sh
go test -race -count=1 ./internal/logdata ./internal/ingest ./internal/collector ./internal/app
go test -run '^$' -fuzz '^FuzzFlattenJSON$' -parallel 3 -fuzztime 120s ./internal/logdata
go test -run '^$' -fuzz '^FuzzJSONAccounting$' -parallel 2 -fuzztime 90s ./internal/ingest
```

[Decoder tests](../../internal/logdata/json_differential_test.go) compare results with Go's `encoding/json` using `UseNumber`. [Cache tests](../../internal/logdata/stringcache_test.go) vary tenants, stream membership, Unicode paths and field order. [Accounting tests](../../internal/ingest/jsonline_accounting_test.go) compare normalized byte counts against a fresh full row scan. They cover the 2 MiB row limit, the 4 MiB flush boundary, cancellation and storage failures.

The final local fuzz runs completed 10,243,299 decoder executions and 470,069 accounting executions without a mismatch. These counts include repeated inputs. They vary with the machine, seed corpus and test time.

For an optional cross-check, provide a local VictoriaLogs executable. The test process uses a private loopback listener and temporary storage.

```sh
OPEN_VLOGS_TEST_REFERENCE_BINARY=/path/to/victoria-logs-prod \
  go test -race -count=1 -run 'Test(JSONLinesBatchReference|JSONReferenceCompatibility|LokiOTLPReferenceCompatibility|NativeReferenceReceiver)$' ./internal/ingest
```

VictoriaLogs v1.56.0 passed the 17 JSON sender cases, the 1,100-event gzip request across a batch boundary, the common Loki and OTLP fixtures and the native receiver comparison. The [released collector matrix](clients.md) records previous end-to-end runs. This study replayed fixtures and did not relaunch all collectors.
