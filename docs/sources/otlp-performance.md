# OTLP log ingestion performance

The [OTLP HTTP and gRPC receivers](telemetry.md) share one mapper. Eligible multi-record exports can write directly to the same [packed batch format as JSON Lines](packed-json.md). No sender change is required.

## How the receiver handles repeated data

The receiver prepares [resource and scope fields](../../internal/logdata/otlp_packed.go) once per scope. A record starts from these fields, then applies body attributes, log attributes and canonical record fields in the same order as the ordinary mapper. Repeated keys update their prior slot. A later record starts again from its scope template, including any previously shadowed values.

- With the default stream selection, labels come from the resource plus the current event name. An explicit `VL-Stream-Fields` header or `_stream_fields` query parameter selects visible fields. The receiver checks their values before reusing the resource's canonical labels. It caches at most one ordinary stream and one event-specific stream per resource, up to 4 KiB apiece.
- Both prefix modes use the [same field mapper](../../internal/ingest/otlp_fields.go). Scalar attributes are formatted directly as text. Values inside arrays keep their JSON types. The generated protobuf and JSON decoders remain authoritative. OTLP JSON's hexadecimal trace and span IDs are validated separately from base64 bytes attributes.
- The receiver tracks at most 4,096 distinct names per export and supports up to 32 stream selectors on the packed path. Exceeding the name budget switches the current row to ordinary mapping. Single-record exports, custom message fields, reserved stream selectors, field transformations, forced write policies, debug and preview use the ordinary path.
- The same limits, arrival clock, partial-success counts and storage error handling apply to both paths. A change of representation does not split a batch. The receiver flushes at 1,024 accepted rows or 4 MiB of normalized data, and rejects entries over 2 MiB.

## Measurements

[BenchmarkOTLPReceiver](../../internal/ingest/otlp_benchmark_test.go) uses synthetic data and in-memory counting sinks. Each timed iteration verifies the tenant and checks the response. Total accepted events are checked after the loop. The benchmark excludes storage, indexing, disk sync and external network latency.

- **Collector** mirrors the field layout and explicit `service.name` stream selector of the [file-log Collector example](../../tests/senders/config/otelcol.yaml). Each export contains four resource groups of 128 events, with observed timestamps, string messages and log attributes.
- **SDK** adds trace and span IDs, nanosecond event timestamps, severity, boolean fields, integers beyond the exact range of a float64, and resource metadata. **Policy** uses that workload with an ignored field and a trusted, pinned dimension.
- **Structured** cycles through three records from the [Collector capture](../../internal/ingest/testdata/telemetry/collector.pb) in a shared scope, changing timestamps. They include structured bodies, nested arrays, bytes and conflicting labels. **Single** sends one event. Each other OTLP request contains 512 events.
- **Export** calls the gRPC method directly on decoded requests, including metadata and size checks. **GRPC** uses the generated client and server over an in-memory gRPC connection, with protobuf encoding and decoding. **HTTPProto**, **HTTPGzip** and **HTTPJSON** use the HTTP handler with protobuf, gzip-compressed protobuf and OTLP JSON respectively.
- **Service / Packed** and **Wide / Packed** are 1,000-event JSON Lines controls for the shared batch machinery. See the [JSON Lines generator](performance.md#what-was-measured) for their shapes.

The following are medians of six runs on an Apple M6 with macOS arm64 and Go 1.26.12. The two binaries use the same snapshot at `fd93ff3`, with the OTLP benchmark added to both and the new receiver files from `59980ae` overlaid on the candidate. The order alternated between runs. Each sub-benchmark used one Go CPU for 300 ms. The CPU was shared with other processes. Ratios divide the two throughput medians. Byte and allocation counts are rounded per request.

| Workload / transport | Baseline rows/s | Candidate rows/s | Ratio | Allocated bytes | Allocations |
| --- | ---: | ---: | ---: | ---: | ---: |
| Collector / Export | 700,878 | 2,080,810 | 2.97× | 569,548 → 139,277 | 5,709 → 603 |
| Collector / GRPC | 415,198 | 604,268 | 1.46× | 1,040,766 → 608,308 | 16,706 → 11,600 |
| Collector / HTTPGzip | 499,726 | 852,507 | 1.71× | 1,208,168 → 778,049 | 16,653 → 11,548 |
| Collector / HTTPJSON | 68,510 | 84,625 | 1.24× | 3,551,423 → 2,629,707 | 46,627 → 32,817 |
| Collector / HTTPProto | 460,844 | 810,778 | 1.76× | 1,159,940 → 729,793 | 16,595 → 11,489 |
| SDK / Export | 310,824 | 916,560 | 2.95× | 1,352,890 → 511,409 | 9,886 → 2,212 |
| SDK / GRPC | 183,344 | 283,949 | 1.55× | 2,257,217 → 1,409,272 | 32,369 → 24,694 |
| SDK / HTTPGzip | 215,710 | 388,864 | 1.80× | 2,589,304 → 1,747,807 | 32,310 → 24,636 |
| SDK / HTTPJSON | 27,502 | 32,618 | 1.19× | 8,435,688 → 6,512,634 | 112,803 → 92,326 |
| SDK / HTTPProto | 213,754 | 410,342 | 1.92× | 2,537,766 → 1,696,263 | 32,260 → 24,586 |
| Structured / Export | 437,676 | 995,492 | 2.27× | 946,754 → 446,876 | 8,773 → 3,356 |
| Structured / GRPC | 226,941 | 303,108 | 1.34× | 1,718,500 → 1,215,071 | 27,943 → 22,525 |
| Structured / HTTPProto | 290,774 | 474,112 | 1.63× | 1,896,533 → 1,396,648 | 27,831 → 22,414 |
| Policy / HTTPProto | 192,916 | 198,540 | 1.03× | 3,324,318 → 3,273,601 | 36,448 → 32,822 |
| Single / HTTPProto | 134,300 | 136,583 | 1.02× | 12,056 → 12,024 | 116 → 111 |
| Service / Packed | 2,397,334 | 2,410,276 | 1.01× | 346,701 → 346,733 | 94 → 94 |
| Wide / Packed | 606,990 | 610,548 | 1.01× | 922,316 → 922,348 | 404 → 404 |

The candidate's `packed%` counter was 100% for Collector, SDK and Structured, and zero for Policy and Single. The HTTP protobuf receiver gained 1.63× to 1.92× across the three batched shapes. The gRPC gains ranged from 1.34× to 1.55×. The smaller improvements for HTTP JSON reflect the cost of decoding the complete JSON envelope. Both JSON Lines controls retained the same allocation count. Differences near 1% can be normal measurement noise.

A separate two-second CPU profile of the baseline SDK Export case attributed 43% of samples to normalization, including 15% in stream identity generation. The corresponding allocation profile attributed 38% of sampled object allocations to the generic OTLP value conversion. These percentages describe the decoded-request test only.

## Reproduce the paired run

Run from the repository root with Go and Python 3. Both test binaries use a disposable copy to keep unrelated changes out of the measurement. The commands require both commits locally.

```sh
export GOMAXPROCS=2
D=$(mktemp -d)
mkdir "$D/src"
git archive fd93ff3 | tar -x -C "$D/src"
git archive 59980ae internal/ingest/otlp_benchmark_test.go | tar -x -C "$D/src"
(cd "$D/src" && go test -p 1 -c -o "$D/baseline" ./internal/ingest)
git archive 59980ae internal/ingest/batch.go internal/ingest/jsonline.go \
  'internal/ingest/otlp*.go' internal/logdata/json_packed.go \
  internal/logdata/otlp_packed.go internal/logdata/packed_builder.go |
  tar -x -C "$D/src"
(cd "$D/src" && go test -p 1 -c -o "$D/candidate" ./internal/ingest)
(
cd "$D/src/internal/ingest"
for i in 1 2 3 4 5 6; do
  case "$i" in
    1|3|5) set -- baseline candidate ;;
    *) set -- candidate baseline ;;
  esac
  for version in "$@"; do
    "$D/$version" -test.run '^$' -test.cpu 1 -test.benchmem \
      -test.bench '^BenchmarkOTLPReceiver$' \
      -test.benchtime=300ms > "$D/b.$version.$i"
    "$D/$version" -test.run '^$' -test.cpu 1 -test.benchmem \
      -test.bench '^BenchmarkJSONLinePacked$/(Service|Wide)$/^Packed$' \
      -test.benchtime=300ms >> "$D/b.$version.$i"
  done
done
)
python3 - "$D" <<'PY'
import collections, pathlib, statistics, sys
data = collections.defaultdict(list)
for path in pathlib.Path(sys.argv[1]).glob("b.*.*"):
    version = path.name.split(".")[1]
    for line in path.read_text().splitlines():
        if not line.startswith("Benchmark"):
            continue
        tokens = line.split()
        name = tokens[0].split("/",1)[1].replace("/", " / ")
        data[name, version].append([
            float(tokens[tokens.index(metric)-1])
            for metric in ("rows/s", "B/op", "allocs/op")
        ])
def medians(name, version):
    series = data[name, version]
    assert len(series) == 6, name
    return [statistics.median(values) for values in zip(*series)]
for name in sorted({item[0] for item in data}):
    a = medians(name,"baseline")
    b = medians(name,"candidate")
    print(f"| {name} | {a[0]:,.0f} | {b[0]:,.0f} | {b[0]/a[0]:.2f}× | "
          f"{a[1]:,.0f} → {b[1]:,.0f} | {a[2]:,.0f} → {b[2]:,.0f} |")
PY
```

## Verification

[Transport tests](../../internal/ingest/otlp_packed_test.go) compare ordinary and packed rows, order, normalized byte totals, request clocks, tenant headers, partial success, failures and retained data after later batches. They include 96 changing scopes, 1,024-row boundaries, the normalized byte limit and name exhaustion. The [differential fuzzers](../../internal/ingest/otlp_fuzz_test.go) compare protobuf exports against ordinary normalization and OTLP JSON records against the previous map-based ID conversion. One local minute per fuzzer completed 359,727 and 420,150 executions respectively without a mismatch. Counts include repeated inputs and vary by corpus.

```sh
go test -p 1 -race -count=1 ./internal/logdata ./internal/ingest
go vet ./internal/logdata ./internal/ingest
for name in FuzzOTLPPacked FuzzOTLPRecordIDs; do
  go test -p 1 -run '^$' -fuzz "^$name$" -parallel 1 \
    -fuzztime 60s -fuzzminimizetime 100ms ./internal/ingest
done
```

The performance tests use synthetic exports and captured records. The [released sender matrix](clients.md) describes separate live client checks.
