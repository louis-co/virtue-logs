# Packed JSON Lines ingestion

A receiver with a packed storage writer can ingest ordinary JSON Lines at `/insert/jsonline` without constructing a field map per event. Clients use the [same payloads, tenant headers and field options](json.md). The optimization is internal. No additional wire format or sender configuration is required.

## Which records qualify

The [packer](../../internal/logdata/json_packed.go) scans an entire UTF-8 object and verifies every key. It accepts nested scalar values, different key orders, optional fields, exact numeric spellings, a single `_msg_field`, a single `_time_field` and at most 32 stream field selectors. A previously seen position only saves work when the key bytes, closing quote and parent path all match. Names, including objects and null entries, must be unique after flattening. All names are checked against the 128-byte limit.

- The scalar scanner permits up to 128 members across eight object levels. Each packed batch tracks at most 4,096 distinct paths, including intermediate objects. These are optimization thresholds. The configured line and entry limits still apply.
- Flat arrays can contain any mix of strings, numbers, booleans and nulls. An empty array produces the field value `[]`. A null outside an array still omits the field. The [array scanner](../../internal/logdata/json_arrays.go) validates every element and separator before copying an already canonical value. It compacts whitespace and applies JSON escaping for HTML and Unicode line separators when needed. For arrays containing backslashes it decodes with `UseNumber` and re-encodes the strings, preserving numeric spelling.
- Escaped scalar strings are decoded before timestamp, message and stream selection. The scanner checks the eight single-character escapes and delegates Unicode escapes to Go's `encoding/json`, including replacement of unpaired surrogates. Streams quote decoded strings and array values with the same formatter as ordinary rows. The packer retains up to 64 KiB of normalization scratch space per request. Larger values can use additional temporary memory. Entry and flush limits apply to the normalized result.
- Arrays containing objects or other arrays are decoded individually with `UseNumber` and marshaled back to JSON. This preserves the general decoder's key ordering, duplicate-key handling and number spelling. Neighboring events stay packed without splitting the write.
- Escaped keys, duplicate or empty keys, conflicting aliases, supplied `_stream` or `_stream_id`, preserved subobjects and ambiguous paths use the ordinary decoder. The same applies to forced write policies, debug requests, field transformations and stream selectors that include the final `_msg`. Preview decoding remains separate from writes. When the first line accounts for the declared body length and there is no content-encoding header, the receiver uses the ordinary writer if available.
- The HTTP reader reuses up to eight idle buffers at each of 4, 32, 128 and 256 KiB. This caps idle read-ahead memory at 3,360 KiB. The body length hints at a buffer size and never overrides the configured line limit. A canceled final read skips the pending write. Earlier successful batches stay committed.
- Each batch owns its value bytes and field names. The sender buffer can be reused immediately. For uploads spanning several batches, each accepted line reduces the initial size estimate for the next batch. The dictionary contains names only. The packer preserves the nanosecond timestamp and canonical stream, deferring RFC3339 text formatting and stream-ID calculation. Accounting includes the eventual timestamp length and the 48-byte hexadecimal ID. The ordinary decoder now uses 128 stream slots with the same 256 KiB cap on retained text.
- If an accepted event requires ordinary rows, the [batch handler](../../internal/ingest/batch.go) expands any earlier packed events in order. It flushes at 1,024 accepted events or once normalized bytes reach 4 MiB. The 2 MiB maximum entry size still applies. A failed write stops the batch. Only successfully written rows contribute to accepted-row and byte counters.

## Measured handler cost

[BenchmarkJSONLinePacked](../../internal/ingest/jsonline_packed_benchmark_test.go) compares the **same test binary** with a counting row sink and with a counting packed sink available. Each operation builds the HTTP request, routes it to the registered handler, resolves options, normalizes the body, checks the tenant and resulting write mode, and verifies the response and event count. The input is generated once outside the timer. These measurements exclude sockets, disk, compression, indexing and queries. Use the [whole-server benchmark](../benchmarks.md) for end-to-end comparisons.

Results are the medians of six runs per mode on an Apple M6 with macOS arm64 and Go 1.26.12. Each sub-benchmark used one Go CPU for 500 ms. The order alternated within each pair of runs. Other processes could run on the same machine. Allocation measures are per request, rounded to the nearest byte and allocation.

| Input | Rows/s, ordinary | Rows/s, packed enabled | Ratio | Bytes allocated | Allocations |
| --- | ---: | ---: | ---: | ---: | ---: |
| Service | 765,662 | 2,401,246 | 3.14× | 896,246 → 346,698 | 11,641 → 94 |
| Sparse | 720,074 | 2,012,605 | 2.79× | 921,520 → 386,284 | 12,704 → 512 |
| Wide | 229,660 | 613,259 | 2.67× | 5,219,824 → 922,310 | 14,250 → 404 |
| WidePlus | 138,718 | 373,562 | 2.69× | 5,227,806 → 1,448,793 | 15,670 → 499 |
| Aliases | 744,366 | 2,376,188 | 3.19× | 896,380 → 346,807 | 11,644 → 95 |
| Policy | 492,555 | 496,350 | 1.01× | 1,002,429 → 1,002,420 | 14,643 → 14,644 |
| Pair | 265,270 | 314,658 | 1.19× | 20,608 → 12,784 | 114 → 96 |
| Single | 193,900 | 193,107 | 1.00× | 10,056 → 10,056 | 85 → 85 |

The [service, sparse, wide and wide-plus workloads](performance.md#what-was-measured) each contain 1,000 synthetic events, shuffled times and 32 possible streams. The Aliases case renames the service workload's timestamp and message fields to `@timestamp` and `message`. The Policy case adds transformations and a forced field to the service workload. Pair sends two events and Single sends one. Policy and Single exercise the ordinary path in **both** modes. Small differences for those controls can be normal measurement noise.

## Reproduce

Run these commands from the repository root. The test binary and timing files stay in a disposable directory.

```sh
export GOMAXPROCS=2
work=$(mktemp -d)
go test -p 1 -c -o "$work/ingest.test" ./internal/ingest
for i in 1 2 3 4 5 6; do
  case "$i" in
    1|3|5) set -- Rows Packed ;;
    *) set -- Packed Rows ;;
  esac
  for mode in "$@"; do
    "$work/ingest.test" -test.run '^$' -test.cpu 1 -test.benchmem \
      -test.bench "^BenchmarkJSONLinePacked$/.*/^$mode$" \
      -test.benchtime=500ms > "$work/b.$mode.$i"
  done
done
grep '^BenchmarkJSONLinePacked' "$work"/b.*
```

The following optional step prints the median rows per second, allocated bytes and allocation count for each mode. It uses the Python standard library.

```sh
python3 - "$work" <<'PY'
import collections, pathlib, statistics, sys
samples = collections.defaultdict(list)
for file in pathlib.Path(sys.argv[1]).glob("b.*.*"):
    for line in file.read_text().splitlines():
        if line.startswith("BenchmarkJSONLinePacked/"):
            columns = line.split()
            samples[columns[0]].append([
                float(columns[columns.index(metric)-1])
                for metric in ("rows/s", "B/op", "allocs/op")
            ])
for name, values in sorted(samples.items()):
    assert len(values) == 6, name
    print(name, *(statistics.median(metric) for metric in zip(*values)))
PY
```

[HTTP differential tests](../../internal/ingest/jsonline_packed_test.go) compare complete expanded fields, byte accounting, arrival clocks, write grouping, status, counters and headers. Cases include changing schemas, late fallback, input-buffer reuse, repeated aliases, gzip, cancellation, preview and failed storage. The [differential fuzzer](../../internal/ingest/jsonline_packed_fuzz_test.go) compares the packer's accepted inputs to Go's `encoding/json` decoder with `UseNumber` and the ordinary normalizer. A two-minute local run completed 991,002 executions without a mismatch. Execution counts include repeated inputs and depend on the local fuzz corpus.

```sh
go test -p 1 -count=1 ./internal/logdata ./internal/ingest
go test -p 1 -race -count=1 ./internal/logdata ./internal/ingest
go test -p 1 -run '^$' -fuzz '^FuzzPackedJSONLines$' -parallel 1 \
  -fuzztime 120s -fuzzminimizetime 100ms ./internal/ingest
```

## Jetstream and scalar arrays

[BenchmarkJSONLineArrays](../../internal/ingest/jsonline_arrays_benchmark_test.go) compares the handler at `3fa9f4b` with the same build after adding packed arrays and escaped values. Both writers were available in both builds. On the [canonical synthetic Jetstream workload](../../tests/performance/canonical/workloads.py), optional `commit.record.langs` arrays used to send every batch through the ordinary writer. All 40,000 events now use the packed writer, including events without a message field.

The Jetstream fixture contains 15,193,625 bytes across 15 streams and 12,277 records with `langs`. It uses `_time_field=time_us` and `_stream_fields=kind,commit.collection,commit.operation`. Its SHA-256 is `f2b54966c9c973667c9966079e105bf23d7a302c9143e9c7b7a7cf9bfd8cd6ad`. One timed operation sends 79 requests covering the whole fixture. Each other array benchmark sends one 512-event request. The four scalar controls send 1,000 events each.

These are medians of six runs per version, alternating which binary ran first. Each sub-benchmark used one Go CPU for 300 ms on the same Apple M6 with macOS arm64 and Go 1.26.12. The handler reads pre-generated input and delivers batches to counting sinks. Allocations cover a full operation, rounded to whole units. They measure total allocated bytes, which differ from resident memory. Disk writes and indexing are outside the timing.

| Workload | Before, rows/s | After, rows/s | Ratio | Bytes allocated | Allocations |
| --- | ---: | ---: | ---: | ---: | ---: |
| Escaped | 650,606 | 1,420,018 | 2.18× | 665,962 → 332,747 | 7,858 → 2,146 |
| Jetstream | 338,470 | 1,767,560 | 5.22× | 123,191,677 → 32,150,617 | 1,366,142 → 9,042 |
| Languages | 269,384 | 2,887,283 | 10.72× | 1,819,720 → 241,654 | 28,248 → 92 |
| NestedFallback | 215,568 | 216,788 | 1.01× | 2,212,987 → 2,213,116 | 36,441 → 36,441 |
| Normalized | 190,698 | 470,714 | 2.47× | 2,127,780 → 1,029,268 | 39,001 → 12,900 |
| Scalars | 186,202 | 2,040,478 | 10.96× | 2,148,270 → 291,233 | 41,049 → 98 |
| Service / Packed | 2,403,182 | 2,459,320 | 1.02× | 346,733 → 346,861 | 94 → 94 |
| Sparse / Packed | 1,998,820 | 2,013,573 | 1.01× | 386,316 → 386,445 | 512 → 512 |
| Wide / Packed | 611,397 | 628,534 | 1.03× | 922,344 → 922,473 | 404 → 404 |
| WidePlus / Packed | 372,900 | 387,080 | 1.04× | 1,448,828 → 1,448,955 | 499 → 499 |

Languages contains `["en"]`. Scalars mixes numbers, booleans, nulls and Unicode strings, along with a second array and an empty one. Normalized includes whitespace, a Unicode escape and HTML-sensitive characters. Escaped exercises quotes, control characters, backslashes and a Unicode escape in scalar strings. All four workloads changed from 0% to 100% packed. NestedFallback contains an object in an array and stayed on the ordinary path **in this historical measurement**. It now exercises packed nested arrays. The scalar controls retained their allocation counts and used about 128 additional bytes per request. The few percent timing differences in these controls can include normal run-to-run variation.

The original Jetstream CPU profile attributed 65% of samples to `flattenJSON` and its callees. In the new allocation profile, reserving the packed batch's backing slices accounted for 87% of allocated bytes. Decoding every noncanonical array to a slice of interface values was costly. Using `json.RawMessage` for compaction when no element contains an escape reduced the Normalized case from about 1.54 MB to 1.03 MB allocated per 512 events in exploratory runs.

### Reproduce the array measurements

Run from the checkout with the array changes. This uses an isolated archive for both builds. The [fixture comparison](../../internal/ingest/jsonline_arrays_test.go) checks each expanded row against ordinary ingestion before timing. It runs when `OPEN_VLOGS_BENCH_JETSTREAM` points to the generated file.

```sh
set -e
export GOMAXPROCS=2
D=$(mktemp -d)
mkdir "$D/src"
git archive 3fa9f4b | tar -x -C "$D/src"
(
  cd "$D/src/tests/performance/canonical"
  python3 -B - "$D/jetstream.jsonl" <<'PY'
import sys
from workloads import Fixture
with open(sys.argv[1], "w+b") as out:
    f = Fixture("jetstream", 40000, 512, 20261225, out)
    print(f.bytes, f.sha256, f.streams)
PY
)
cp internal/ingest/jsonline_arrays_benchmark_test.go "$D/src/internal/ingest/"
(cd "$D/src" && go test -p 1 -c -o "$D/baseline" ./internal/ingest)
cp internal/logdata/json*.go "$D/src/internal/logdata/"
cp internal/ingest/jsonline*.go "$D/src/internal/ingest/"
(cd "$D/src" && go test -p 1 -c -o "$D/candidate" ./internal/ingest)
OPEN_VLOGS_BENCH_JETSTREAM="$D/jetstream.jsonl" \
  "$D/candidate" -test.run '^TestPackedJSONJetstream$' -test.v
export OPEN_VLOGS_BENCH_JETSTREAM="$D/jetstream.jsonl"
for i in 1 2 3 4 5 6; do
  case "$i" in
    1|3|5) set -- baseline candidate ;;
    *) set -- candidate baseline ;;
  esac
  for version in "$@"; do
    "$D/$version" -test.cpu 1 -test.run '^$' -test.bench '^BenchmarkJSONLineArrays$' \
      -test.benchtime=300ms -test.benchmem > "$D/b.$version.$i"
    "$D/$version" -test.cpu 1 -test.run '^$' \
      -test.bench '^BenchmarkJSONLinePacked$/(Service|Sparse|Wide|WidePlus)$/^Packed$' \
      -test.benchtime=300ms -test.benchmem >> "$D/b.$version.$i"
  done
done
grep '^BenchmarkJSONLine' "$D"/b.*
```

The [value differential tests](../../internal/logdata/json_arrays_test.go) exercise every byte substitution in representative arrays, malformed escapes and output ownership after scratch reuse. A 70-second run of each fuzzer completed 2,450,511 value checks and 559,843 full-row checks without a mismatch. Local corpus contents affect these counts.

```sh
export GOMAXPROCS=2
go test -p 1 -run '^$' -fuzz '^FuzzPackedValue$' -parallel 1 \
  -fuzztime 70s -fuzzminimizetime 100ms ./internal/logdata
go test -p 1 -run '^$' -fuzz '^FuzzPackedJSONLines$' -parallel 1 \
  -fuzztime 70s -fuzzminimizetime 100ms ./internal/ingest
```
