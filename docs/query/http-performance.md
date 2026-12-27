# HTTP query latency on small log fixtures

Open VLogs returned the latest 100 rows and a grouped volume chart faster than VictoriaLogs v1.56.0 in all three warm runs. On these fixtures the warm median advantage was **5.19–5.69× for charts** and **10.60–62.21× for the latest 100**. Counts and filtered counts were **1.32–1.71×** faster. First reads were mixed. These measurements do not support a general 4× speed claim.

## What the profile showed

Using the [performance driver](../../tests/performance/run.py) dataset and two-second CPU samples on a 40,000-row service log, the baseline spent about 46% of chart CPU samples updating per-series timestamp maps. The mixed allocation sample put about 28% of bytes in buffer creation and another 33% cumulatively in per-row JSON encoding. The baseline is `cb6b35d362a69eb74c48a3189400f919b38d651f`, which already includes the [column optimizations](column-performance.md).

* For an ordered selection spanning relatively few buckets, find each bucket boundary once. Count codes over the selected range with existing column masks when available. The mask belongs to an immutable physical column, never a query or identity. Fine-grained charts and unordered pending batches retain the event walk. Hidden fields, additional filters and policies retain their existing planning constraints.
* An HTTP request now owns its own JSON buffer. A small result can avoid the former fixed 32 KiB allocation. Large responses flush by batch or after about 28 KiB of complete records. A single exceptionally large record can exceed that threshold. Buffers larger than 64 KiB are dropped after a write. Field names can reuse their sorted order within a batch after verifying all keys. Non-ASCII and escaped strings still use Go's JSON encoder.
* Small, implicitly sorted pages delay building a heap until a competing row arrives. Private copies of short row values can share a backing string within a row. This releases the source columns and keeps the existing memory checks. Explicit sort keys and large pages keep incremental heap insertion.
* A dense unsigned integer block can use integer subtotals for `sum`, `rate_sum` and `avg` when each existing sum is integral and its absolute value is at most `2^53 − 65,535 × selected rows`. All possible intermediate values are then exactly representable as doubles. A fractional, very large or nonfinite accumulator keeps the original ordered floating-point additions.
* ISO date parameters skip speculative number parsing. Common LogsQL expressions without comments can reuse their query text. No result cache is involved.

## Loopback measurements

Hardware and software were an Apple M6 on macOS arm64, Go 1.26.12, `GOMAXPROCS=2`, and the released `victoria-logs-20261211-025859-tags-v1.56.0-0-g99ed97d1bf` executable. Each arm used an independent temporary directory, loopback listener, one writer and default settings from the driver. Each dataset contained 20,000 events, batched by 1,000, with seed 20261225. The arm order rotated across the three datasets. All eight result checks passed on each engine, including the phrase and exact trace lookups outside the six target queries below.

Each cell gives **first / warm p50 / warm p95 in microseconds**. The first number is one observation for that query following restart. Earlier queries in the fixed first pass can warm shared columns. The OS file cache was not cleared. Warm results are 31 interleaved samples per query. Timing includes the Python HTTP client and response body transfer, and excludes JSON verification. Short queries are sensitive to system scheduling and client cost. The first pass and the 95th percentile can vary substantially between runs.

| Shape | Query | Open VLogs baseline | Open VLogs candidate | VictoriaLogs v1.56.0 |
| --- | --- | ---: | ---: | ---: |
| Service | Hits by level | 415 / 227 / 404 | 355 / 182 / 224 | 948 / 944 / 1,908 |
| Service | Group count and sum | 526 / 204 / 293 | 507 / 203 / 314 | 603 / 407 / 1,360 |
| Service | Filtered count | 401 / 166 / 273 | 413 / 189 / 239 | 358 / 256 / 510 |
| Service | Latest 100 | 1,112 / 532 / 1,086 | 1,202 / 355 / 559 | 4,588 / 3,763 / 4,156 |
| Service | 5% time slice | 304 / 168 / 295 | 271 / 176 / 214 | 491 / 410 / 576 |
| Service | Count | 500 / 161 / 272 | 434 / 167 / 222 | 763 / 245 / 433 |
| Sparse | Hits by level | 393 / 247 / 320 | 370 / 177 / 218 | 1,132 / 1,008 / 1,599 |
| Sparse | Group count and sum | 385 / 223 / 291 | 432 / 217 / 283 | 509 / 455 / 619 |
| Sparse | Filtered count | 384 / 185 / 264 | 389 / 194 / 266 | 396 / 307 / 453 |
| Sparse | Latest 100 | 3,868 / 719 / 1,574 | 3,554 / 701 / 1,310 | 55,289 / 43,607 / 53,910 |
| Sparse | 5% time slice | 277 / 195 / 273 | 339 / 179 / 242 | 491 / 409 / 493 |
| Sparse | Count | 343 / 176 / 262 | 271 / 184 / 231 | 471 / 242 / 338 |
| Wide | Hits by level | 329 / 187 / 245 | 318 / 184 / 241 | 1,063 / 1,006 / 1,358 |
| Wide | Group count and sum | 476 / 233 / 267 | 599 / 214 / 300 | 510 / 426 / 1,706 |
| Wide | Filtered count | 431 / 206 / 260 | 393 / 176 / 234 | 499 / 301 / 436 |
| Wide | Latest 100 | 3,378 / 2,485 / 2,776 | 2,771 / 1,383 / 2,112 | 44,218 / 37,646 / 40,825 |
| Wide | 5% time slice | 273 / 187 / 250 | 248 / 178 / 232 | 483 / 408 / 466 |
| Wide | Count | 287 / 190 / 245 | 305 / 175 / 218 | 567 / 245 / 336 |

The service and sparse filtered-count medians increased relative to the baseline, as did several other small measurements. The release won the first service filtered count and first wide grouped sum. The most consistent changes against the baseline were lower warm median and p95 on charts and pages. These small tests do not establish sustained throughput, cold-device latency or performance under contention.

## Handler-only control

The [Go benchmark](../../internal/search/http_benchmark_test.go) uses the 32,768-event Go service fixture and a warm decoded cache. It includes request construction, form parsing, compilation, collection, JSON encoding and an in-memory HTTP recorder. Each case checks the complete body against the row implementation outside the timed loop. These figures exclude the real network and client. Values are medians from three 120 ms benchmark runs per arm.

| Query | Baseline µs | Candidate µs | Allocated bytes before → after | Allocations before → after |
| --- | ---: | ---: | ---: | ---: |
| Count | 9.55 | 7.06 | 48,455 → 15,537 | 141 → 128 |
| Filtered count | 16.53 | 13.71 | 52,896 → 19,865 | 184 → 168 |
| Group count and sum | 54.08 | 34.61 | 60,913 → 26,202 | 357 → 219 |
| Time slice | 10.42 | 7.43 | 48,151 → 14,801 | 155 → 126 |
| Hits by level | 195.39 | 11.85 | 19,080 → 18,627 | 181 → 163 |
| Filtered hits | 83.25 | 29.71 | 56,848 → 56,291 | 216 → 194 |
| Latest 100 | 359.80 | 157.11 | 504,855 → 284,706 | 8,205 → 1,007 |

## Reproduce

From the revision introducing `http_benchmark_test.go`, use a verified local v1.56.0 executable in `OPEN_VLOGS_TEST_REFERENCE_BINARY`. Both builds use the same archived source except for the listed files. The measurements preceded a final safeguard keeping incremental heap insertion for explicit sort keys and pages larger than 4,096 rows. Those cases are outside the measured workloads.

```sh
set -eu
export GOMAXPROCS=2
out=$(mktemp -d)
export out
echo "$out"
for arm in baseline candidate
do
  mkdir "$out/$arm"
  git archive cb6b35d362a69eb74c48a3189400f919b38d651f | tar -xf - -C "$out/$arm"
  cp internal/search/http_benchmark_test.go "$out/$arm/internal/search/"
done
for f in internal/aggregate/columns.go internal/store/vector_counts.go \
  internal/ql/syntax.go internal/search/histogram.go internal/search/http.go \
  internal/search/order.go internal/search/plan.go internal/search/ndjson.go internal/search/tail.go
do
  cp "$f" "$out/candidate/$f"
done
for arm in baseline candidate
do
  (cd "$out/$arm" && go build -o "$out/$arm.bin" ./cmd/open-vlogs)
  (cd "$out/$arm" && go test -run '^$' -bench='^BenchmarkLogHTTP$/^service$' \
    -cpu=2 -benchtime=120ms -count=3 ./internal/search)
done
python3 - <<'PY'
import json, os, pathlib, sys, tempfile
root = pathlib.Path(os.environ['out'])
sys.path.insert(0, str(root / 'baseline' / 'tests' / 'performance'))
from run import Dataset, Node
bins = {'baseline': root / 'baseline.bin', 'candidate': root / 'candidate.bin',
        'release': pathlib.Path(os.environ['OPEN_VLOGS_TEST_REFERENCE_BINARY']).resolve()}
arms = list(bins)
for kind in ['service', 'sparse', 'wide']:
    data = Dataset(20000, 1000, kind, 20261225)
    for arm in arms:
        with tempfile.TemporaryDirectory(dir=root) as db:
            result = Node(arm, bins[arm], pathlib.Path(db), [], 2).run(data, 1, 31)
            print(json.dumps(dict(result, kind=kind)), flush=True)
    arms = arms[1:] + arms[:1]
PY
```
