# Single-node column query performance

A paired Go benchmark on an Apple M6 measured **4.88–8.03×** faster equality filtering and **6.47–7.34×** faster grouped count plus sum over 32,768 synthetic events. These figures compare two Open VLogs builds on one machine with warm decoded columns. They exclude HTTP, startup and ingestion. Use the [HTTP driver](../../tests/performance/run.py) for server comparisons.

## What changed

The baseline allocation profile for the service filter and grouped query attributed 76% of allocated bytes to `Vector.Match` and 16% to `run.columnGroups`. The CPU profile also showed repeated numeric conversion in `ql.Number`. The new path addresses those costs in three ways.

* A dictionary with 256–4,096 rows and up to 16 nonempty codes can build a bit mask per code on first use when the column cache is enabled. Adjacent exact predicates intersect masks before allocating the list of matching row indexes. The result is clipped to the selected time interval and enumerated in storage order, including timestamp ties. The missing value has its own code. Stream labels and derived stream IDs share physical masks and apply their own text comparisons.
* Grouping looks up one accumulator per selected code. Unfiltered full blocks can reuse frequencies and encounter order. Partial selections compute their own weights. Counts use weights directly. For numeric dictionary values, each distinct spelling goes through the ordinary number parser once. Sums and averages add each sample to the existing accumulator in scan order so floating-point rounding stays the same.
* Dense canonical unsigned integers already packed on disk can be decoded as 16-bit numbers with a shared table of decimal strings. This requires a maximum value of 65,535 and a narrow enough span to fit within the estimated size of the ordinary decoded strings. The original decimal spelling remains available to text consumers. Sparse, signed, padded and wider values retain the existing readers. The disk format is unchanged.

Masks reserve `128 + 8 × ceil(rows / 64) × codes` bytes in cache accounting before admission, including code zero. Construction is synchronized and bounded to one physical block. Plain vectors, large dictionaries and unsealed rows need no persistent mask. A scalar count skips group scratch. Existing memory checks still apply to retained groups. Policy filters, hidden fields, additional filters and unsupported plans continue through the row pipeline.

## Measurements

The [benchmark](../../internal/search/column_benchmark_test.go) generates each shape with a fixed Go PCG seed and 1,024-row shuffled batches. It follows the field patterns in the Python driver with its own random sequence. The wide case adds 48 dimensions, optional fields and request attributes. The sparse case rotates through 200 keys with additional fields only on errors. The store flushes all rows before measurement. The decoded cache is 32 MiB with admission on first read. Each query checks the full result against the row pipeline on three warm-ups and again after timing. Timing covers compilation, scanning, reduction and collection.

```logsql
service:=payments level:=error | stats count() as n
* | stats by (service) count() as n, sum(duration_ms) as total_ms
```

Go 1.26.12, darwin/arm64, one logical processor in each benchmark. Five successive pairs alternated which build ran first. Times and bytes are medians per arm. Speed is the median of the five paired baseline/candidate ratios, with the lowest and highest pair in parentheses. Allocated bytes measure transient Go allocations per query.

| Shape and query | Baseline µs | Candidate µs | Paired speed | Allocated bytes before → after |
| --- | ---: | ---: | ---: | ---: |
| Service filter | 83.72 | 10.47 | 8.03× (7.7–9.1) | 277,176 → 9,720 |
| Service group | 336.06 | 45.82 | 7.34× (7.2–8.1) | 287,224 → 14,792 |
| Wide filter | 92.42 | 18.95 | 4.88× (4.6–5.0) | 313,128 → 14,208 |
| Wide group | 347.84 | 54.23 | 6.47× (6.2–6.6) | 321,128 → 19,288 |
| Sparse filter | 83.43 | 11.70 | 7.17× (6.7–7.9) | 277,176 → 9,720 |
| Sparse group | 332.31 | 46.87 | 7.13× (6.4–7.8) | 287,096 → 14,792 |

| Control, paired speed | Service | Wide | Sparse |
| --- | ---: | ---: | ---: |
| Error filter and grouped count plus sum | 4.68× | 3.27× | 4.55× |
| Grouped count by level | 23.08× | 14.20× | 21.80× |
| Exact text match on duration | 3.52× | 2.17× | 3.52× |
| Exact match on high-cardinality user ID | 2.22× | 2.13× | 2.15× |
| Unfiltered count | 1.04× | 1.03× | 1.03× |

The unfiltered count is essentially unchanged. Gains depend on reuse, cardinality, physical block boundaries, and selected fractions.

### Costs and limits

Reading **every cached integer as text** and adding up string lengths took 58.08 → 63.71 µs, about 10% slower. The extra lookup reduced decoded cache bytes from 621,030 to 204,351. With the column cache disabled, reading and decoding those same values took 494.81 → 280.08 µs and allocated 825,536 → 297,824 bytes per scan. The operating system could still cache the files.

The first filter alone increased cache occupancy because masks are charged up front. Running the entire suite also read numeric columns, which cost less under the compact representation. These are cumulative decoded cache charges reported by the benchmark at each step with ample space and no evictions. They exclude process overhead and transient allocations.

| Shape | After filter, bytes before → after | Highest observed charge over all queries, bytes before → after |
| --- | ---: | ---: |
| Service | 72,772 → 128,324 | 1,413,153 → 1,073,658 |
| Wide | 80,812 → 139,548 | 1,430,073 → 1,246,838 |
| Sparse | 72,772 → 128,324 | 1,413,153 → 1,073,677 |

## Reproduce

Run from the repository root at the revision introducing `column_benchmark_test.go`. The two archives share the exact same baseline and benchmark. Only the listed production files differ. Keep the printed temporary path for inspection.

```sh
set -eu
out=$(mktemp -d)
echo "$out"
base=a76e5d3a64c19f64f11928565c6e3aad2906cb53
for arm in baseline optimized
do
  mkdir "$out/$arm"
  git archive "$base" | tar -xf - -C "$out/$arm"
  cp internal/search/column_benchmark_test.go "$out/$arm/internal/search/"
done
for f in internal/aggregate/columns.go internal/ql/types.go \
  internal/search/columns.go internal/search/histogram.go \
  internal/store/columns.go internal/store/integer.go internal/store/vector.go
do
  cp "$f" "$out/optimized/$f"
done
for arm in baseline optimized
do
  (cd "$out/$arm" && GOMAXPROCS=2 go test -c -o "$out/$arm.test" ./internal/search)
done
for i in 1 2 3 4 5
do
  set -- baseline optimized
  if [ $((i % 2)) -eq 0 ]
  then
    set -- optimized baseline
  fi
  for arm in "$@"
  do
    "$out/$arm.test" -test.run '^$' -test.bench='^BenchmarkColumn(Queries|TextReads)$' \
      -test.benchmem -test.cpu=1 -test.benchtime=150ms >"$out/$arm.$i.txt"
  done
done
```

To inspect the baseline allocation and CPU profiles from the same binaries, run the following in that shell. Profiles include fixture setup.

```sh
"$out/baseline.test" -test.run '^$' -test.cpu=1 -test.benchtime=1200ms \
  -test.bench='^BenchmarkColumnQueries$/^service$/(^filter$|^group$)' \
  -test.memprofile="$out/mem" -test.cpuprofile="$out/cpu"
go tool pprof -top -alloc_space "$out/baseline.test" "$out/mem"
go tool pprof -top "$out/baseline.test" "$out/cpu"
```

## Correctness checks

[Storage tests](../../internal/store/vector_filter_test.go) exercise bit boundaries, absent and legacy sparse fields, cancellation, concurrent readers, small caches, malformed integer data and large exact values. [Search tests](../../internal/search/column_optimization_test.go) compare the optimized path to ordinary rows with pending writes, partial ranges, tied timestamps, policy constraints, group budgets, mixed numeric units and inputs that expose floating-point reordering.

The [upgrade drill](../../tests/performance/upgrade.py) used a clean build of `5cab23d4ade50c3a31a80b24c49eedc080a98a24` as the previous process and the candidate archive as the new process. It recovered 8,192 synthetic events from sealed parts plus the active write log, matched all eight queries, then verified 16,384 events after a merge and restart.
