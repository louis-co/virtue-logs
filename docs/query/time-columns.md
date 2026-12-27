# Grouping logs by time

To chart the number of requests in consecutive ten-minute intervals, use a time bucket. The example measures the count and average rate per second for each app.

```logsql
* | stats by (_time:10m, app) count() hits, rate() requests_per_second
```

To combine many days of post-epoch logs by UTC hour of day, calculate a numeric dimension and group by it. Sorting after aggregation gives a stable presentation order.

```logsql
status:=success
  | math floor(_time/1h)%24 hour
  | stats by (hour, app) count() hits
  | sort (hour, app)
```

The two forms have different time semantics. [Time buckets](aggregates.md) use integer Unix nanoseconds, explicit offsets and UTC calendar units. [Math](transformations.md) converts timestamps to floating-point nanoseconds. At modern dates adjacent nanoseconds can round to the same value, even across an hour boundary. Remainders of negative values can be negative. Use an explicit time bucket when exact intervals matter.

## How the query runs

For a local store with an exact column predicate, Open VLogs can read the timestamp vector and one optional label directly. This applies to leading `stats by (_time, ...)`, including duration, calendar and range-API buckets, and to a leading `math` or `eval` immediately followed by grouping on its result. The order of the two group keys is flexible. The optimization requires all of the following.

* The calculation writes one field other than `_time`. Operands are constants or `_time` only, with no `rand()` or `now()` anywhere in the expression.
* The other dimension, if present, is a plain field. The computed numeric dimension has no additional bucket. Grouping together on the computed field and a separate `_time` bucket uses the regular pipeline.
* The statistics are unconditional whole-row `count()`, `count(*)`, `count_empty(*)` or `rate()`. An expression such as `count(latency)` has separate field-presence semantics and uses the row path.
* The source supports the existing exact column scan. Policy filters, hidden fields, extra request filters, scan time shifts, parallel readers, live tails and detailed scan diagnostics retain their existing execution paths. The optimization does not change distributed reduction eligibility.

A matching query still evaluates the original expression and uses the same group identities, rate denominator and final sorting stages. For a calculated value it distinguishes positive and negative zero before rendering the group label. Groups enter the result in first-encounter order unless a later stage orders them. Retained labels and accumulators use the ordinary query memory budget. A block-local cache holds at most 256 recent group pointers and keys. It cannot keep a source block alive after the scan callback.

The calculated path also requires at least 32 MiB of per-request budget. This is a conservative bound on the existing transformation's output-size check for one input block, including a possible 4,096-byte destination name and a fixed-point number on every row. It allocates no 32 MiB buffer. For smaller budgets, raw pending maps that may carry their own `_time` text, or blocks with more than 4,095 potential source fields, the engine evaluates the original rows and their actual field and size limits. Normalized packed batches and immutable blocks synthesize `_time` from stored nanoseconds. A single query can process both forms.

## Verify and measure

Run the [differential tests](../../internal/aggregate/time_columns_test.go) and [arithmetic checks](../../internal/transform/time_math_test.go) from the repository root. Set `OPEN_VLOGS_TEST_REFERENCE_BINARY` to a trusted local VictoriaLogs v1.56.0 executable to include the [loopback comparison](../../internal/aggregate/time_reference_test.go). Without it, only that comparison skips.

```sh
GOMAXPROCS=2 go test -race -count=1 -run '^TestTime(Column|Math)' \
  ./internal/transform ./internal/aggregate
GOMAXPROCS=2 go test -run '^$' -bench '^BenchmarkTimeColumns$' \
  -benchtime=10x -count=3 ./internal/aggregate
```

The benchmark runs the same query twice against one temporary Open VLogs database. One source exposes only ordinary row scans and the other allows direct columns. It checks values and order against the row pipeline, then times compilation, selection, reduction and collection. Its 4,096 synthetic rows span six hours with repeated times, mixed statuses, four apps and a sparse field. The store flushes before measurement and uses a 2 MiB decoded-column cache. Ingestion, process startup and HTTP are excluded.

On an Apple M6 with Go 1.26.12 on Darwin/arm64, the median of three ten-iteration runs gave the following measurements. Allocation columns are bytes allocated per operation. These small, warm measurements describe two paths in the same build. For paired HTTP runs against VictoriaLogs, use the [synthetic public workload driver](../benchmark-workloads.md) with `--workload jetstream` or `--workload kubernetes`.

| Query | Row scan µs | Column scan µs | Row scan bytes | Column scan bytes |
| --- | ---: | ---: | ---: | ---: |
| Half-hour slot and app, filtered and sorted | 3,644 | 181 | 4,635,080 | 78,110 |
| One-minute counts | 891 | 125 | 1,859,228 | 197,609 |
| Shifted 15-minute rate per app | 1,004 | 73 | 1,887,308 | 88,160 |
