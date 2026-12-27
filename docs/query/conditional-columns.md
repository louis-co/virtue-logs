# Conditional counts

To count errors and warnings alongside the total for each app, put the conditions on the individual counts.

```logsql
* | stats by (app)
      count() n,
      count() if (level:=warn) warnings,
      count() if (level:=error) errors,
      count() if (level:=error status:=503) unavailable
  | sort (app)
```

The first filter before the pipe defines the population. Each condition then tests that same population independently. A 503 error can count toward both `errors` and `unavailable`. Apps with no errors still appear. Moving `level:=error` before the pipe would remove their rows and change the denominator.

## Execution

A leading local `stats` can read the relevant columns directly. The source selector must be exact, and each metric condition must compile to a conjunction of single-column tests with no separate time bounds. The reducer supports `count()`, `count(*)`, `count(field)`, `count_empty(field)` and `rate()` with conditions. A conditional count of one named field still checks whether that field has a nonempty value. The other metrics must also support direct column reduction. Grouping can use one plain field or no field.

Each block retains the original selection for group creation, unfiltered metrics and later conditions. Contiguous selections copy only their bounds. For a sparse selection each condition copies only the selected row indices. The matcher may compact that copy in place. Temporary selections expire with the block. Group order, retained-state memory checks, cancellation and rate finalization use the same machinery as the other [aggregates](aggregates.md).

The regular pipeline handles disjunctions, metric-local time ranges, `switch` defaults, multiple grouping keys, bucketed conditional counts, unsupported metrics and clauses that transform rows before aggregation. Request policy filters, hidden fields and live tails retain their existing execution paths.

## Check it locally

The [differential tests](../../internal/aggregate/conditional_columns_test.go) cover immutable blocks, packed pending batches, raw pending rows, missing values, stream labels, slice boundaries and sparse selections. Set `OPEN_VLOGS_TEST_REFERENCE_BINARY` to a trusted local VictoriaLogs v1.56.0 executable to include the [loopback comparison](../../internal/aggregate/conditional_columns_reference_test.go). Without it, only that test skips.

```sh
GOMAXPROCS=2 go test -race -count=1 -run '^TestConditionalColumns' ./internal/aggregate
GOMAXPROCS=2 go test -run '^$' -bench '^BenchmarkConditionalColumns$' \
  -benchtime=20x -count=3 ./internal/aggregate
```

The benchmark compiles and runs the same four queries against 4,096 synthetic events in a flushed local store with a 2 MiB decoded-column cache. It checks the complete ordered results before timing. The `rows` source exposes ordinary scans only. The `columns` source exposes the same database with column scanning enabled. The warm timings exclude ingestion, process startup and HTTP. Use the [mixed HTTP benchmark](../mixed-benchmark.md) to measure the `totals` query during writes and verify final counts after a flush and restart.

An Apple M6 development run on Darwin/arm64 with Go 1.26.12 gave these medians across three runs of 20 iterations each. Bytes are allocated per operation. Both paths run in one Open VLogs build. The sparse case includes the cost of evaluating the source selector on each path.

| Query | Rows µs | Columns µs | Rows bytes | Columns bytes |
| --- | ---: | ---: | ---: | ---: |
| Total and three severity counts | 873 | 9.5 | 1,583,895 | 43,407 |
| One error count | 701 | 4.5 | 1,579,858 | 7,223 |
| Two conditions by app | 922 | 9.4 | 1,597,281 | 17,175 |
| Filtered source and two counts by app | 897 | 35.0 | 1,596,592 | 84,703 |
