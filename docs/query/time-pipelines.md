# Time calculations and activity rankings

To find the three devices with the longest observed activity span, group by device, subtract the first timestamp from the last, and rank the results. The second sort key resolves equal spans.

```logsql
* | stats by (device) min(_time) first_seen, max(_time) last_seen
  | math round((last_seen-first_seen)/1e6) span_ms
  | keep device, span_ms
  | first 3 (span_ms desc, device)
```

To count events by UTC hour of day for modern timestamps, group on the calculated value. For separate hours on different days, use a [time bucket](time-columns.md) instead.

```logsql
* | math floor(_time/1h)%24 hour
  | stats by (service, hour) count() n
  | sort (hour, service)
```

## Execution and precision

* A subset of deterministic arithmetic binds directly to nanosecond timestamp operands. The evaluator converts **each timestamp separately** to `float64` and keeps the original operation order. At modern dates, two distinct nanosecond timestamps may round to the same value. The span calculation therefore retains the ordinary math pipe's rounding at half-millisecond boundaries.
* The bound evaluator handles unary minus, `floor`, `ceil`, single-argument `round`, subtraction between timestamp expressions, and simple arithmetic with a constant right operand. Remainder uses integer operations only when both values are exactly representable integers with magnitude at most 2⁵³ and the divisor is nonzero. Negative zero retains its sign. Other cases use the existing floating-point evaluation. For pre-epoch times, a negative remainder can produce a negative hour.
* [Calculated counts](time-columns.md) retain their existing source, operand and budget requirements. An unsupported calculation can still use the general expression evaluator.
* Grouped ranking can keep one or two unconditional `min(_time)` or `max(_time)` results as exact nanoseconds. It requires one plain grouping field, one supported calculation with a fresh destination, a `keep` or `fields` projection retaining just the key and calculation, and a bounded, unpartitioned order with explicit sort keys. Wildcards, additional group fields, metric filters, output-name collisions, window functions, live clocks and range steps retain ordinary processing.
* This optimization runs only on a local store with exact compiled column filters. Access filters, hidden fields, extra filters, time shifts, detailed diagnostics and parallel readers keep their existing scan paths. Cluster reads retain their existing eligibility rules.
* Each retained label owns its text. The reducer limits its initial capacity estimate to the selected row count, affordable groups, available dictionary cardinality and 1,024 entries. A block uses at most 4,096 temporary group indices and 256 dictionary entries. One sorted constant group needs only the first and last selected timestamps when the remaining budget also covers every intermediate timestamp value.
* Pending raw maps can carry noncanonical timestamp text. If one appears after immutable blocks, the reducer hands its existing groups to the ordinary reducer, processes the pending maps in batches of at most 512, and finishes through the row pipeline. It never rescans earlier input. Normalized packed batches can use exact stored timestamps even when unsorted. Oversized batches use the ordinary reducer.
* Group creation, each changed timestamp's formatted length, aggregate output and the **whole** arithmetic result batch are budgeted before pruning candidates. A row that cannot enter the bounded ranking avoids allocation of its result map. The existing sort stage owns heap admission, page offsets, rank, tie ordering and memory accounting. Every step observes cancellation.

## Measurements

The [benchmark](../../internal/search/time_pipeline_benchmark_test.go) uses 12,288 deterministic, synthetic events over one day with varied operations, collections and authors. It models the [Jetstream workload](../../tests/performance/canonical/workloads.py) with a separate Go random stream. Each operation compiles, scans, reduces, orders and collects a query against a flushed local database with a warmed 32 MiB decoded-column cache. Before timing, each query must match the full row executor, including result order. The benchmark checks again after timing.

The table compares Open VLogs revision `47b5e9253d990e73ee22e9d25e0578f8019ebfbd` with the same archive plus this change. Five paired samples alternated the run order on an Apple M6, Darwin/arm64, Go 1.26.12 and `GOMAXPROCS=2`. Times and allocations are medians per operation. Speed is the median of the five within-pair ratios, with their minimum and maximum. These are warm engine measurements. They exclude startup, ingestion, HTTP, cold reads and any comparison of server speed against VictoriaLogs.

| Query | Before µs | After µs | Speed and range | Before B | After B | Allocations before → after |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Hour of day and collection | 505.72 | 128.32 | 3.93× (3.86–4.13) | 160,641 | 160,952 | 949 → 954 |
| Top three activity spans | 1,589.54 | 231.62 | 6.83× (6.75–6.93) | 1,530,282 | 203,064 | 22,824 → 2,072 |
| Filtered count only | 19.32 | 19.81 | 0.98× (0.96–1.00) | 86,699 | 86,715 | 210 → 210 |
| Timestamp extrema without ranking | 811.24 | 552.74 | 1.46× (1.44–1.50) | 1,127,121 | 1,056,144 | 10,160 → 7,943 |
| One group, missing dimension | 9.78 | 8.75 | 1.12× (1.10–1.14) | 11,880 | 11,912 | 162 → 157 |
| Few groups, dictionary dimension | 1,365.75 | 199.02 | 6.89× (6.56–7.16) | 412,265 | 15,856 | 12,551 → 194 |
| 45-minute arithmetic grouping | 123.30 | 79.31 | 1.57× (1.46–1.61) | 111,821 | 111,973 | 497 → 501 |

The filtered-count control was slightly slower. Binding the hourly calculation also adds five allocations at compile time. Profiling the original build showed repeated floating-point remainders dominating the hourly calculation. Activity queries repeatedly formatted and parsed timestamps and allocated a general accumulator and row map for each author.

## Reproduce

Run the following in Bash from the repository root at the revision containing this change. Both variants use the same benchmark file. The script prints the temporary directory containing the raw samples.

```bash
set -eu
export GOMAXPROCS=2
base=47b5e9253d990e73ee22e9d25e0578f8019ebfbd
out=$(mktemp -d)
echo "$out"
for arm in before after
do
  mkdir "$out/$arm"
  git archive "$base" | tar -xf - -C "$out/$arm"
  cp internal/search/time_pipeline_benchmark_test.go "$out/$arm/internal/search/"
done
for file in internal/aggregate/{accumulator,compile,distinct_columns,grouped_time,run}.go \
            internal/ql/{time_group,types}.go \
            internal/search/{columns,order,plan,time_ranking}.go \
            internal/transform/{math,time_arithmetic}.go
do
  cp "$file" "$out/after/$file"
done
for arm in before after
do
  (cd "$out/$arm" && go test -c -o "$out/$arm.test" ./internal/search)
done
for i in 1 2 3 4 5
do
  set -- before after
  if [ $((i % 2)) -eq 0 ]
  then
    set -- after before
  fi
  for arm in "$@"
  do
    "$out/$arm.test" -test.run '^$' -test.cpu 2 -test.benchmem \
      -test.bench '^BenchmarkTimePipelines$' -test.benchtime 100ms \
      > "$out/$arm.$i.txt"
  done
done
```

The [plan checks](../../internal/search/time_ranking_test.go) compare the compact path, ordinary columns and full rows. The [state-transfer checks](../../internal/aggregate/grouped_time_test.go) cover raw maps before, between and after sealed or packed blocks. The [arithmetic checks](../../internal/transform/time_arithmetic_test.go) include extreme timestamps, half-unit boundaries and signed zero.

The [opt-in HTTP test](../../internal/search/time_ranking_oracle_test.go) compares six complete ordered results on 1,536 synthetic rows with a fresh VictoriaLogs process on loopback. Set `OPEN_VLOGS_TEST_REFERENCE_BINARY` to a trusted local v1.56.0 executable for that test. All six matched in the run reported here. No executable is downloaded.

```sh
GOMAXPROCS=2 go test -race -p 1 -count=1 \
  ./internal/ql ./internal/transform ./internal/aggregate ./internal/search
GOMAXPROCS=2 go test -parallel=2 -run '^$' \
  -fuzz '^FuzzTimeArithmetic$' -fuzztime 6s ./internal/transform
```
