# Aggregate logs and chart measurements

The `stats` pipe reduces matching events into one row per group. The `running_stats` and `total_stats` pipes keep each input row and add calculations to it. Use the [LogsQL stats reference](https://docs.victoriametrics.com/victorialogs/logsql/#stats-pipe) for the input grammar and the [range query reference](https://docs.victoriametrics.com/victorialogs/querying/#querying-log-range-stats) for chart requests. The examples below use synthetic records.

## Inspect the results in the explorer

Select **Stats** to chart the query. A search without a statistics stage gets a count grouped by the current **Group by** selection. With an explicit aggregation, the API uses the measurements and labels from that query. The footer shows the expression sent to the server.

- Hover over the chart or focus it and use the arrow keys to inspect a bucket. Click or press Enter to zoom. Empty and non-finite measurements break the curve. A zero is plotted at zero. The summary counts finite samples, and its latest value comes from the last returned sample.
- Select a series name to isolate it. Use the checkboxes to compare up to 12 series at a time. Sort or search the table to locate other labels. **Reset** plots the first 12 again.
- Use **Export results** to download all returned samples, including hidden series. JSON Lines and CSV contain the UTC bucket start, metric name, label object and original value string. The CSV label column is JSON. The export preserves non-finite values such as `NaN` and does not fill empty intervals.

## Try it locally

Start the server, then run these shell blocks in order from the same shell. The first block writes six events with timestamps in the last four minutes. The `batch` value isolates this example from other records.

```sh
base=http://127.0.0.1:9428
now=$(date +%s)
start=$((now / 60 * 60 - 240))
end=$((start + 180))
batch="agg-$now-$$"

curl -fsS -H 'Content-Type: application/x-ndjson' --data-binary @- \
  "$base/insert/jsonline?_stream_fields=app&extra_fields=batch=$batch" <<LOGS
{"_time":$((start+1)),"app":"cart","level":"info","ms":5,"trace":"t1","_msg":"request received"}
{"_time":$((start+2)),"app":"cart","level":"error","ms":210,"trace":"t1","_msg":"payment rejected"}
{"_time":$((start+15)),"app":"mail","level":"warn","ms":20,"trace":"t1","_msg":"queued for retry"}
{"_time":$((start+30)),"app":"cart","level":"info","ms":9,"trace":"t1","_msg":"recovered"}
{"_time":$((start+60)),"app":"mail","level":"info","trace":"t2","_msg":"worker ready"}
{"_time":$((start+120)),"app":"cart","level":"error","ms":600,"trace":"t3","_msg":"payment timed out"}
LOGS
```

Get per-application counts, failed requests and total measured milliseconds. A missing `ms` contributes to `count_empty(ms)` and is skipped by `sum(ms)`.

```sh
curl -fsS --data-urlencode "query=batch:=\"$batch\" | stats by (app) count() requests, count() if (level:=error) failed, count_empty(ms) missing, sum(ms) total_ms" \
  "$base/select/logsql/query"
```

Expect these two rows in either order.

```jsonl
{"app":"cart","requests":"4","failed":"2","missing":"0","total_ms":"824"}
{"app":"mail","requests":"2","failed":"0","missing":"1","total_ms":"20"}
```

Request one-minute chart series. The `step` parameter supplies the time bucket. Grouping is sparse, so the cart series has samples at `start` and `start + 120` with counts of 3 and 1. Mail has two samples of 1 at `start` and `start + 60`. Each measurement name becomes a separate series.

```sh
curl -fsS --data-urlencode "query=batch:=\"$batch\" | stats by (app) count() requests, count() if (level:=error) failed, rate() requests_per_second" \
  --data-urlencode "start=$start" --data-urlencode "end=$end" --data-urlencode 'step=1m' \
  "$base/select/logsql/stats_query_range"
```

Inspect latency distributions and the slowest message at the evaluation instant. Each histogram bucket produces a `latency_bucket` measurement with a `vmrange` label. The selected row appears in the `example` label, so select only fields appropriate for display.

```sh
curl -fsS --data-urlencode "query=batch:=\"$batch\" | stats by (app) histogram(ms) latency, quantile(0.95,ms) p95, row_max(ms,_msg) example" \
  --data-urlencode "start=$start" --data-urlencode "end=$end" \
  "$base/select/logsql/stats_query"
```

Annotate each cart event with the previous measurement, a running sum and the group total. The cumulative values are 5, 215, 224 and 824. The total is 824 on all four events.

```sh
curl -fsS --data-urlencode "query=batch:=\"$batch\" app:=cart | running_stats last(ms) offset 1 previous, sum(ms) running_ms | total_stats sum(ms) total_ms | fields _time,ms,previous,running_ms,total_ms" \
  "$base/select/logsql/query"
```

## Running and total series

To plot a cumulative count for each application, apply a window to the bucket counts. This query also returns the count from the preceding nonempty bucket.

```sh
curl -fsS --data-urlencode "query=batch:=\"$batch\" | stats by (app) count() n | running_stats by (app) sum(n) cumulative, last(n) offset 1 previous" \
  --data-urlencode "start=$start" --data-urlencode "end=$end" --data-urlencode 'step=1m' \
  "$base/select/logsql/stats_query_range"
```

For cart, `cumulative` is 3 and then 4. The first `previous` value is empty and the second is 3. The minute without a cart event creates no point. Use `| math (n-previous) default 0 change` to calculate the difference and choose zero for the first point.

On both statistics endpoints, partition `running_stats` by all current labels except the optional `_time`. Use the new names after a rename and include labels added by `format` or `row_max`. Grouping by `_time` too resets the window for each timestamp. With no labels, use `running_stats sum(n) cumulative`.

`total_stats` can use a subset of the labels. For example, to chart each application's share of requests **within each bucket**, use the following expression on the range endpoint.

```text
* | stats by (app) count() n
  | total_stats by (_time) sum(n) total
  | math 100*n/total percent
  | fields _time,app,percent
```

Omitting `by (_time)` computes one denominator over the entire result. A measurement or an unknown name in the window keys returns HTTP 422 on the statistics endpoints. Raw `query` permits independent partitions. Specify bucket widths in `stats` or the range request's `step`. A window key such as `ms:10` refers to a literal field name.

## Query patterns

The `stats` prefix, `by` keyword and `as` before result names are optional. A filter inside `if (...)` applies to one calculation. A `switch` expands into independent calculations, so one row may match multiple cases. The default calculation sees rows that matched none of the cases.

```text
* | count() requests, count_uniq(trace) traces
* | stats (app) count() switch (case (level:=error) failures, case (ms:>100) slow, default other)
* | stats by (_time:1m, app) count() hits | running_stats by (app) sum(hits) running_hits
* | stats by (_time:month offset 2h) sum(bytes) transferred
* | stats by (ip:/24) count() requests
* | stats by (bytes:10KB) count() requests
* | stats by (app) json_values(_time, _msg) sort by (ms desc, _time) limit 3 slowest
```

A positive timezone offset shifts the local day boundary earlier in UTC. A `day offset 2h` bucket starts at 22:00 UTC on the prior date. A calendar `week` starts on Monday, while `1w` uses seven-day intervals aligned with the Unix epoch. Calendar `month` and `year` account for variable period lengths. Offsets are fixed durations with no daylight saving rules.

### Reductions

| Functions | Behavior |
|---|---|
| `count`, `count_empty` | Count events where any selected field is populated, or where they are all empty. An empty argument list counts all events for `count()`. |
| `count_uniq`, `count_uniq_hash` | Count distinct non-empty tuples. The hash variant stores 64-bit hashes and can collide. Use `limit N` for a capped count. |
| `sum`, `avg`, `stddev`, `sum_len` | Numeric aggregates skip unparseable values and return `NaN` for an empty sample. Standard deviation uses the population denominator. Lengths count UTF-8 bytes. |
| `rate`, `rate_sum` | Divide the event count or numeric sum by a fixed time-bucket width in seconds. Without a fixed bucket, use the bounded query duration or one second for an unbounded query. |
| `min`, `max`, `median`, `quantile` | Compare numeric values, durations, IP addresses, timestamps and naturally ordered strings. Missing values sort first. The quantile rank is `min(n-1, floor(phi*n))`, with a decimal `phi` from 0 to 1. |
| `histogram` | Produce a JSON array of non-empty bins with 18 logarithmic intervals per decade. Negative and nonnumeric values are skipped. |
| `any`, `field_min`, `field_max` | Pick a sample or return a second field from the row with the smallest or largest non-empty selector. |
| `row_any`, `row_min`, `row_max` | Return a JSON object containing all fields or the requested projection. An empty selection yields `{}`. |
| `values`, `uniq_values`, `json_values` | Return JSON arrays of strings, ordered distinct non-empty strings, or projected objects. All accept `limit N`. Object collections also support `sort by (...)` before the limit. |

[Running](https://docs.victoriametrics.com/victorialogs/logsql/#running_stats-pipe-functions) and [total](https://docs.victoriametrics.com/victorialogs/logsql/#total_stats-pipe-functions) calculations accept `count`, `sum`, `min`, `max`, `first` and `last`. They operate in timestamp order within each group, preserving scan order on ties. An `offset N` on the first or last event chooses a value N positions further into the window. Values outside the window remain absent.

### Compatibility and limits

- The range API supplies an implicit `_time` group and replaces an explicit `_time` bucket with the requested step and offset. The bucket start appears as the sample timestamp. No synthetic zero sample is inserted for an empty bucket.
- Explicit field lists and prefixes select a union of columns. Sparse cells contribute blanks to ordered selections and `values`. Empty scalar results are omitted from log rows. Group order, arbitrary samples and subsets of bounded lists can vary across databases. Use explicit aliases and `json_values(...) sort by (...)` when names or order are important.
- Stream boundaries matter for totals. A varying column can contribute durations in nanoseconds and sizes in bytes. A constant text column or a stream split across result groups uses decimal samples. Both servers returned `NaN` for the cart duration and `-1000` for bytes in `* | stats by (app) sum(dur) d, sum(size) b, stddev(dur) sd` on the [six-event fixture](../../internal/aggregate/testdata/logs.jsonl). [Regression tests](../../tests/query/reduction_stability_test.go) cover filters, separate flushes, computed column order and grouped alerts. [Dashboard projections](../../tests/query/numeric_projection_test.go) such as `fields`, `keep` and `delete` retain internal stream boundaries for these calculations even when the output hides the stream. Source variation is restricted to the selected streams and authorized data. Other transformations and different physical batch boundaries may still change how a value is interpreted. Prefer finite decimal samples for portable alerts.
- Ranked aggregations use a consistent ordering across rows, dictionaries and bounded collections. The [comparison cases](../../tests/query/ranking_test.go) include equal values, signs, infinities and ties. The [mixed input tests](../../tests/query/mixed_ranking_test.go) exercise dates, addresses and ports in both input orders. Mixed numeric and text fields or equivalent numbers with different spellings may still sort differently from the reference. For stable alert labels, use one spelling per number and a secondary sort key where available.
- Numeric operations distinguish a literal string from a computed float. With text inputs `50`, `100`, `Infinity`, the tested average is 75. With `50`, `100`, `Inf`, the text standard deviation is 25. The short spelling can enter a histogram or a varying column total. Use [the matched cases](../../tests/query/nonfinite_test.go) for examples. Physical block boundaries in the reference engine, filtered subsets and wildcard field order can affect results.
- Memory is charged against the stage budget. The standalone stage default is 128 MiB. The server can supply a different budget. High-cardinality groups, exact quantiles, unbounded collections and time-ordered windows may exceed it and return an error. Limit the time range and collection sizes. Sorted object limits retain only the best N candidates.
- Each stage accepts at most 256 output calculations, 256 grouping keys, 256 arguments per list, 128 nesting levels and a 1 MiB expression. Use explicit aliases for complex conditional calculations because automatic expression names may differ in whitespace or quoting.

## Reproduce the checks

The offline tests load [six synthetic events](../../internal/aggregate/testdata/logs.jsonl). The optional reference suite starts a supplied VictoriaLogs release in an isolated temporary directory on a loopback port. It compares complete field maps for the selected queries, excluding database-owned stream metadata from annotated input rows. The tests do not download the executable.

```sh
go test -race ./internal/aggregate
OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod \
  go test -count=1 -run '^TestAggregateReferenceCompatibility$' ./internal/aggregate
```
