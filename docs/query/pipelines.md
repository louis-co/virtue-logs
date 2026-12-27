# LogsQL pipelines

Use a [selector](filters.md) to choose events, then add pipes from left to right. Each pipe sees the previous result, including new or renamed fields. The examples below use the [synthetic checkout events](../../tests/query/testdata/events.ndjson) in tenant `7:9`. Twelve of the fifteen rows fall in the interval from 12:00:00 inclusive to 12:00:40 exclusive on June 1, 2026 UTC.

Run the examples against an isolated temporary store without setting up a server.

```sh
go test -count=1 -v -run '^TestLocalLanguage$/^examples$' ./tests/query-language
```

The [example suite](../../tests/query-language/examples_test.go) ingests the fixture through HTTP and checks every output row. For your own data, paste the expressions into the explorer or [terminal client](../integrations/cli.md). See the [HTTP guide](compatibility.md) for request parameters and differences between systems.

## Find the slowest events per app

```logsql
* | sort by (ms desc,id) partition by (app) limit 2 rank as pos
  | sort by (app,pos)
  | fields app,id,pos
```

The first sort ranks each app's requests by descending latency, breaking ties by ID. The second puts the resulting groups in a predictable order.

| app | id | pos |
| --- | --- | ---: |
| cart | h | 1 |
| cart | e | 2 |
| queue | d | 1 |
| queue | i | 2 |
| worker | k | 1 |

Use `order` as an alias for `sort`. The `by` keyword is optional. Use `asc` or `desc` on a field, or `desc` after the full key list to reverse the comparison. A bare `sort` compares whole rows in projection order, with event time leading for unprojected records. Specify the keys when column order matters.

`first 2 by (ms,id)` selects the smallest two rows. `last 2 by (ms,id)` selects the largest two in reverse order. Both default to one row and accept `partition by` and `rank as`. A partitioned `sort` needs a positive inline limit. Ranks start at 1 in each partition, before the offset. Give the rank a new field name to avoid a collision.

A bounded sort keeps at most `offset + limit` candidates per partition. Consecutive `offset` or `skip` and `limit` or `head` pipes on an ordinary sort use the same bounded ranking. A standalone `head` or `limit` defaults to 10. An inline `sort by (ms) limit 4 offset 1` skips the first row and returns up to four. With separate pipes, `sort by (ms) | limit 4 | offset 1` returns up to three.

Text is naturally ordered, so `host2` comes before `host10`. A full sort compares plain numeric strings by magnitude and uses natural text order for unit suffixes. A bounded sort also recognizes durations and byte sizes by magnitude. For reproducible mixed-unit results, normalize the field before sorting. On `stats_query_range` a bounded sort after `stats` ranks each timestamp separately.

## Count and inspect values

```logsql
* | top 2 by (app) hits as logs rank as pos
```

This gives `cart` nine events at position 1 and `queue` two at position 2. `top` defaults to ten groups. It counts every group before choosing the winners. A small output limit alone does not bound the number of groups counted.

| Pipe | Use |
| --- | --- |
| `uniq by (app,zone) with hits` | Count distinct field tuples. Omit `with hits` for just the tuples. Add a sort to control display order. |
| `field_names filter "trace" as key` | Find matching field names and count nonempty occurrences. |
| `field_values app filter "ar" limit 10` | Count values containing a literal substring. Absent ordinary fields can form an empty group. |
| `facets 3 max_values_per_field 100 max_value_len 80 keep_const_fields` | Get up to three frequent nonempty values per field. Exclude fields that exceed either cap. The length is in bytes. |
| `sample 10` | Keep each input independently with probability 1/10. A sample size can vary on each run. |

A positive limit on `uniq` or `field_values` caps the distinct values retained. If more groups occur, the selected subset is arbitrary and its hit counts are zero. Counts remain exact when every group fits. A group named `hits` or `rank` keeps its value and a colliding output name gains an `s`.

`facets` defaults to ten values per field, at most 10,000 distinct values and 256 bytes per value. It omits fields constant across all selected rows unless `keep_const_fields` is present. Open VLogs counts present sparse fields exactly in `field_names`. The [reference API may estimate them from blocks](compatibility.md#measured-differences).

## Correlate events

Look up the traces with a cart error, then return every cart event in those traces.

```logsql
options(global_filter=(app:=cart))
trace:in(level:=error | fields trace) | sort by (id) | fields id
```

The result is `b, c, e, f, h`. A membership subquery must end with a single output field from `fields`, `keep` or `uniq`. Subqueries inherit the request tenant and access restrictions. A lookup inside an HTTP `extra_filters` expression also observes the other constraints. Access policies themselves cannot contain subqueries.

Use a [filter](filters.md) after a calculation with `filter`, `where` or a field-qualified expression, including quoted names.

```logsql
* | stats by (zone) count() as "matching events" | "matching events":>5
```

This keeps the EU zone and its ten events. Consecutive leading filters join the original selector with logical AND. Filters after a transformation operate on the transformed rows.

To compare totals with errors, use a left join.

```logsql
* | stats by (app) count() logs
  | join by (app) (level:=error | stats by (app) count() errors)
  | sort by (app)
```

The queue keeps its two events and has no `errors` field. Adding `inner` drops unmatched rows. Each matching right row produces a separate result. Existing left values win on name collisions. A `prefix` qualifies new right fields while leaving the join keys unchanged. A small inline lookup can use `rows(...)`.

```logsql
* | join by (app) rows({app:cart,team:checkout},{app:queue,team:ops}) inner prefix owner.
  | fields app,owner.team
  | uniq by (app,owner.team) with hits
  | sort by (app)
```

`union` appends the second result, preserving duplicates. It accepts a parenthesized query or literal rows. For example, `level:=error | fields id | union (id:=c | fields id) | sort by(id)` produces `c, c, h, k`. Keep right-hand inputs small. Joins, unions and membership subqueries share a retained-input memory budget. An unbounded sort, a large group count or an expanded join can also exhaust a stage's memory allowance.

## Read nearby events

```logsql
id:=c | stream_context before 1 after 1 | fields id,_msg
```

The result contains `b`, `c` and `e` from the same cart stream. `d` belongs to a different stream. Put `stream_context` directly after the selector and any leading filters. Supply `before`, `after` or both, up to 10,000 neighbors per direction. The optional final `time_window 10s` changes the default one-hour window. Negative windows are rejected.

For each selected stream the window expands the span between its first and last matching events. The upper edge includes the precision of the rendered timestamp at whole seconds, milliseconds or microseconds. Multiple anchors produce `---` separator records. Neighbors may be outside the HTTP interval unless a server time budget confines the scan. Tenant, policy, extra filters and redactions still apply. Hidden labels never merge the underlying streams during this lookup.

## Set request options

Put `options(...)` before the selector. A supplied HTTP `time` anchors relative filters. Otherwise an explicit `end` uses the last included instant, one nanosecond before `end`, before bucket alignment. With neither value the query uses the current clock. Access-policy time checks use the server clock.

| Option | Effect |
| --- | --- |
| `global_filter=(app:=cart)` | Apply a shared selector to this query and its children. A nested definition can replace this user-provided selector. |
| `ignore_global_time_filter=true` | Remove the implicit HTTP interval in this scope. Explicit event predicates and the server time budget still apply. |
| `time_offset=10s` | Read ten seconds earlier and shift returned event timestamps forward ten seconds before subsequent pipes. |
| `allow_partial_response=true` | Allow partial results from a source supporting partial reads. The query option overrides the HTTP value. |
| `parallel_readers=2` | Request parallel reads of immutable parts. Local storage runs at most eight readers at once. |
| `concurrency=2` | Supply the reader count when `parallel_readers` is unset, capped at 2,000 before the storage limit. This setting controls readers in Open VLogs. It does not impose an operating-system CPU quota. |

```logsql
options(global_filter=(app:=cart),time_offset=10s)
level:=error | fields id,_time | sort by (id)
```

Event `c` appears at `2026-06-01T12:00:10.000000001Z`. Event `h` appears at `2026-06-01T12:00:30Z`. Offsets that would wrap a scan boundary or turn an explicit bound into an open one are rejected.

## Inspect execution

* `query_stats` reports rows, blocks, values, timestamps, bytes and elapsed nanoseconds. `RowsFound` counts matching input rows, including subqueries. It can exceed the output count after aggregation. `BlocksSkipped` is an Open VLogs extension. Header and bloom index counters are zero when their data is already resident in memory.
* `blocks_count [as n]` counts nonempty input batches. An empty selection returns no count row. Block counts and byte sizes depend on the engine and storage layout.
* `block_stats` describes physical columns with `field`, `type`, `rows`, `values_bytes`, `bloom_bytes`, `dict_items`, `dict_bytes`, `part_path` and, when homogeneous, `_stream`. Pending and transformed batches use `inmemory`. Restricted queries cannot request block details because they can reveal field names and stream labels.
* `generate_sequence N` emits integers `0` through `N-1` in `_msg`, in bounded batches. As the first pipe it skips the source scan. The local cap is 100 million rows. Try `* | generate_sequence 5 | sort by (_msg desc) | offset 1 | limit 2` to get `3` then `2`.

Open VLogs limits one compiled query to 256 selector and pipe components, eight nested subquery levels and 64 total subqueries. Configured HTTP query length, tenant restrictions and server budgets also apply.

## Reproduce the checks

The [comparison suite](../../tests/query-language) follows the [VictoriaLogs LogsQL documentation](https://github.com/VictoriaMetrics/VictoriaLogs/blob/v1.57.0/docs/victorialogs/logsql.md) and uses an optional trusted [v1.57.0 executable](https://github.com/VictoriaMetrics/VictoriaLogs/releases/tag/v1.57.0). It starts two fresh loopback HTTP services, the Open VLogs ingestion and query handlers backed by a temporary store, and the released VictoriaLogs executable. No production server or customer data is involved.

```sh
go test -race -count=1 ./internal/search ./tests/query-language
OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod \
  go test -race -count=3 -run '^TestLanguage$' ./tests/query-language
```

On December 26, 2026, 1,056 comparisons passed on each of three fresh reference runs. The local suite ran 1,233 checks, including rejection cases and additional accepted syntax tested locally. These counts overlap. The suite checks HTTP status, content type, fields, duplicate rows and values. Ranked output, stable sorted rows and timestamps within each matrix series retain their order. Unordered rows and independent matrix series may arrive in different orders. Facet ties, arbitrary capped subsets, random samples and physical profiles use explicit behavioral assertions.

The checks cover a synthetic single-node workload. They do not establish full language equivalence, identical physical counters, distributed behavior or throughput. For individual operators see [transformations](transformations.md), [aggregations](aggregates.md) and the [API compatibility results](compatibility.md).
