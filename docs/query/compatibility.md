# Query compatibility with VictoriaLogs

Open VLogs targets the [VictoriaLogs query APIs](https://docs.victoriametrics.com/victorialogs/querying/) and [LogsQL](https://docs.victoriametrics.com/victorialogs/logsql/). The [HTTP comparison suite](../../tests/query) runs both servers against the same synthetic inputs. It exercises 14 read routes. Its results apply to these requests and this release. Test your own dashboards, policies and data before [moving a tenant](../migration.md).

## Reproduce the comparison

Use a trusted local executable from [VictoriaLogs v1.57.0](https://github.com/VictoriaMetrics/VictoriaLogs/releases/tag/v1.57.0). The reference build reported `victoria-logs-20261225-122015-tags-v1.57.0-0-g0df6f2010a`. The dashboard and alert cases use the tagged [HTTP examples](https://github.com/VictoriaMetrics/VictoriaLogs/blob/v1.57.0/docs/victorialogs/querying/README.md#querying-log-stats) and [LogsQL guide](https://github.com/VictoriaMetrics/VictoriaLogs/blob/v1.57.0/docs/victorialogs/logsql.md#running_stats-pipe). From the repository root, run the following commands.

```sh
export OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod
export GOMAXPROCS=3
go test -count=3 ./tests/query ./tests/query-language
go test -race -count=1 ./internal/search ./internal/ql ./internal/aggregate ./internal/transform \
  ./internal/predicate ./internal/logmcp ./tests/query ./tests/query-language
```

The first suite skips when the environment variable is absent. It builds `cmd/open-vlogs`, starts both binaries on separate loopback ports in UTC with empty temporary storage, sends actual HTTP requests and removes the test data on exit. The reference executable stays outside the project. No running database, account or production logs are needed.

The [fixture](../../tests/query/testdata/events.ndjson) includes 15 events in account 7, project 9, with four stream label combinations, sparse fields, Unicode, quotes, structured payloads and adjacent nanoseconds. Twelve events fall in the default 40-second window. Two additional events in projects `7:10` and `9:0` test isolation. The live-tail checks use separate recent histories and new arrivals.

On 2026-12-26 with Go 1.26.12, three consecutive runs passed with fresh server pairs. The 755 named HTTP scenarios include 667 direct response comparisons (including 96 [numeric edge cases](../../tests/query/nonfinite_test.go), 22 [ranking cases](../../tests/query/ranking_test.go), 28 [totals and stream boundary cases](../../tests/query/reduction_stability_test.go), 51 [additional filter cases](../../tests/query/additional_filters_test.go), 42 [mixed ranking cases](../../tests/query/mixed_ranking_test.go), 28 [projected totals](../../tests/query/numeric_projection_test.go) and 15 [grouped calculations](../../tests/query/numeric_grouping_test.go)), 34 [projected label checks](../../tests/query/projected_labels_test.go) and 36 [metric name checks](../../tests/query/metric_names_test.go) with common expectations for both binaries, plus 18 checks with specialized assertions. Six of those 18 record specific differences between products. Each server's live-tail child test belongs to the same scenario. The [language suite](pipelines.md#reproduce-the-checks) runs separately. The eight packages above also passed with the race detector.

| Endpoint under `/select/logsql/` unless marked | Cases | Coverage |
| --- | ---: | --- |
| `query` | 323 | Numeric input spellings, non-finite and computed values, nanosecond boundaries, wall clock, window keys, UTF-8, CSV, ordering, ranking, filters, hidden fields, subqueries, scoped joins, literal rows, unions and overlapping context windows |
| `query_time_range` | 47 | Parsed bounds, shortened dates, fallbacks, relative times, Unix epoch, global filters, offsets, subqueries and invalid expressions |
| `hits` | 23 | Subsecond buckets, offsets, repeated grouping fields, overflow series, sparse labels and stopping before timestamp writes |
| `stats_query` | 112 | Instant vectors, grouped measurements, alert ratios, rates, example labels, windows, histograms, aliases, arithmetic, ranking and invalid post-aggregation pipes |
| `stats_query_range` | 148 | Range matrices, edge buckets, cumulative and previous values, nested statistics, timestamp-specific pages, projected labels and rejected timestamp writes |
| `field_names`, `field_values` | 4 + 12 | Projections, sparse fields, filtering, absent values, overflow and a literal field named `hits` |
| `stream_field_names`, `stream_field_values` | 2 + 4 | Label discovery, missing labels and projection |
| `streams`, `stream_ids` | 2 + 1 | Selector lookup and round-trips through each server's own identifiers |
| `facets` | 6 | Sparse values, constant fields, cardinality and length caps, top values and empty results |
| `tail` | 17 | History, delayed delivery, moving time filters, refreshed joins and membership, overlapping refreshes, simultaneous arrivals, isolation, invalid queries, unsupported stages and malformed durations |
| `/select/tenant_ids` | 3 | Tenant discovery across accounts and narrow or empty time windows |

The suite compares HTTP status and media types, tenant response headers where applicable, response structure and actual values. It checks error envelopes and requires diagnostics while allowing different wording. Unordered rows are compared as multisets so duplicates remain visible. Ordered requests retain row order. Series may appear in a different order, but timestamps and values within each series remain ordered. The explicit projection test checks column order, and CSV records go through a CSV parser.

The other twelve specialized checks validate opaque IDs through actual selections, limited metadata through membership and zero counts, relative filters and `math now()` against request clocks, and live subscriptions with history, delayed windows, moving predicates and simultaneous arrivals. Successful direct comparisons on tenant-scoped data routes also require `VL-Partial-Response: false`.

The [separate transformation comparison](transform-compatibility.md) adds 55 cases covering extraction, sparse projections, packing, CSV headers, escaping and rejected syntax.

## Live tail delivery

The [live tail](https://docs.victoriametrics.com/victorialogs/querying/#live-tailing) defaults to a five-second history ending five seconds behind the wall clock, refreshed once a second. At noon, `start_offset=20s&offset=30s` first covers 11:59:10 through 11:59:30. Younger records, including those present before subscription, wait until their timestamps are eligible. `time_offset` shifts source timestamps before selection. A pipe such as `time_add` changes the output after selection.

Relative filters follow the delayed boundary on every tick, including when an HTTP `time` parameter is present. Access policies and `math now()` use wall time. The next refresh reconsiders the last five seconds of unmatched rows even with `start_offset=0s`. An eligible record is emitted once. Two records with the same timestamp are distinct. Open VLogs also processes late live commits that fall outside the release's five-second rescan, subject to the same filters.

For [membership and join lookups](../../tests/query/tail_lookups_test.go), a refresh with eligible events reads the current lookup rows once per query. The lookup can match data older than the initial history. It retains the subscription’s tenant and access restrictions. A new lookup can release a waiting event during the five-second overlap. It cannot cause an event already delivered to be emitted again. Idle refreshes skip the lookup.

A refresh can return up to 10,000 matching events. Pending data is subject to [query memory limits](shared-memory.md). A slow subscriber can be disconnected. Check the response trailer for errors and query the missed interval after reconnecting.

## Inspect a query time range

`/select/logsql/query_time_range` returns the required interval inferred from the initial filter. This route was identified through the released server's `/metrics` and exercised directly. Open VLogs parses and validates the expression without executing its subqueries or reading log storage.

```sh
curl -fsS http://127.0.0.1:9428/select/logsql/query_time_range \
  --data-urlencode 'query=_time:[2026-06-01T12:00:00Z,2026-06-01T12:00:10Z) level:=error'
```

```json
{"start":"2026-06-01T12:00:00Z","end":"2026-06-01T12:00:09.999999999Z","hasTimeFilter":true}
```

An inferred end is inclusive. An HTTP fallback `end` is returned unchanged. HTTP `start` and `end` only fill missing sides. A missing fallback uses the corresponding signed nanosecond limit. An unconstrained selector returns `hasTimeFilter: false` even with HTTP bounds. Consecutive initial `filter` stages contribute to the interval. A filter after a sort and time conditions inside independent subqueries do not set the outer interval. Explicit epoch-zero bounds remain distinguishable from omitted bounds.

## Time buckets and pagination

HTTP `start`, `end` and `time` accept shortened calendar timestamps. For example, `2026-06-01Z` means midnight UTC and `2026-06-01T14+02:00` means noon UTC. Four digits alone denote a year. Use `Z` or a numeric offset to avoid relying on the server timezone. Open VLogs rejects dates outside the signed Unix nanosecond range.

The instant query `_time:1d | stats by (level) count(*)` with `time=2026-06-02Z` counts the previous UTC day. The evaluation time anchors the selector and sample timestamp. `math now()` reads the wall clock, which advances on each live refresh. For reproducible historical calculations use an explicit timestamp in the math expression.

Before the aggregation, `stats_query_range` rejects pipes that explicitly assign or drop `_time`, even if their condition never matches. Write a derived timestamp to a separate field. `hits` stops at the first such pipe and still applies earlier filters. The instant endpoint allows timestamp transformations before aggregation. See [series windows](aggregates.md#running-and-total-series) for cumulative charts and rates.

`extra_filters` and `extra_stream_filters` accept a filter followed by more filter stages. For example, `extra_filters=service:=api | filter status:>=500` requires both conditions. Each `or` stays within its stage. Use the main query for transformations, sorting and result limits. Open VLogs rejects even a no-op `offset 0` here, which the reference can optimize away.

For historical requests, `time` or `end` anchors relative filters in the query. A relative `extra_filters` expression uses the request clock, including inside its membership subqueries. Use absolute limits to replay a historical interval. These extra conditions apply to the original event time before `time_offset`. If storage nodes would need two different clocks, the frontend reads the rows and applies both constraints locally.

An instant `rate()` or `rate_sum(ms)` uses the intersection of the requested interval and applicable time filters. Three events in ten seconds return 0.3 even when the HTTP window is forty seconds. For a grouped rate the explicit bucket width takes precedence.

[Computed equality tests](../../tests/query/computed_equality_test.go) distinguish a floating point result from a string or an integer count. For example, `math errors/n ratio | filter ratio:=1.0` can match a computed value displayed as `1`. A conditional overwrite makes Open VLogs treat that column as text for the rest of the stage, while the reference may preserve numeric comparisons in untouched blocks. For alert labels, `row_max` and `row_min` retain the order of explicitly selected fields. `row_any` sorts its selected fields. List fields explicitly when exact label identity matters because unrestricted projections can depend on storage order.

An explicit `__name__` label takes precedence over the generated metric name. For example, `* | stats by (app) count() c | rename app as __name__` keeps different apps separate. Where the release emits duplicate JSON keys, Open VLogs writes the final decoded value once. Range results keep distinct measurements separate even when both have the same visible labels. Give each measurement a distinguishable label if an alerting tool rejects duplicate label sets.

For ordinary event selection, `start` is inclusive and `end` is exclusive. With a duration `step`, implicit HTTP bounds may expand to whole buckets, including records in the portions before or after the requested instants. Bucket timestamps mark the start. A positive bucket `offset` shifts boundaries earlier. Supply an explicit LogsQL time predicate or a repeated `extra_filters` constraint when a chart must count only events in a precise window.

The Open VLogs explorer passes `exact_time_range=1` to `hits` and `stats_query_range`. This optional Open VLogs extension clips the first and last buckets to the same half-open interval as the event table. Labels still identify the bucket start. Clients that omit this option retain the whole-bucket behavior.

```sh
curl -fsS http://127.0.0.1:9428/select/logsql/stats_query_range \
  --data-urlencode 'query=* | stats by (app) count() n | sort by (n desc,app) | limit 1' \
  --data-urlencode 'start=2026-06-01T12:00:03Z' \
  --data-urlencode 'end=2026-06-01T12:00:27Z' \
  --data-urlencode 'step=10s' \
  --data-urlencode 'extra_filters=_time:[2026-06-01T12:00:03Z,2026-06-01T12:00:27Z)'
```

Here the bounded sort selects one app per timestamp. A standalone `limit` after ranged statistics is invalid. On raw `query` requests, `sort_direction` requires a positive HTTP `limit`. An HTTP `offset` without a limit is validated and ignored. A LogsQL `offset` pipe still operates on the incoming rows. Give ties an explicit secondary sort field to obtain repeatable pages.

The server checks the effective time budget after alignment. Its policies and filters also apply to nested searches and surrounding records. The [MCP integration](../integrations/mcp.md) adds explicit time constraints to bucketed requests and disallows query options and context expansion to keep its own requested interval bounded.

## Measured differences

| Scenario | VictoriaLogs v1.57.0 result in the fixture | Open VLogs result |
| --- | --- | --- |
| `field_names` on sparse events | `extra.flag` has 12 hits, consistent with counting rows in blocks containing the field | Seven events contain a nonempty value and give seven hits |
| `/select/tenant_ids` from 12:00:10 through 12:00:40 UTC | All three tenants with records that UTC day | Only `7:9` has an event within the requested interval |
| `id:=c \| stream_context before 1 after 1` with `extra_filters=level:=error` | Events `b,c,e` including unfiltered neighbors | Events `c,h`, the selected error and the next permitted neighbor |
| `hidden_fields_filters=app` on event `b` | Raw field removed, but `_stream` still contains the app | The label is removed from `_stream` too. The visible stream identifier reflects the remaining labels |
| `* \| stats count() n \| fields n` with a 10-second step | Four samples share the evaluation timestamp after projection | Four samples retain their individual bucket starts |
| `* \| stats count() n` with a 1 ns step across the first two events | Two samples both have timestamp `1780315200` | The second timestamp is `1780315200.000000001`. Read JSON numbers as decimals to retain all digits |

For portability, include `_time` explicitly when projecting range statistics. Use stream selectors and event fields for migration checks. Stream IDs are opaque and their suffixes differ. An ID returned by a given server must select the same full stream and rows on that server.

Other exploratory comparisons found that a conditional `format` after aggregation can leave an unmatched label absent or empty in VictoriaLogs. Open VLogs emits the empty label consistently. For stable alert identities, supply a default value for every series. Explicitly name calculations and project existing fields. Implicit conditional names can differ in quoting and VictoriaLogs can return empty measurements for absent projected fields. Raw running counts also differed for events one nanosecond apart. Open VLogs orders the window by integer event time. See [numeric aggregation differences](aggregates.md#compatibility-and-limits) for unit-suffixed values.

Other implementation choices matter for some clients. Open VLogs accepts numeric seconds for chart steps and `format=json` or `format=ndjson` as aliases for default newline-delimited JSON. Use durations and omit `format` on both products, or use `format=csv`. Empty JSON filter lists are rejected to avoid silently dropping a constraint. Use nonempty string lists. The local tail requires a projection retaining `_time`, rejects sampling and negative delays, and enforces a minimum 10 ms refresh interval. A configured server time budget also limits surrounding-record lookup to the approved scan interval.

These tests use single-node processes. They do not measure throughput, storage layout, distributed partial responses, storage-specific diagnostics or the behavior of every LogsQL expression. See the [filter guide](filters.md), [transformations](transformations.md) and [aggregations](aggregates.md) for additional examples and limits.
