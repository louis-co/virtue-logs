# VictoriaLogs query and exploration compatibility

Research snapshot, 2026-12-25. This is a target inventory and a proposed acceptance suite. It makes no statement about which features Open VLogs currently implements. The examples below use synthetic events. Use the linked public contracts as the reference when changing expected results.

## Delivery priorities

| Priority | User workflow | Evidence needed |
|---|---|---|
| P0 | Find an incident across shippers | Ingest a mixture of protocols into two tenants, restart, then find the same trace using the API and explorer. Preserve timestamps at nanosecond precision. |
| P0 | Narrow a busy log feed | Full-text search, stream selectors, time selection, field/value suggestions, independent volume and facet queries, stable paging, row inspection, grouped logs, raw JSON, link sharing, CSV and live tail. |
| P0 | Keep data scoped | Scope every scan, subquery, context lookup and metadata call. Verify policy enforcement before evaluating user expressions. Bound memory, queue time, execution time and ingestion-to-tail lag. |
| P1 | Explain a spike | Parse structured messages, rank patterns, fetch neighbors within a stream, compute conditional counts/latencies, compare historical periods and chart grouped results. |
| P1 | Reuse existing clients | Test the actual CLI, Grafana, Perses and agent clients against a clean instance, including empty results and HTTP errors. |
| P2 | Cover the language and operational edge cases | Finish advanced options, type-aware comparisons, windowed statistics, joins, row/array transformations, profiling, partial results and cancellation. Test each explicitly. |

The product page emphasizes investigation across arbitrary structured and unstructured fields, access from several clients, live updates, nearby records and downloadable data. Claims about performance and compression require independent measurements with the same dataset, retention, query selection and hardware. See the [VictoriaLogs product overview](https://victoriametrics.com/products/victorialogs/) and [data model](https://docs.victoriametrics.com/victorialogs/keyconcepts/).

## Wire contracts

The base URL for the examples is `http://localhost:9428`. All paths in the table are relative to **/select/logsql/**. Support percent-encoded GET and form-encoded POST, repeated keys and quoted non-ASCII values. Rows are flat JSON objects with string values. The canonical fields are `_msg`, `_time`, `_stream` and `_stream_id`. An absent field behaves like an empty string. Keep label sets distinct from the complete event. The stream selector for a source without labels is `{}`. Check [querying](https://docs.victoriametrics.com/victorialogs/querying/) and [stream fields](https://docs.victoriametrics.com/victorialogs/keyconcepts/#stream-fields).

| Endpoint | Inputs and processing | Response and tests |
|---|---|---|
| [query](https://docs.victoriametrics.com/victorialogs/querying/#querying-logs) | Require `query`. Optional `limit` takes the newest matching records. With it, `offset` skips records and `sort_direction=asc` selects the oldest. A sort stage or loss of `_time` supersedes this direction. | Stream newline-delimited JSON. Unbounded reads have no order guarantee. Order keys lexically unless explicit projection or aggregation defines them. For `format=csv`, emit a header and consistently quote embedded delimiter, newline and double quote characters. Detect the union of keys for heterogeneous records. |
| [query_time_range](../query/compatibility.md#inspect-a-query-time-range) | Observed on the v1.56.0 server. Parse the initial LogsQL selector, including leading filter stages, without fetching records. HTTP `start` and `end` supply missing bounds. | Return `start`, `end` and `hasTimeFilter`. A parsed filter's upper bound is inclusive. HTTP fallback bounds retain their original values. |
| [tail](https://docs.victoriametrics.com/victorialogs/querying/#live-tailing) | Support `start_offset` for initial history, `refresh_interval` (default 1s), `offset` for delivery delay (default 5s). Keep `_time`. Reject aggregating, reordering and limiting stages. | Flush individual NDJSON records. Preserve order within a stream. Repeated messages with identical timestamps can be separate events. Test late arrivals, cancellation and the documented error beyond 10,000 matches at one check. |
| [hits](https://docs.victoriametrics.com/victorialogs/querying/#querying-hits-stats) | Use `step`, timezone `offset`, repeated `field` grouping and `fields_limit`. Group overflow into a single series with empty labels. | `{"hits":[{"fields":{"app":"cart"},"timestamps":["2026-06-01T12:00:00Z"],"values":[3],"total":3}]}`. Align sorted buckets, carry numeric counts, count all matches independently of the page. |
| [facets](https://docs.victoriametrics.com/victorialogs/querying/#querying-facets) | `limit` caps values per field. Skip fields beyond `max_values_per_field` or `max_value_len` bytes. Default to hiding constants. Support `keep_const_fields=1`. | `{"facets":[{"field_name":"level","values":[{"field_value":"debug","hits":4}]}]}`. Use non-empty values. High-cardinality and overlong fields should disappear cleanly. |
| [stats_query](https://docs.victoriametrics.com/victorialogs/querying/#querying-log-stats) | Require an aggregation. `time` is the evaluation instant for relative filters. Group keys become labels. Aggregates become names, with one series per measure. | `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"n","app":"cart"},"value":[1780315200,"3"]}]}}`. Seconds are numbers. Samples are strings. |
| [stats_query_range](https://docs.victoriametrics.com/victorialogs/querying/#querying-log-range-stats) | Use `step` and optional timezone `offset`. Reject changes to or loss of `_time` before aggregation. | Same envelope with `resultType:"matrix"` and `values:[[seconds,"number"],...]`. Timestamps denote interval **starts**. In v1.56.0 the HTTP interval expands to whole buckets and can include events beyond both bounds. Add an explicit [time predicate](../query/compatibility.md#time-buckets-and-pagination) when the selected instants must remain exact. |
| [field_names](https://docs.victoriametrics.com/victorialogs/querying/#querying-field-names), [field_values](https://docs.victoriametrics.com/victorialogs/querying/#querying-field-values) | Use `field` for values. `filter` searches for a substring. | `{"values":[{"value":"cart","hits":3}]}`. Count matching records. When values are capped by `limit` and exact counts are unavailable, return zero counts for the arbitrary subset. |
| [stream_field_names](https://docs.victoriametrics.com/victorialogs/querying/#querying-stream-field-names), [stream_field_values](https://docs.victoriametrics.com/victorialogs/querying/#querying-stream-field-values) | Same pattern restricted to labels. | Same values envelope. Verify an indexed ordinary event field is absent from the stream metadata. |
| [streams](https://docs.victoriametrics.com/victorialogs/querying/#querying-streams), [stream_ids](https://docs.victoriametrics.com/victorialogs/querying/#querying-stream_ids) | Return selectors or identifiers. Same limit caveat as field values. | Same values envelope. A returned selector and its ID must find identical records in the same tenant. |

- [Tenant enumeration](https://docs.victoriametrics.com/victorialogs/querying/#querying-tenants) is **/select/tenant_ids**. Expect an array like `[{"account_id":7,"project_id":9}]` for a matching time range. Require an absent or empty `AccountID` and protect this administrative route separately. All tenant-specific endpoints default to 0/0 and use unsigned 32-bit `AccountID` and `ProjectID` request headers. Echo effective tenant and report `VL-Request-Duration-Seconds` to the first byte.
- `start` is inclusive and `end` exclusive. Omission means unbounded on that side. Test epoch, ISO/RFC timestamps, `now` and duration forms. Inject time constraints into subqueries unless their query options explicitly disable that behavior. Metadata, hits and facets accept `ignore_pipes=1` so exploration can work with transformed queries.
- [Extra filters](https://docs.victoriametrics.com/victorialogs/querying/#extra-filters) include repeated `extra_filters` and `extra_stream_filters`. Intersect all supplied constraints including inside joins, unions, membership queries and context. Accept native filters or JSON objects with string and string-list values for exact matching. If a reverse proxy supplies policy, clients must have no path around it.
- [Hidden fields](https://docs.victoriametrics.com/victorialogs/querying/#hidden-fields) accept repeated `hidden_fields_filters` as CSV names/prefixes or JSON arrays. Hide before user predicates, aggregation, sorting and discovery. The upstream model keeps labels searchable inside `_stream`, so keep sensitive values out of stream labels.
- [Partial reads](https://docs.victoriametrics.com/victorialogs/querying/#partial-responses) default to HTTP 502 for unavailable storage. The LogsQL option `allow_partial_response` overrides the HTTP parameter, which overrides the server default. Return `VL-Partial-Response` as `false`, `true` or `unknown` when the status of an allowed streamed partial result cannot yet be determined.
- [Resource limits](https://docs.victoriametrics.com/victorialogs/querying/#resource-usage-limits) include `-search.maxQueryTimeRange`, `-search.maxQueryDuration`, `-search.maxConcurrentRequests`, `-search.maxQueueDuration` and a shared memory budget for expensive stages. A client `timeout` may shorten execution. Verify reader backpressure, immediate cancellation and release of query slots after failure.

## LogsQL inventory

Build a lexer that understands nested delimiters, mixed range brackets and quote modes before splitting pipelines. A leading filter is mandatory. `*` selects everything. Newlines, trailing semicolon, end-of-line `#` comments, raw backticks, single quotes and escaped double quotes all matter. Preserve delimiters inside strings and regexes. See [syntax](https://docs.victoriametrics.com/victorialogs/logsql/#query-syntax), [literals](https://docs.victoriametrics.com/victorialogs/logsql/#string-literals) and [examples](https://docs.victoriametrics.com/victorialogs/logsql-examples/).

### Predicate families

| Family | Cases to parse and distinguish |
|---|---|
| [Text](https://docs.victoriametrics.com/victorialogs/logsql/#filters) | Bare term on `_msg`. Field scope `app:cart`, prefix scope `k8s.*:east`, all fields `*:east`. Word boundaries use Unicode letters, digits and underscore. Preserve punctuation and whitespace in phrases. `fail*` is a word prefix, `*ail*` a substring, `=fail` a whole-value match and `=fail*` an anchored prefix. |
| [Composition](https://docs.victoriametrics.com/victorialogs/logsql/#logical-filter) | Parentheses override precedence. `NOT`, `-`, `!` bind above explicit or implied `AND`, which binds above `OR`. Support negatives `!=`, `!~`, nested field groups and escaped RE2 `~` expressions. Match case by default. Test `i()`, `contains_common_case()`, `equals_common_case()`, `seq()`, `contains_all()`, `contains_any()`, `in()` and `json_array_contains_any()`. |
| [Presence](https://docs.victoriametrics.com/victorialogs/logsql/#empty-value-filter) | `f:""` matches missing or empty. `f:*` requires non-empty. `f:in(*)`, `f:contains_any(*)` and `f:contains_all(*)` accept missing fields too. `eq_string` and `contains_string` evaluate constant inputs. |
| [Patterns](https://docs.victoriametrics.com/victorialogs/logsql/#pattern-match-filter) | `pattern_match` anywhere, `pattern_match_full`, `pattern_match_prefix`, `pattern_match_suffix`. Recognize `<N>`, `<W>`, `<UUID>`, `<IP4>`, `<TIME>`, `<DATE>`, `<DATETIME>`. Round-trip canonical patterns generated by `collapse_nums prettify`. |
| [Ranges](https://docs.victoriametrics.com/victorialogs/logsql/#range-filter) | `>`, `>=`, `<`, `<=` for numeric, IP or string values. Numeric `range(a,b)` excludes both ends, square brackets include. Include infinities. `string_range` uses a half-open interval. `len_range` includes endpoints. `ipv4_range` and `ipv6_range` cover CIDR and address pairs. Verify `eq_field`, `lt_field`, `le_field`, plus actual storage `value_type`. |
| [Time](https://docs.victoriametrics.com/victorialogs/logsql/#time-filter) | Handle relative ages, absolute comparisons, inclusive/exclusive mixed ranges, year through second precision, zone offsets, `offset`, `day_range` and `week_range`. With durations `_time:>1h` means older than one hour. Date-only values represent the whole indicated calendar period. Honor server timezone unless overridden. |
| [Streams](https://docs.victoriametrics.com/victorialogs/logsql/#stream-filter) | `{app="cart",zone=~"eu-.*"}` and `_stream:{...}` look only at labels. Exercise anchored regexes, `!=`, `!~`, `in`, `not_in`. `_stream_id` supports exact and multi-value matching. |
| [Subqueries](https://docs.victoriametrics.com/victorialogs/logsql/#subquery-filter) | Use a single output field from `fields` or `uniq` inside `in`, `contains_all` and `contains_any`. Deduplicate matching keys. Bound recursion, work and output cardinality. |

Support [numeric](https://docs.victoriametrics.com/victorialogs/logsql/#numeric-values) values with underscores, signs, floating point, decimal byte multipliers up to TB, binary through TiB and concatenated units. [Durations](https://docs.victoriametrics.com/victorialogs/logsql/#duration-values) use ns, µs, ms, s, m, h, d, w and y (365 days). Normalize to nanoseconds. [Query options](https://docs.victoriametrics.com/victorialogs/logsql/#query-options) include `concurrency`, `parallel_readers`, `allow_partial_response`, `ignore_global_time_filter`, `global_filter` and `time_offset`. For historical comparison, shift time bounds back before fetching and shift returned timestamps forward before pipe evaluation. Never relax server-side scope with an expression option.

### Pipe stages and aliases

The [pipe reference](https://docs.victoriametrics.com/victorialogs/logsql/#pipes) defines 50 named stages. This grouping is a parser and test checklist.

| Area | Names | Important variants |
|---|---|---|
| Projection | `fields` / `keep`, `delete` / `del` / `drop` / `rm`, `copy` / `cp`, `rename` / `mv`, `drop_empty_fields` | Preserve order, wildcard prefixes, prefix replacement, multi-field mapping, optional `as`, and dropping empty rows. |
| Row selection | `filter` / `where`, `limit` / `head`, `offset` / `skip`, `sample` | A field-qualified predicate can omit `filter`. Pipeline limit follows input order. Sample roughly one row in N. |
| Ordering | `sort` / `order`, `first`, `last` | Natural ordering, mixed key directions, overall reverse, inline `offset`, `limit`, `rank as`, `partition by` and optional `by`. First and last sort themselves. |
| Distribution | `top`, `uniq`, `field_names`, `field_values`, `facets` | Top defaults to 10, includes `hits`, optional alias and rank. Uniq supports tuples, `with hits` and inline limit. Metadata supports substring filters. Facet cardinality, length and constant controls mirror the endpoint. |
| Parsing | `extract`, `extract_regexp`, `unpack_json`, `unpack_logfmt`, `unpack_syslog`, `unpack_words` | Test named captures, anonymous skips, automatic unquoting, `plain:`, RE2 named groups, `from`, `fields (...)`, `preserve_keys`, `result_prefix`, ANSI/newline input, Unicode and nested JSON. Syslog covers RFC3164, RFC5424, structured data, offsets, year rollover and CEF extensions. |
| Serialization and presentation | `format`, `pack_json`, `pack_logfmt`, `coalesce`, `decolorize` | Format placeholders include `q`, `uc`, `lc`, `time`, `duration`, `duration_seconds`, `ipv4`, URL, hex, hex number and Base64 encode/decode. Use first non-empty coalesce source or specified default. |
| Rewriting | `replace`, `replace_regexp`, `collapse_nums`, `set_stream_fields`, `time_add` | Test literal vs capture replacements, `at` fields, limits, pattern prettification, label rebuilding and timestamp shifts. |
| Arrays | `split`, `json_array_concat`, `json_array_len`, `unroll` | Unroll multiple arrays by index through the longest, padding shorter arrays with empty values. Test re-parsing JSON objects from array elements. |
| Calculation | `math` / `eval`, `len`, `hash` | Measure UTF-8 bytes. Math supports arithmetic, powers, remainder, bitwise `&`, `or`, `xor`, `default`, `abs`, `ceil`, `exp`, `floor`, `ln`, `max`, `min`, `now`, `rand`, `round` with optional multiple. Parse RFC3339 to ns, IPv4 to uint32 and invalid numbers to NaN. |
| Combining | `join`, `union`, `generate_sequence`, `stream_context` | Left join by default with repeated matches, optional inner and output prefix. Union retains duplicates. Both accept inline `rows(...)`. Sequence produces 0 through N−1. Context must be the first stage, supports `before`, `after` and `time_window` (1h default), with `---` between disjoint chunks. |
| Aggregation | `stats`, `running_stats`, `total_stats` | See below. |
| Diagnostics | `query_stats`, `block_stats`, `blocks_count` | Track actual bytes, columns, block and row reads, elapsed nanoseconds and per-field physical metadata. Disclose unsupported counters and storage differences. |

Several transformations support `if (predicate)` immediately after the stage name. Test `keep_original_fields` against `skip_empty_results` separately on parsing and formatting stages. Validate each stage's specific grammar against [extraction](https://docs.victoriametrics.com/victorialogs/logsql/#extract-pipe), [formatting](https://docs.victoriametrics.com/victorialogs/logsql/#format-pipe), [unpacking](https://docs.victoriametrics.com/victorialogs/logsql/#unpack_json-pipe), [joining](https://docs.victoriametrics.com/victorialogs/logsql/#join-pipe) and [context](https://docs.victoriametrics.com/victorialogs/logsql/#stream_context-pipe).

### Aggregation grammar

The [stats stage](https://docs.victoriametrics.com/victorialogs/logsql/#stats-pipe) accepts multiple calculations, optional `stats`, optional `by`, optional `as`, per-calculation `if (...)` and grouping by tuples, time buckets (including timezone offsets and true calendar months or years), numeric widths and IPv4 masks. Return group keys followed by results. Unaliased `count()` is rendered as `count(*)`.

| [Function family](https://docs.victoriametrics.com/victorialogs/logsql/#stats-pipe-functions) | Acceptance notes |
|---|---|
| `count`, `count_empty`, `count_uniq`, `count_uniq_hash` | Field-list count includes rows where any named field is non-empty. Empty counts require the whole tuple empty. Distinct skips empty tuples and accepts an upper cap. A hash-based estimate can undercount. |
| `sum`, `avg`, `stddev`, `sum_len` | Ignore non-numeric inputs for the first three and produce NaN if none qualify. Sum lengths in bytes. |
| `min`, `max`, `median`, `quantile`, `histogram` | Empty values can affect extrema and percentile ordering. Quantiles use fractions from 0 to 1. Histogram packs `vmrange` and `hits` buckets into JSON for row results, exposed as bucket series for stats API clients. |
| `rate`, `rate_sum` | Normalize by the time interval in seconds. Without a global range, use total count or sum. |
| `any`, `field_max`, `field_min`, `row_any`, `row_max`, `row_min` | Return a sample field or a value at another field's extremum. Row variants return selected or full JSON objects and can become labels on metric responses. |
| `values`, `uniq_values`, `json_values` | Arrays preserve duplicates and empty values for `values`. Unique values are sorted and non-empty. JSON rows can be sorted and limited inside each group. |

[Running](https://docs.victoriametrics.com/victorialogs/logsql/#running_stats-pipe-functions) and [total](https://docs.victoriametrics.com/victorialogs/logsql/#total_stats-pipe-functions) stages annotate each input row. Both expose `count`, `last`, `max`, `min` and `sum`. Total also exposes `first`. Sort before noncommutative calculations and test resets by group.

## Exploration surfaces and interoperability

- [Web UI](https://docs.victoriametrics.com/victorialogs/querying/#web-ui) uses **/select/vmui/**. Verify Table with expandable records, Group with collapsible sets and counts, JSON with the raw stream, Live with continuous updates, start/stop and filter changes. All views should reflect the same tenant, time selection and query.
- [Release notes](https://docs.victoriametrics.com/victorialogs/changelog/) add independent loading of logs and hits, incremental fallback for slow requests, history with last-run times, quick-start and field/pipe suggestions, comment shortcut, tenant selection, stream sidebar search and value sorting, timezone-aware intervals, bar-click and drag zoom, cumulative counts, stats view, linked grouping with no initial group, series toggles and a non-filterable overflow group. Include context highlighting, column resizing/reordering, linkable view state, JSON/CSV downloads, auto-refresh, keyboard help, responsive and dark layouts. Treat all event contents as untrusted text.
- [Grafana](https://docs.victoriametrics.com/victorialogs/integrations/grafana/) depends on raw rows, range and instant stats, metadata, ad hoc filters, tenant headers and histogram buckets. Exercise Explore, alert evaluation, logs/table, charts and heatmaps, query builder, pattern drilldown, variables, derived links, OTel severity and trace fields, line limits, downloads, OAuth forwarding and connection tests. These are client interoperability tests.
- [Perses](https://docs.victoriametrics.com/victorialogs/integrations/perses/) needs field-value variables, raw logs and time series, with direct or proxied access. [Logchef](https://docs.victoriametrics.com/victorialogs/integrations/logchef/) uses base URL, tenant headers, scoped queries, metadata, histograms, tails and alert evaluations.
- [vlogscli](https://docs.victoriametrics.com/victorialogs/querying/vlogscli/) uses the query and tail endpoints. Test multiline input, terminating blank line or semicolon, cancellation, pager backpressure, history, colors, wrapping, compact, logfmt, single or multiline JSON, tenant headers and authenticated connections.
- [VictoriaLogs MCP](https://docs.victoriametrics.com/ai-tools/#victorialogs-mcp-server) exposes [documented tools](https://github.com/VictoriaMetrics/mcp-victorialogs#usage) for queries, hits, facets, instant/range statistics, field and stream discovery, flags and documentation search. Verify restricted tenant access and bounded responses. No other telemetry backend is in scope.
- The [LogQL conversion guide](https://docs.victoriametrics.com/victorialogs/logql-to-logsql/) and [SQL conversion guide](https://docs.victoriametrics.com/victorialogs/sql-to-logsql/) are sources for migration tests. Translate incoming user queries deliberately. Accepting a shipper's write protocol does not imply serving its query protocol.

## Proposed reproducible acceptance suite

Load A–F into account 7 project 9 on **2026-06-01 UTC** with stream fields `app,zone`. Set `zone=eu` everywhere, use the letter as field `id`, and leave dashes absent. Duplicate A into project 10 with a distinct ID G and a different secret. Restrict all checks to project 9 except when testing isolation. Use an isolated database with retention covering the fixture or substitute a recent UTC date throughout.

| id | UTC time | app | level | ms | trace | _msg |
|---|---|---|---|---:|---|---|
| A | 12:00:00.000000001 | cart | info | 5 | t1 | start order 81 |
| B | 12:00:00.000000002 | cart | error | 210 | t1 | payment error order 81 |
| C | 12:00:15 | mail | warn | 20 | t1 | Error queued |
| D | 12:00:30 | cart | info | 9 | t1 | recovered order 81 |
| E | 12:01:00 | mail | info | — | t2 | errors=0 bytes=42 |
| F | 12:02:00 | cart | error | 600 | t3 | payment error order 82 |

Give B the additional fields `secret_pin=1234` and `tags=["red","retry"]` and add a quoted newline-containing auxiliary field to D. Leave G outside every result below.

| Probe | Exact expectation or comparison |
|---|---|
| `error`, `i(error)`, `err*`, `*rror*` | B,F then B,C,F then B,E,F then B,C,E,F. |
| `error OR level:=warn app:=mail` | B,C,F, exercising precedence. |
| `{app="cart"} trace:=t1` versus `{trace="t1"}` | A,B,D versus no match because trace is not a stream label. |
| `ms:range[9,210)`, `ms:""`, `tags:json_array_contains_any(retry)` | C,D then E then B. |
| HTTP `start=12:00:00.000000002Z`, `end=12:01:00Z` with date prefixed | B,C,D. Check GET and POST, ignoring row order. |
| `query=*`, `limit=2`, `offset=1` | E,D. With ascending direction B,C. Without offset the oldest two are A,B, despite the 1 ns gap. |
| `* \| fields id,_msg` with `format=csv` | Two columns in this order. Repeat with D's auxiliary value and verify round-trip through a CSV reader. |
| Hits for `*` over [12:00,12:02), step 1m | Counts 4,1, total 5. By app totals cart=3 and mail=2. With group cap 1 the overflow series has an empty label map and total 2. |
| Facets and metadata for `*` | Zone excluded from default facets, included with keep-constants. Apps split 4/2. Only app and zone are stream field names. Two stream IDs. |
| `* \| stats by (app) count() n, count() if (level:=error) failed, sum(ms) total \| sort by (app)` | cart yields 4,2,824. mail yields 2,0,20. Wire values are strings. |
| `* \| stats count_empty(ms) absent, count_uniq(trace) traces, field_max(ms,id) slowest` | 1,3,F. |
| `* \| stats by (app) count() as n` through range API, [12:00,12:02), 1m | Matrix with `__name__=n`. Cart has 3 at 12:00. Mail has 1 at 12:00 and 1 at 12:01. F is out of range. |
| `id:=B \| stream_context before 1 after 1` | A,B,D. C belongs to another service. |
| `id:=E \| unpack_logfmt \| math bytes * 2 as doubled \| fields doubled` | One string value, 84. |
| `trace:in(level:=error \| fields trace)` | A,B,C,D,F. With `extra_filters=app:=mail` the subquery cannot find an error, so the entire result is empty. |
| `* \| union (level:=warn)` with `extra_stream_filters={app="cart"}` | Four cart events. C must stay absent from the union. |
| `hidden_fields_filters=secret*` | No secret in raw results, metadata, context, CSV, trend labels or tail. `secret_pin:*` finds zero. Test variants inside nested queries. |
| Open tail for `{app="cart"}`, then ingest two same-time messages and one mail message | Receive both new cart events once. Disconnect and confirm the active tail count returns to baseline. |
| Bad regex, unmatched quotes, unknown stage, invalid tenant, negative or excessive request bounds | Explicit failures with clear diagnostics. Never broaden a malformed search to all rows. |
| Restart and repeat | Reconcile every row, scope, stream identity, query and aggregate. Confirm downloads, URL back/forward, empty state and a failed request in the explorer. |

Record the client and server version, request arguments, result shape, observed differences and evidence for each test. Only mark a feature verified after exercising it on the shipped entry point.
