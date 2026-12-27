# Move a saved search to LogsQL

`ovtranslate` reads one LogQL or SQL search and returns LogsQL plus migration warnings. It works offline. It never connects to a source database, executes a query, evaluates user templates or sends log data anywhere. Use the [VictoriaLogs LogQL guide](https://docs.victoriametrics.com/victorialogs/logql-to-logsql/) and [SQL guide](https://docs.victoriametrics.com/victorialogs/sql-to-logsql/) for conversions that need manual edits.

**Check scope before running a result.** SQL `FROM logs` does not imply an account, project or stream. Select the correct tenant and add a stream or field filter when the original table contained a subset of its events. Loki selectors match fields configured as stream labels at ingestion. If `service` is an ordinary field, use `service:="gateway"` in place of `{service="gateway"}`.

## Preview in the explorer

Open the **LogsQL** menu at the left of the query bar and choose **Translate LogQL or SQL**. Pick a language, paste a query or choose **Use example**, then click **Translate**. Review the LogsQL, warnings and current tenant. Copying the preview leaves the current search intact. **Run in explorer** replaces the query and filters while keeping the explorer's time range. Editing the source clears any previous translation.

The explorer sends the original text to the current server. The read-only `POST /api/query/translate` route accepts a JSON object such as `{"language":"sql","input":"SELECT * FROM logs"}` and returns `query` and optional `warnings`. The preview never searches storage. The server rejects translations exceeding `-search.maxQueryLen` and disables the route with `-select.disable`. For conversion without network requests, use the CLI.

## Convert a query

Run these commands from the repository root. The default output is a query on stdout and warnings on stderr. Pass `-json` to keep the `query` and `warnings` together in one JSON object. Omit the query argument to read stdin.

```sh
go run ./cmd/ovtranslate -from logql \
  'sum by (service) (count_over_time({service=~".+"} |= "timeout" [5m]))'
```

```logsql
_time:5m {service=~".+"} _msg:~"timeout" | stats by (service) count() as value
```

The line filter matches both `timeout` and `timeouts`. A LogsQL word filter would miss the second spelling. The statistic counts a single five-minute lookback window and names the result `value`.

```sh
go run ./cmd/ovtranslate -from sql <<'SQL'
SELECT DATE_TRUNC('minute', timestamp) AS minute, service, count(*) AS hits
FROM logs
WHERE timestamp >= now() - INTERVAL '1 hour' AND level = 'error'
GROUP BY minute, service
HAVING hits > 10
ORDER BY hits DESC
LIMIT 5
SQL
```

```logsql
_time:>=now-1h AND level:="error" | stats by (_time:1m, service) count() as hits | copy _time as minute | filter hits:>10 | sort by (hits desc) | limit 5 | fields minute, service, hits
```

This selects the five busiest service-minute pairs with more than ten errors. Buckets follow LogsQL boundaries. Empty minutes do not generate rows. Check alignment and timezone when comparing a dashboard.

```sh
go run ./cmd/ovtranslate -from logql -json \
  'quantile_over_time(0.95, {app="gateway"} | logfmt | unwrap duration_seconds(elapsed) | __error__="" [5m]) by (app)'
```

This query expects a message such as `status=503 elapsed=420ms`. The conversion divides `elapsed` by one second, filters out failed numeric conversions and returns the ranked duration in seconds. A prior parser failure cannot be distinguished from a missing value. Quantiles select observations without interpolation. Check the converted value against a known sample before using it in an alert.

## Check a conversion against local events

Start a local Open VLogs instance on port 9428. Run the blocks below in the same shell. Each run creates three synthetic events with a unique `batch`. Separate the translation and the query request so you can read the warnings first.

```sh
base=http://127.0.0.1:9428
batch="translation-$(date +%s)-$$"
curl -fsS -H 'Content-Type: application/x-ndjson' --data-binary @- \
  "$base/insert/jsonline?_stream_fields=service&extra_fields=batch=$batch" <<'LOGS'
{"service":"gateway","level":"error","_msg":"payment timeout"}
{"service":"gateway","level":"warn","_msg":"retrying timeouts"}
{"service":"worker","level":"info","_msg":"ready"}
LOGS

query=$(go run ./cmd/ovtranslate -from logql \
  "sum by (service) (count_over_time({service=~\".+\"} |= \"timeout\" | batch=\"$batch\" [5m]))")
printf '%s\n' "$query"
```

Expect one row with `service=gateway` and `value=2`.

```sh
curl -fsS --data-urlencode "query=$query" "$base/select/logsql/query"
```

Try the same check from SQL. Single quotes delimit text. Double a literal apostrophe, as in `'it''s late'`.

```sh
go run ./cmd/ovtranslate -from sql \
  "SELECT service, COUNT(*) AS value FROM logs WHERE batch='$batch' AND message LIKE '%timeout%' GROUP BY service"
```

## Coverage and review points

| Input | Translation and assumptions |
| --- | --- |
| Loki streams and lines | `=`, `!=`, `=~`, `!~` selectors, literal and regex line filters, `or` alternatives and `<_>` line patterns. At least one selector must exclude an empty label. Regex syntax is RE2. |
| Loki labels | Equality, ordered numeric, byte and duration tests, `ip()` on an address field, parentheses and chained predicates. Mixed `and` and `or` use [Loki's left-to-right evaluation](https://grafana.com/docs/loki/latest/query/log_queries/#label-filter-expression). |
| Loki parsers | `json` and `logfmt`, simple dotted paths, `unpack`, named `regexp` and `pattern` captures. Parsers read `_msg` and can replace a field. Check nested JSON names, capture anchoring and duplicate keys. |
| Loki formatting | `line_format` and `label_format` support `{{.field}}` and `{{__line__}}`. `keep` and `drop` change visible fields. One conditional drop can clear a field. The stored stream identity stays the same. |
| Loki metrics | Fixed windows and offsets, `count_over_time`, `rate`, `bytes_over_time`, `bytes_rate`, numeric `unwrap`, duration or byte conversion, sum, mean, extrema, first, last, standard deviation and quantile. Outer `sum`, `min`, `max`, `avg`, `count`, `by`, `topk`, `bottomk` and simple scalar operations are available. Check the chart step separately for overlapping windows and group parsed fields explicitly. |
| SQL filters | `WHERE`, boolean logic, `IN` lists or a single-column same-table subquery, `BETWEEN`, `LIKE`, `ILIKE`, `RLIKE`, `REGEXP` and `IS NULL`. Missing and empty fields may be indistinguishable. Equality compares stored text. SQL `message` maps to `_msg` and `timestamp` or `@timestamp` to `_time`. Dates without offsets use UTC. |
| SQL columns | `*`, explicit fields, aliases, `DISTINCT`, simple arithmetic and `CONCAT` with an alias. `ORDER BY` supports directions and positions. Use `LIMIT n OFFSET m`. For `UNION ALL`, use one table and matching output names, then add sorting and limits manually after conversion. |
| SQL measurements | `GROUP BY`, `HAVING`, `COUNT`, `COUNT(DISTINCT field)`, `COUNT_IF`, aggregate `FILTER (WHERE ...)`, `SUM`, `AVG`, `MIN`, `MAX`, `STDDEV_POP`, `SUM_LEN`, `MEDIAN`, `QUANTILE`, `PERCENTILE_CONT`, `PERCENTILE_DISC` and `HISTOGRAM`. The histogram uses LogsQL's logarithmic bins. |
| SQL time groups | `DATE_TRUNC` with second, minute, hour, day, month or year, fixed `TIME_BUCKET`, `toStartOfMinute`, `toStartOfHour` and `toStartOfDay`. Relative times use `NOW()` or `CURRENT_TIMESTAMP` minus a fixed interval. |

Unsupported constructs return an error and no partial query. Examples include joins, table aliases, multiple SQL statements, SQL comments, correlated comparisons, arbitrary functions, Loki vector joins, `without`, array indexing, template functions and general Loki parser-error tests. Replace dashboard variables with concrete values first. The only special error check accepted is `| __error__=""` immediately after `unwrap`.

The CLI accepts UTF-8 input up to 32 KiB, 2,048 tokens and 32 nesting levels. Generated queries are limited to 128 KiB and 256 pipeline separators. A built binary exits with status 1 on a conversion or I/O error and status 2 on invalid command usage. In Go, `translate.Convert(language, input)` returns `Result{Query, Warnings}` or a zero result and an error. Syntax diagnostics report one-based byte positions.

## Verify behavior

The tests ingest synthetic events into an isolated local server, send the generated LogsQL unmodified through the HTTP query API and compare fields, counts and measurements. Set `OPEN_VLOGS_TEST_REFERENCE_BINARY` to a local VictoriaLogs executable to run the same assertions on that engine. These are expected-result checks on the generated queries. The tests do not require Loki or a SQL database.

```sh
go test -count=1 ./internal/translate ./cmd/ovtranslate
OPEN_VLOGS_TEST_REFERENCE_BINARY=/path/to/victoria-logs-prod \
  go test -count=1 -run '^TestReferenceQueries$' ./internal/translate
```

For manual refinements, see [filters](filters.md), [transformations](transformations.md) and [aggregates](aggregates.md).
