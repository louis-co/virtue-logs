# Check your LogsQL queries before switching readers

Use `ovmigrate -replay-queries` to compare the responses your panels and rules consume. Supply one VictoriaLogs 1.57 origin, one Open VLogs origin, and a local JSON file. Each request runs on the source first and then the destination. Both use the same tenant unless you specify a destination tenant in the manifest. Replay sends only form POSTs to the four select endpoints below. It does not ingest, flush, change rules, pause delivery, or create checkpoints.

## Try a panel and a rule

1. Copy [service-activity.json](../examples/query-replay/service-activity.json) to a private location. Set the tenant and choose a quiet interval with known events on both sides. The example uses tenant `8:2` on June 1, 2026 from 12:00 to 13:00 UTC. Change **all** timestamps, including the last minute and last five minutes used by the rule.
2. Paste the final LogsQL that the client sent, after variable substitution. For example, [Grafana Events](../integrations/grafana/dashboards/service-activity.json) with checkout and eu-central-1 selected becomes `service:in("checkout") region:in("eu-central-1") | stats count() events`. The [Perses Latest events](../integrations/perses/service-activity.json) example selects error severity and adds a projection of the displayed fields. Remove the projection to compare every returned field, including database-specific `_stream_id`.
3. For [RegionalErrorBurst](../examples/alerts/tenant-volume.yaml), the example tests one instant and a historical range with one-minute buckets. Choose an interval where at least one service and region had three or more errors in a minute. Include another quiet interval if an empty alert result is important.
4. Build from the repository root and run with your own origins. These loopback ports are examples.

```sh
go build -o ./ovmigrate ./cmd/ovmigrate
./ovmigrate -source=http://127.0.0.1:9428 -destination=http://127.0.0.1:9429 \
  -replay-queries=examples/query-replay/service-activity.json -timeout=30s -json
```

The only companion flags are `-source`, `-destination`, `-timeout` and `-json`. The first three also accept `OVMIGRATE_SOURCE_URL`, `OVMIGRATE_DESTINATION_URL` and `OVMIGRATE_TIMEOUT`. Use separate read-only accounts. For each prefix `OVMIGRATE_SOURCE_` and `OVMIGRATE_DESTINATION_`, set either `BEARER_TOKEN` or both `USERNAME` and `PASSWORD` in the environment. Set `CA_FILE` for a private CA. Replay ignores write credentials. Use HTTPS outside loopback, where it is required for authentication. Origins must have no user information, path prefix, query or fragment. Replay uses direct connections, ignores proxy environment variables and refuses redirects.

The [bundled replay checks](integrations/query-replay-checks.md) exercise all 18 Grafana and Perses panels and the five example rule expressions. They include an extra duplicate and a separate check for engine-specific stream identifiers.

For links or queries that pin an opaque `_stream_id`, use the [read-only stream lookup](stream-map.md) to check the corresponding ID in each database. Replay continues to compare returned ID text verbatim. Compare a second query with explicit label and event projections to separate ID differences from changed rows.

## Interpret the result

The command prints one line per compared request and a summary. With `-json` these are newline-delimited JSON objects. Look up `request` by position starting at 1 in the manifest. Names, queries, addresses, returned data and upstream error text are omitted from reports. Keep the manifest private and consider the query logging policy of each server.

| Exit | Meaning |
| --- | --- |
| 0 | Every requested comparison completed and matched. Check that expected data was present. Two empty results can match. |
| 2 | At least one comparison differed. Inspect those request numbers in the manifest. |
| 1 | Invalid input, denied access, interrupted read, malformed or incomplete result, or other failure. The command stops at the first error. Earlier matches give no assurance about remaining requests. |

Item counts mean rows for `query` and series for the other APIs. Counts can be identical while labels, timestamps or values differ. For a difference, narrow the time window or project fewer fields to isolate it. For ordered results use deterministic sort keys, including a tie-breaker where needed. Unordered comparison still counts duplicates and still checks the order of points inside a series.

### Duplicate keys in a query row

Replay rejects every duplicate JSON key with exit 1. The hint `possible resource/event field collision` means a complete string-valued row contained one nonreserved key twice, with distinct values, and the first matched its label in `_stream`. Replay cannot identify the ingestion protocol or choose which value a reader will see. It reports neither the key nor either value.

Check the raw response privately with a reader that preserves duplicate keys. Compare the stream labels and the exact field projection your client uses separately. A storage merge can collapse duplicate fields, and a projection can return a different value even when [historical verification](migration.md) passes. If two attributes share a name, give them distinct names before ingestion.

## Manifest contract

The top-level object requires `tenant` (source) and `requests` (1–100 objects). The only optional top-level field is `destination_tenant`. Omit it to use the source tenant on both servers. Both tenant strings must be canonical decimal `account:project` pairs of unsigned 32-bit integers. An explicit `"0:0"` selects the default tenant even when the source is different. Empty strings and `null` are invalid.

For a migration from `7:9` to `8:10`, use a manifest like this one.

```json
{
  "tenant": "7:9",
  "destination_tenant": "8:10",
  "requests": [
    {
      "name": "Checkout messages",
      "api": "query",
      "query": "service:=checkout | fields _time, _msg, service",
      "order": "unordered",
      "start": "2026-06-01T12:00:00Z",
      "end": "2026-06-01T13:00:00Z"
    }
  ]
}
```

The pair applies to every request. Replay rejects per-request tenant overrides and the migration flags `-source-tenant` and `-destination-tenant`. It sends the same query to both servers. A tenant string in a filter, returned field or series label stays literal, so differences remain visible.

The complete file is validated before any request. Use a regular UTF-8 JSON file up to 1 MiB. Duplicate keys, unknown or mis-cased fields and extra JSON documents are errors.

Every request requires a unique nonblank `name` up to 128 bytes, `api`, a nonblank `query` up to 16 KiB, `order` (`ordered` or `unordered`), `start` and `end`. Use fixed UTC RFC3339 timestamps ending in `Z`, after the Unix epoch, with at most nine fractional digits and within signed Unix nanoseconds. The interval includes start and excludes end, with a maximum span of 31 days. Range and hits APIs can round outward to whole buckets. Align the boundaries for precise windows.

| API | Additional inputs | Comparison |
| --- | --- | --- |
| `query` | Optional integer `limit` | Newline-terminated JSON rows. Compares all string fields verbatim, independent of key order. |
| `hits` | Required `step`, optional `offset`, `fields`, `fields_limit` | Grouping fields, UTC bucket times, unsigned counts and totals. |
| `stats_query` | Evaluation `time` is set to `end` automatically | Successful vector, all labels including `__name__`, sample timestamp and numeric value. |
| `stats_query_range` | Required `step`, optional `offset` | Successful matrix, all labels and every timestamp/value pair in sequence. |

- Both limits accept integers from 1 to 10,000. `fields` is an array of 1–16 distinct field names matching `[a-zA-Z_][a-zA-Z0-9_.-]{0,127}`. Each is sent as a separate `field`.
- Use a positive whole number followed by `ms`, `s`, `m` or `h` for step and offset, up to 24 hours. Omit zero offset. At most 10,000 aligned buckets are permitted.
- The manifest cannot set credentials, URLs, headers, arbitrary form parameters, additional filters or partial-response policy. A conservative check excludes LogsQL `options`, `stream_context`, `ignore_global_time_filter`, `time_offset`, `allow_partial_response`, comments, semicolons, NUL and common unresolved dollar variables even inside literals. Review your own expressions. The servers parse LogsQL and enforce resource and access limits.
- Timeout applies separately to each server request, from 1 ms to 5 minutes, default 2 minutes. Each decoded response is limited to 4 MiB and 10,000 rows or series. JSON decoding also caps nesting at depth 8 and values at 200,000 per document or stream. Ambiguous duplicate fields, invalid Unicode and the Unicode replacement character are rejected. Narrow large requests instead of relying on truncation.
- Stats sample decimals are compared exactly without float rounding or tolerance. Equivalent forms such as `1.20` and `12e-1` match. Numeric inputs are limited to 128 bytes and three exponent digits. Sample strings `NaN`, `+Inf` and `-Inf` compare literally.

## What a match establishes

Each side must return HTTP 200, the expected JSON media type, the account and project requested on that side, and exactly one `VL-Partial-Response: false` header. Replay requests `allow_partial_response=0` and checks for reported errors or partial results through the end of the body. Open VLogs `query` must also confirm full scope for the tenant. The other APIs and VictoriaLogs may omit the scope declaration. If present it must match and confirm full scope.

A match covers only the returned results for these inputs and access policies. The tool cannot detect a silent cutoff on a complete row boundary, prove equal reader permissions or retention, or guarantee that data stayed fixed between requests. Sampling, ties, local stream identifiers and live writes can produce differences. Use [migration verification](migration.md) for row inventory. Replay does not execute a dashboard, expand templates, run alert timers, compare configured static rule labels, or send notifications.

## Reproduce locally

The optional release tests start an isolated loopback VictoriaLogs process and use synthetic data. They check the example against disposable Open VLogs storage under the same tenant and after a migration from `7:9` to `8:10`. They also check the effect of a duplicate at the destination and an access denial. They skip when the reference executable is unset. No production traffic or credentials are needed.

```sh
OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/v1.57.0/victoria-logs-prod \
  go test -race -count=1 -run '^TestReplay' ./cmd/ovmigrate ./internal/migrate
```
