# Ingestion errors and dropped rows

Scrape [the server metrics](metrics.md) on each process. Use the registered route to find malformed JSON Lines, and the drop reason to find rows excluded by admission limits. These counters can describe the same event. Adding HTTP errors to dropped rows would count some events twice.

## JSON Lines

`vl_http_errors_total{path="/insert/jsonline"}` counts each malformed record, including invalid timestamps. The counter can grow faster than the request count. An HTTP 400 for a wholly malformed batch adds no extra error. A request-level rejection with no malformed records counts once, and a separate storage failure still counts as an HTTP error. The line-size limit has its own `vl_too_long_lines_skipped_total` counter.

Use `open_vlogs_http_status_errors_total{path="/insert/jsonline"}` for the count of completed requests with status 400 or higher. Use `vl_http_requests_total` for the denominator of a request failure ratio. The HTTP metrics use registered paths and exclude request parameters, body text and credentials.

| One POST to `/insert/jsonline` | HTTP | Increase in HTTP errors | Increase in status errors | Increase in rows ingested |
| --- | ---: | ---: | ---: | ---: |
| One valid line | 200 | 0 | 0 | 1 |
| One valid line and two malformed lines | 200 | 2 | 0 | 1 |
| Three malformed lines | 400 | 3 | 1 | 0 |
| One expired or far-future row | 200 | 0 | 0 | 1 |
| One row over the field limit, default settings | 400 | 1 | 1 | 0 |
| One row over the field limit, `-insert.dropExcessFields` | 200 | 0 | 0 | 1 |

## Admission limits

The following `vl_rows_dropped_total` series have only a `reason` label before any configured push labels. They replace the former timestamp labels without emitting duplicate aliases. Update custom filters that match `too_old` or `future`.

| Reason | Where it increments |
| --- | --- |
| `too_small_timestamp` | The storage node rejects a row older than its retention or maximum backfill age. |
| `too_big_timestamp` | The storage node rejects a row beyond its future horizon. |
| `too_many_fields` | The receiver encounters a row exceeding `-insert.maxFieldsPerLine`. A decoder that stops on the first rejection counts only the row it inspected. |

Open VLogs also exposes `invalid`, `debug` and `write_error` with a protocol `type`. A field-limit drop is excluded from `invalid` in this family. The native UI and agent keep their existing rejection totals. Check the storage node for timestamp drops and the receiving process for field drops. Ingested rows include parsed rows later excluded by storage.

**The optional flag discards entire rows.** By default Open VLogs retains its existing field-limit rejection behavior. Set `-insert.dropExcessFields` only if senders should receive a successful response for discarded rows. It applies to JSON Lines, Elasticsearch-compatible bulk and Loki push, including their aliases. It leaves native writes, internal replication, Splunk receipts, forced-field policies and other protocols unchanged. With the flag, each over-limit row increments both the protocol's ingested count and the field-drop count. It adds no normalized bytes, never reaches storage, and appears under `X-Open-VLogs-Skipped` in the response.

## Release check

The [JSON Lines guide](https://docs.victoriametrics.com/victorialogs/data-ingestion/#json-stream-api) documents per-line errors. The [metric inventory](https://docs.victoriametrics.com/victorialogs/metrics/#vl_rows_dropped_total) gives the reason labels. Reproduce the comparison with a local VictoriaLogs v1.57.0 executable and Go from the repository root.

```sh
OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod \
  go test -count=1 -v ./tests/operations -run 'TestOperatorAPI/.*/(Admission|IngestionMetrics)'
```

The [process test](../tests/operations/ingestion_metrics_test.go) uses temporary storage and synthetic loopback requests. It checks exact JSON Lines samples, HTTP statuses, field drops on bulk and Loki JSON, and queried rows after a flush. The release accepted a row five minutes beyond the configured future horizon in the admission check. Open VLogs enforces the exact horizon. The comparison uses clearly out-of-window timestamps for the shared assertions.

The check covers the listed cases. Open VLogs keeps its protocol names and path grouping for bulk and Loki. Field counting with request-supplied extra fields can differ from the release. The comparison does not establish byte-counter, oversized-line response or other protocol parity.
