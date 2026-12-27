# Exporting LogsQL results as CSV

Use `format=csv` on `/select/logsql/query`. For large exports, use a strict read and finish the query with an explicit list of fields.

```logsql
_time:1h | fields _time,app,level,_msg
```

Set `allow_partial_response=false` if the server permits partial results by default. A LogsQL `options(allow_partial_response=...)` setting takes precedence over this HTTP parameter.

## Columns and memory

- An exact `fields` or `keep` list sets the header order. A missing value leaves an empty cell. An empty result still has a header. A single missing field produces a blank record. Use a CSV parser that handles quoted commas, doubled quotes and embedded newlines.
- A final `stats` pipe also declares its columns. Filtering, paging and sampling preserve a fixed header. An explicit `sort` or `order` can move the sort keys to the front, after any rank column. Put the projection **after** the sort to choose the final order.
- For a strict query with a fixed header, the CSV encoder writes each result batch and reuses one row of cells. It retains no previous batch. Query stages still enforce their own memory limits. For example, a full sort may have to retain all matching rows before the encoder receives the first batch.
- A wildcard projection, unrestricted rows or a later transformation such as `rename` can require discovering columns. The server collects one result under the query memory limit and uses that same result for both the header and the records. Dynamic headers use sorted column names and an empty result produces an empty file.
- Queries that allow partial reads also collect the result so `VL-Partial-Response` can report a shard failure discovered at the end of the scan.

## Confirming completion

A failure before output starts can return an HTTP error. After output starts, check the `X-Open-VLogs-Error` trailer at EOF and discard incomplete files. Check `VL-Partial-Response` before treating any result as complete.

Clients without trailer access can use the Open VLogs [framed download protocol](../explorer.md) with `stream_framing=1`. This requires a strict query. Concatenate the payload bytes before parsing CSV. Only a zero-length frame followed by EOF confirms success. Frame boundaries can split records and UTF-8 characters.

## Reproducing the checks

The [CSV byte tests](../../internal/search/csv_oracle_test.go) use synthetic data on loopback. Set `OPEN_VLOGS_TEST_REFERENCE_BINARY` to a local VictoriaLogs v1.57.0 executable to run the release comparisons. Without it, only the release cases skip. The [streaming tests](../../internal/search/csv_test.go) include 10,000 generated rows under a 1 KiB stage budget, late errors, cancellation and partial reads.

```sh
GOMAXPROCS=2 go test -race -count=1 -run '^(TestCSV.*|TestAPIAndCSV|TestDownload.*)$' ./internal/search
GOMAXPROCS=2 go test -race -count=1 -run '^TestTransformCompatibility(Oracle)?$/^csv/' ./tests/query-language
```

See [transformation compatibility](transform-compatibility.md) for known differences involving wildcards and rank aliases.
