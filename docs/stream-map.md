# Look up saved stream IDs before switching readers

A saved LogsQL search or dashboard may pin a VictoriaLogs `_stream_id`. Open VLogs can assign a different ID to the same stream. Use `ovmigrate -map-stream-id` to look up specific replacements for one source and destination tenant pair. It sends read-only queries and leaves saved searches, dashboard files, replay manifests and migration state untouched.

## Look up a selection

Choose a quiet historical interval where the selected streams should have events in both databases. Copy the **source** IDs from the saved queries. This example uses two source IDs in shell variables and disposable loopback servers. It checks a migration from tenant `7:9` to `8:10`. Omit `-destination-tenant` when the migration kept the same tenant.

```sh
go build -o ./ovmigrate ./cmd/ovmigrate
./ovmigrate -source=http://127.0.0.1:9428 -destination=http://127.0.0.1:9429 \
  -source-tenant=7:9 -destination-tenant=8:10 \
  -start=2026-06-01T12:00:00Z -end=2026-06-01T13:00:00Z \
  -map-stream-id="$first_id" -map-stream-id="$second_id" -timeout=30s -json
```

- Repeat `-map-stream-id` for 1–100 distinct IDs. Each must contain 48 hexadecimal digits with the public tenant prefix for the source account and project. Case is normalized to lowercase. There is no wildcard, discovery mode or unfiltered ID report.
- Supply `-source-tenant` explicitly, even for `0:0`. If you remapped tenants, pass the same `-destination-tenant` you used for migration. Both flags require canonical decimal `account:project` pairs of unsigned 32-bit integers. An explicitly empty destination is invalid. Write, replay and other migration flags are rejected.
- Start is inclusive and end exclusive. Both must be fixed instants after the Unix epoch in signed Unix nanosecond range. Use RFC3339 or integer nanoseconds with an `ns` suffix. The interval must be nonempty, end in the past and span at most 31 days. Timeout applies to each request, from 1 ms to 5 minutes, default 2 minutes.
- Set distinct HTTP(S) origins via flags or `OVMIGRATE_SOURCE_URL` and `OVMIGRATE_DESTINATION_URL`. No user information, path prefixes, queries or fragments are allowed. `OVMIGRATE_TIMEOUT` provides the default when set. Use HTTPS outside loopback, where it is required for authentication. Connections bypass proxy settings and refuse redirects.
- Use read-only credentials with full visibility of the selected tenant on each side. For each prefix `OVMIGRATE_SOURCE_` and `OVMIGRATE_DESTINATION_`, set either `BEARER_TOKEN` or both `USERNAME` and `PASSWORD` in the environment. Set `CA_FILE` for a private CA. Write credentials are ignored.

Treat command arguments, shell history and output as sensitive. Only the explicit mapping mode prints IDs. The servers receive queries containing IDs or stream labels and may log them. Use trusted origins. Reports and diagnostics omit stream labels, log messages, query text, credentials and upstream error bodies.

## Read the result

The command buffers the selection before printing results in input order. With `-json` each line is one JSON object. A `stream` row contains `source_id`, `status`, and a `destination_id` only when mapped. The final `summary` includes `mode` (`stream-map`), `complete`, `requested` and `mapped`.

| Status | Meaning in this interval |
| --- | --- |
| `mapped` | Both servers confirmed a unique ID for the same complete set of stream labels, and each ID resolved back to that stream. |
| `source_not_found` | The source reported zero visible events for this ID. Check the interval, retention and reader access. |
| `destination_not_found` | The source stream was identified, but the destination reported zero events for its exact labels. |
| `ambiguous` | An ID matched multiple streams or the same label set had multiple IDs. No candidate is recommended. |

Exit **0** means every selection mapped. Exit **2** means the lookup completed with at least one unresolved selection. Exit **1** means invalid input, transport, access, malformed or inconsistent evidence, interruption, output failure or another error. Discard any output on exit 1. Never substitute a missing or ambiguous ID.

Review the mapped pairs, change only the corresponding ID literals in a private copy of the saved query, then test that copy on the destination. [Strict query replay](query-replay.md) continues to send the same query to each server and compare every returned field, including `_stream_id`. It never applies a mapping. Use [migration verification](migration.md) to check row equality and duplicate counts.

## What the lookup checks

Each ID needs up to four form POSTs to `/select/logsql/query`. The command first resolves the source ID, then checks that the full label set selects that same ID on the source. It looks up those labels on Open VLogs and checks the returned ID there independently. It uses the public `_stream` and `_stream_id` fields. No identifier is calculated from labels.

A selector can match streams with extra labels. The lookup additionally checks exact serialized `_stream` equality using a projected copy and compares the parsed label sets. It quotes label names and values as literals. The unlabeled stream `{}` requires scanning the bounded tenant interval with an exact filter on the copy. Only one aggregate row is requested per query, including for a miss. This avoids exporting logs and treating a clipped list as a unique match. Distinct counts determine uniqueness. Duplicate events are allowed. Event counts and time extrema must agree between forward and reverse reads on each server. They may differ across the two databases.

Each request sends the selected server’s tenant in `AccountID` and `ProjectID`. The lookup checks each returned ID’s tenant prefix against that same tenant. It never retries a missing stream in another tenant. A conflicting tenant in a header, scope declaration or ID ends the lookup with exit 1 and no mapping rows.

Each response must confirm HTTP 200, the expected tenant, `VL-Partial-Response: false` and a single complete newline-terminated JSON aggregate row with no late error. Requests disable partial results. Open VLogs must confirm full query scope and tenant. VictoriaLogs 1.57 can omit scope headers. Any declared scope must remain full and consistent. The lookup caps responses at 128 KiB, stream strings at 16 KiB and generated queries at 64 KiB. Invalid or unsupported label encodings and inconsistent reads can prevent mapping.

This checks visible stream identity for the requested interval only. It cannot prove the source reader sees everything, detect an unreported cutoff that still produces consistent aggregates, or lock the data between reads. A match provides no guarantee of equal event contents, retention, access policies or future results.

## Reproduce the checks

The optional reference test builds both local commands and starts disposable VictoriaLogs and Open VLogs servers on loopback. It exercises duplicate rows, escaped labels, an unlabeled stream, a strict superset, tenant remapping with matching labels in a different tenant, interval boundaries and an unchanged replay difference. Other tests simulate ambiguous, partial, malformed and denied responses. No existing database or credentials are used.

```sh
OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/v1.57.0/victoria-logs-prod \
  go test -race -count=1 -run '^TestStreamMap' ./cmd/ovmigrate
```
