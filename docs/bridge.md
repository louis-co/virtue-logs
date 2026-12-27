# Read across a VictoriaLogs cutover

Use a separate Open VLogs frontend to query historical events on a **standalone VictoriaLogs v1.57.0** server together with new events on an Open VLogs server. Both sources serve their public HTTP LogsQL query API. The frontend stores no logs and provides no replication, backfill or failover. It uses only public endpoints. For a VictoriaLogs frontend reading an Open VLogs storage node, see the [private read adapter](sources/storage-read.md).

## Run a read-only frontend

In this example the original server listens on port 19431 and the new server on 19432. Send writes directly to the chosen ingest endpoint. Keep the two data sets **disjoint**. For example, stop the old writer, flush and verify it, then start the new writer at the next source offset. Leave overlapping copies, replay targets and replicas out of the read set. Every returned event counts, including identical events. The bridge cannot identify aliases, overlapping sources or gaps.

```sh
bin/open-vlogs -httpListenAddr=127.0.0.1:19430 \
  -readBridge.victoriaLogs=http://127.0.0.1:19431 \
  -readBridge.openVLogs=http://127.0.0.1:19432 \
  -storageNode.timeout=30s
```

Choose a settled interval that spans the cutover. Replace the timestamps and tenant below with the desired bounds.

```sh
curl -fsS http://127.0.0.1:19430/select/logsql/query \
  -H 'AccountID: 17' -H 'ProjectID: 23' \
  --data-urlencode 'start=2026-12-21T11:59:00.123456789Z' \
  --data-urlencode 'end=2026-12-21T12:01:00.123456789Z' \
  --data-urlencode 'query=* | stats by (service) count() as n'
```

Either source flag selects this mode. Use just the first to query a standalone VictoriaLogs server. Repeat flags for up to 16 sources, one explicit HTTP(S) base URL per flag. URL prefixes are supported. Credentials, query parameters and fragments in URLs are rejected. Configure direct endpoints and avoid bridges pointing to other bridges. An Open VLogs endpoint may itself be an ordinary cluster frontend.

The process opens no local database. It disables public insert handlers, gRPC and syslog ingestion, sample data, storage administration and all private storage RPC routes. Combining this mode with `-storageNode`, deletion flags, `-demo` or disabled public selection fails at startup. Live tail, tenant enumeration and physical block inspection are unavailable. Health probes report process health. Run a bounded query to check the whole read path.

## Access and semantics

- Protect the frontend with the usual `-auth.file` policy before exposing it. Without access controls, clients can choose tenant headers. The bridge sends the effective account and project after local tenant pinning. It never forwards client credentials or query text.
- Use trusted sources with full read access for the intended tenants. The bridge receives raw rows, including fields subsequently hidden by frontend policy. Use HTTPS outside loopback. The [storage connection options](cluster.md#access-controls) for Basic, bearer, CA and client certificates also apply here. Profiles are ordered by all VictoriaLogs sources first, then all Open VLogs sources, preserving order within each group. A single profile is shared across all sources. Redirects, ambient proxies, insecure TLS and credentials over non-loopback HTTP are disabled.
- Each scan requests a count and then raw rows from each source in sequence using `POST /select/logsql/query`. Both requests specify the same half-open interval, tenant and strict partial-response setting. Only the fixed completeness check runs an upstream aggregation. Access filters, redaction, user filters, pipes and result aggregation run locally across the combined rows. Use an explicit sort for chronological output.
- UTC timestamps retain nanoseconds. Stream labels remain separate from visible attributes, including when a resource label and a record attribute share a name. The bridge derives Open VLogs stream IDs from canonical labels and the tenant. Use label filters instead of copying opaque IDs from another database.

## Limits and failures

Each scan requires both time bounds. Use explicit `start` and `end`. The bridge buffers the entire interval before releasing rows, even for a small result limit or a selective filter. Across all sources the maximum per scan is 50,000 rows, 500,000 fields and 32 MiB of raw NDJSON. Each line including LF must fit in 4 MiB. Rows must contain nonempty string fields including `_time`, `_msg`, `_stream` and `_stream_id`, with at most 2,004 fields and 128 bytes per field name. Narrow the interval if a limit is reached. Two scans may run concurrently. The default 30-second `-storageNode.timeout` covers queuing and all remote requests in a scan. Shorter request deadlines still apply.

Each response must confirm the tenant and `VL-Partial-Response: false`. Open VLogs endpoints must also confirm full query scope and the effective tenant. Standalone VictoriaLogs lacks the Open VLogs scope declaration, so use an unfiltered endpoint. The bridge rejects missing or conflicting confirmations, malformed rows, count discrepancies, partial data, transport errors and error trailers. A failed source fails the scan even if partial results were requested. Upstream failures normally return HTTP 502, timeouts 504. As for other frontend queries, check the `X-Open-VLogs-Error` trailer for failures after output begins, including later subqueries. Pre-policy remote totals are omitted from query diagnostics.

There is no shared snapshot. Changes between count and scan can cause a mismatch. Equal counts cannot detect substitutions or a source that consistently omits the same data. Use stable windows and reconcile the underlying stores separately before retirement.

## Verify with a local release

```sh
OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod \
  go test -race -count=1 ./internal/cluster ./cmd/open-vlogs -run 'Test(Read)?Bridge'
```

The release test runs on loopback with temporary directories and synthetic records, including duplicate timestamps, a conflicting OTLP attribute, a second tenant and a filtered identity. It skips without the environment variable. The remaining tests use local HTTP fixtures.
