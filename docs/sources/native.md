# VictoriaLogs native HTTP ingestion

The Open VLogs server and [ovagent](../agent.md) accept the HTTP v1 remote-write format used by `vlagent`. The [public agent documentation](https://docs.victoriametrics.com/victorialogs/vlagent/#remote-write-format) describes routing and configuration. The byte layout below comes from synthetic traffic generated on loopback with [the v1.56.0 releases](https://github.com/VictoriaMetrics/VictoriaLogs/releases/tag/v1.56.0). The sender and receiver checks also passed with [v1.57.0](https://github.com/VictoriaMetrics/VictoriaLogs/releases/tag/v1.57.0). VictoriaLogs cluster writes use the same v1 records on a separate endpoint. Query RPC, on-disk queue files and database parts have separate formats.

## Choose a tenant route

| POST endpoint | Routing | Appropriate client |
| --- | --- | --- |
| `/insert/native?version=v1` | `AccountID` and `ProjectID` headers, each defaulting to 0. A restricted credential pins the tenant and any required dimensions. The record's embedded tenant is ignored. | One tenant per request |
| `/insert/multitenant/native?version=v1` | Each record carries its own two unsigned 32-bit tenant IDs. The sink flushes before changing tenants. Restricted credentials receive 403, even for a single-record upload. | Trusted relay handling more than one tenant |

As described in the [agent multitenancy guide](https://docs.victoriametrics.com/victorialogs/vlagent/#multitenancy), an existing `vlagent` can forward its accepted records using either endpoint. The sender appends `version=v1`. For example, with a local Open VLogs receiver already listening on port 19428, this sends mixed tenants from an isolated test agent.

```sh
state=$(mktemp -d)
vlagent-prod -httpListenAddr=127.0.0.1:19429 \
  -tmpDataPath="$state" \
  -remoteWrite.url=http://127.0.0.1:19428/insert/multitenant/native
```

In another terminal, send test data to the agent. Allow time for the sender to flush.

```sh
curl -fsS -H 'AccountID: 7' -H 'ProjectID: 4' \
  --data-binary '{"_msg":"synthetic shipment","service":"dispatch"}' \
  'http://127.0.0.1:19429/insert/jsonline?_stream_fields=service'
sleep 2
curl -fsS -H 'AccountID: 7' -H 'ProjectID: 4' --data-urlencode 'query=*' \
  http://127.0.0.1:19428/select/logsql/query
```

For fixed-tenant forwarding from `vlagent` use `-remoteWrite.url=http://127.0.0.1:19428/insert/native -remoteWrite.headers='AccountID:7^^ProjectID:4'`. A v1.56.0 sender defaults to native and omits tenant headers unless configured. A fixed-tenant receiver then uses `0:0` in the absence of an authenticated tenant.

`ovagent` defaults to JSON lines for a root destination and selects native automatically for URLs ending in `/native`. Explicit `-remoteWrite.format=native` with a root URL resolves to `/insert/native`. It forwards the input tenant in request headers by default. A multitenant destination requires the original record tenant and rejects explicit tenant overrides. Replicas can use different formats.

## HTTP contract

Use `Content-Type: application/octet-stream` and `Content-Encoding: zstd`. An identity body and the other shared HTTP decompressors are also accepted. The version is a required query parameter. Success returns HTTP 200 with an empty body. Invalid version, malformed framing or an oversized request returns 400. Unsupported methods return 405. A failing sink returns 503. Check `X-Open-VLogs-Ingested` and `X-Open-VLogs-Skipped` on parsed requests. A later invalid record can follow valid records that were already accepted.

`-nativeinsert.maxRequestSize` caps both the transport payload and decoded bytes. It defaults to the general request limit, normally 64 MiB. Normalized events have a 2 MiB size limit. Each field or label list is capped at 2,000 entries, with the server's configured field limit applied during normalization. Field names are at most 128 bytes. The receiver rejects duplicate names and malformed label sections. These bounds also apply when the sender uses HTTP chunked transfer.

The native timestamp, message field and stream keys have already been selected at the sender. A second `_time_field`, `_msg_field` or `_stream_fields` mapping does not reinterpret them. The reference receiver selects stream values from the original event using the label names in the binary stream section. A missing field contributes no label. A shadowing event value wins over the label block's value. `extra_fields`, `ignore_fields` and `decolorize_fields` affect visible attributes after stream selection. A mandatory write policy still applies to both the indexed labels and the visible fields. Apply sensitive-field redaction before selecting stream labels.

## Preserving distinct resource and event values

Open VLogs adds an opt-in `preserve_stream_labels=1` query parameter on both native routes. This keeps an encoded resource label such as `service="warehouse"` in `_stream` even when the log record has `service="worker"` or lacks the field entirely. Ignored and decolorized attributes are processed on both the label set and the visible fields. Mandatory write policy fields take precedence over both. All tenant restrictions still apply.

To preflight a migration, POST an empty body to `/insert/native?version=v1&preserve_stream_labels=1` or its multitenant equivalent. Require HTTP 200 **and** the response header `X-Open-VLogs-Preserve-Stream-Labels: 1` before sending data. Use the same query parameter on every subsequent batch. A 200 response alone can come from a server that ignores unknown query parameters. Standard v1 remains the default when the parameter is absent or set to 0.

## Observed v1 representation

A decompressed body contains consecutive records. No batch count or row length separates them. Each string or blob starts with its byte length, encoded as an unsigned base-128 varint with the low seven bits first. Lists use a varint count followed by name/value string pairs.

| Order | Representation | Meaning |
| --- | --- | --- |
| 1 | Two big-endian uint32 values | Account, then project |
| 2 | Length-prefixed blob containing a list | Stream labels. An empty list is the two bytes `01 00` including its blob length. |
| 3 | Big-endian signed int64 | Unix nanoseconds |
| 4 | List | Event fields. An empty field name represents `_msg`. |

For example, this decoded fixture contains account 12, project 34, no labels, timestamp `2026-01-02T03:04:05.123456789Z` and message `hello`.

```text
00 00 00 0c 00 00 00 22
01 00
18 86 ca f2 23 f1 ff 15
01 00 05 68 65 6c 6c 6f
```

`ingest.AppendNativeV1` appends one normalized record. Concatenate records and compress once per request. The agent resolves shadowed labels by retaining the original attribute under `record.<name>`. It computes separate packets for JSON lines and native destinations.

## Portable fallback and verification

For an existing `vlagent`, `-remoteWrite.format=jsonline -remoteWrite.url='http://127.0.0.1:19428/insert/jsonline?_stream_fields=service'` sends compressed JSON lines. Set the fixed tenant headers as above. The tested release emits the event time and fields in this mode, leaving stream selection and tenant configuration to the receiver. Native multitenant routing retains changing tenant IDs and stream keys across one connection.

Run `go test -race ./internal/ingest -run Native` for the offline packet fixtures. Two opt-in tests launch local release binaries inside temporary directories. Neither test downloads an executable. Set `OPEN_VLOGS_TEST_REFERENCE_BINARY` to an absolute path to `victoria-logs-prod` and `OPEN_VLOGS_TEST_VLAGENT_BINARY` to an absolute path to `vlagent-prod`, then run `go test -race ./internal/ingest -run TestNativeReference -count=1 -v`. The sender test verifies three routes at once. The receiver test writes records through both native endpoints and queries the resulting tenants, timestamps, Unicode labels and messages.

## Require an unmodified migration target

A migration tool can POST an empty payload, then repeat the same checks with each data batch. Use `version=v1&preserve_stream_labels=1` and set `X-Open-VLogs-Require-Exact-Write` to the intended decimal `account:project`. The request header, effective tenant and tenant in each encoded record must agree. A multitenant route, forced fields, transformations or a local sink without synced exact writes return HTTP 412. A retention, backfill or future-time violation, a failed sync or an unsuccessful probe of a storage node fails the write. Ordinary native writes keep their existing time-window behavior.

Exact requests also reject debug mode, missing or empty messages, empty fields or labels, invalid UTF-8 and reserved fields that normalization would replace. A scoped credential cannot turn an attempted dry run into an exact write. The receiver validates the complete native payload before starting its first write.

Require both the tenant echo and `X-Open-VLogs-Exact-Durability: sync`, including on the empty probe. Check the expected ingested count and zero skips. Older versions echoing only the tenant cannot certify persistence. An error can follow earlier commits, including other shards in the same request. Reconcile with a separate read after each window.

For a migration inventory, [request synced reads](../migration.md#confirm-the-read-path-before-switching) and verify the response through the end of the stream. The `/select/logsql/query` response includes `X-Open-VLogs-Tenant` and `X-Open-VLogs-Query-Scope`. A `restricted` scope means row or field policies, extra filters or hidden fields can affect the visible contents. A `full` scope is relative to the effective tenant and the caller’s query. Also check query selection, time range, `VL-Partial-Response` and error trailers. Headers cannot detect transformations by another proxy or unreported restrictions on an external source.

## Receive from vlinsert

A [VictoriaLogs insert node](https://docs.victoriametrics.com/victorialogs/cluster/) can use Open VLogs or `ovagent` as a write target. For a private test, start an empty Open VLogs server on loopback port 19428. Run the released sender on a second port, disabling its query routes.

```sh
victoria-logs-prod -httpListenAddr=127.0.0.1:19429 \
  -select.disable -storageNode=127.0.0.1:19428
```

Use the earlier synthetic request to port 19429. To make the pending data visible immediately, run `curl -fsS -X POST http://127.0.0.1:19429/internal/force_flush`. Query the receiving server directly on port 19428. Confirm the expected IDs in each tenant. The sending frontend can accept requests before the receiving node commits them. Use a durable relay when necessary.

The server and agent handle `POST /internal/rpc/insert?version=v1` and the `/internal/insert` alias. The sender sets `Content-Type: application/octet-stream`, with zstd or no compression. Each record supplies tenant, timestamp and labels. A record attribute can differ from the label of the same name. Request tenant headers, field overrides, debug and other protocol options are rejected. Frames are checked before writing. Disk errors or loss of the response can still leave committed rows, so reconcile retries by event identity.

`POST /internal/rpc/force_flush?version=v1` takes an empty body. On the server this requests a storage flush. On the agent it waits up to 15 seconds for outgoing queues to drain. That confirms the configured receivers acknowledged the data, subject to the configured drop policy. It cannot command a separate remote database to flush. A timed-out wait returns 503 and leaves pending packets in place.

- Keep private routes on a trusted network. The server requires administrator rights when authentication is enabled. A scoped tenant credential receives 403. On the agent use the same global credentials as other receivers. Agent senders can choose any tenant.
- Both `-insert.disable` and `-internalinsert.disable` close these routes. Server-only `-insert.disablePublic` keeps internal writes active. A server configured for buffered local acknowledgments does not offer the storage write RPCs.
- `-internalinsert.maxRequestSize` defaults to 64 MiB. Both wire and decoded request bytes are bounded. The public native limit is independent.
- Use a separate destination when testing. Adding another address to a list of `-storageNode` values shards incoming data. It does not mirror history. Use the [migration tool](../migration.md) for historical records.

The [live test](../../internal/app/victoria_insert_test.go) launches a released server in its insert role. It checks zstd, uncompressed writes, and a pre-commit 503 retry through the disk-backed agent queue. Three events from two projects arrive under the expected tenants, including nested fields, Unicode and timestamps one nanosecond apart. With `OPEN_VLOGS_TEST_REFERENCE_BINARY` set, run `go test -race -count=1 ./internal/app ./internal/ingest ./cmd/ovagent -run 'VictoriaInsert|InternalInsert'`. This checks incoming writes, independently of the Open VLogs peer protocol.
