# Move logs from VictoriaLogs to Open VLogs

`ovmigrate` compares an existing tenant with a destination tenant over a fixed time interval. Its default mode is read-only. It can copy missing occurrences, verify the result and reconcile interrupted writes. It never deletes rows, changes source configuration or moves unrelated products.

**Recovering a partially populated tenant?** Use [historical reconciliation](recovery.md) with `-reconcile` to retain destination-only rows, append only missing occurrences and verify both sets. The strict migration workflow below requires an exact match and refuses to write into a window containing excess rows.

**Migrating after deletions?** A VictoriaLogs export can contain records without messages. Strict migration refuses these. Review [deletion marker checks](deletion-markers.md) before opting in with `-allow-deletion-markers`. This requires a quiet historical source and independent confirmation that messages are visible.

**Switching readers?** [Replay your dashboards and alert queries](query-replay.md) against both engines. Compare the visible results as well as raw row counts. Check that the interval contains expected events.

**Checking an active dual write?** [Verify a live mirror](mirror.md) through one configured relay. This operation briefly holds new deliveries, flushes both receivers and compares one tenant while the relay continues accepting batches. No switching or repair happens automatically.

## Choose a stable interval

Use a historical interval that both databases can retain for the entire run. Pause writes into that interval, including late arrivals and backfills. Check the destination retention, future-time, line-size and field-count limits first. Use a fresh destination tenant or one known to contain only a subset of the same rows.

Give the source and destination readers access to the **complete** tenant. A row filter or field-hiding policy changes what can be compared. A migration can only establish parity of the data visible to its credentials. Use a scoped destination writer for the same tenant, without transformations or forced fields. Isolate the destination from other writers until the final check.

Preview, copy and verification require a past end time. The destination must confirm full tenant visibility and complete responses. An Open VLogs source that declares its scope must confirm the same. Use `-require-source-scope` when reading from Open VLogs to reject an endpoint or proxy that omits this confirmation. A standalone VictoriaLogs source can omit scope headers. The report then shows `source_scope=unmarked`. Independently confirm its read access. The client cannot detect filters that an upstream proxy never declares.

### Confirm the read path before switching

Upgrade all Open VLogs storage nodes and query frontends before running the current client. Inventory requests ask for `X-Open-VLogs-Require-Durable-Read: sync`. An Open VLogs reader must confirm `X-Open-VLogs-Durability: sync` for both the rows and their independent count. This includes empty shards and the case where no records need to be copied. A successful probe, a matching count or a reader reporting full visibility alone cannot certify storage durability.

A frontend obtains this confirmation on each scan from every participating node, including other frontends. An Open VLogs read bridge checks both queries against each upstream. If a bridge includes VictoriaLogs, compare its sources separately. A standalone VictoriaLogs source can still be used with the unmarked source limitation above. Normal interactive search can read a buffered node.

In the [two-frontend restart drill](../tests/migration/cluster_test.go), all 120 events were visible before a buffered leaf crashed. Both verification and copy refused the unsafe storage path. After restarting in synced mode, the tool found one missing row and repaired it. A second forced restart of both leaves retained all 120 events. This drill runs disposable processes on one host.

## Preview, copy and verify

Build from the repository root. Set the URLs to base paths, including a reverse-proxy prefix if one is required. Here the source is on port 9428 and the destination is on a separate local port.

```sh
go build -o /tmp/ovmigrate ./cmd/ovmigrate

export OVMIGRATE_SOURCE_URL=http://127.0.0.1:9428
export OVMIGRATE_DESTINATION_URL=http://127.0.0.1:9429

compare_logs() {
  /tmp/ovmigrate -source-tenant 7:9 -destination-tenant 8:10 \
    -start 2026-06-01T12:00:00.123456789Z \
    -end 2026-06-01T12:10:00.123456789Z \
    -window 5m -state "$HOME/checkout-migration.json" "$@"
}

compare_logs
```

Choose dates covered by both deployments. The start is inclusive and the end exclusive. Timestamps accept RFC3339 with up to nine fractional digits or exact Unix nanoseconds with the `ns` suffix. For example, `1780315200123456789ns` identifies the start above. A range touching or crossing Unix epoch zero is rejected because some endpoints use zero as an open boundary.

Review **missing** and **excess** counts. A missing occurrence exists only on the source. An excess occurrence exists only on the destination. If the counts match but one message changed, the comparison reports one missing and one excess row. Any excess blocks copying into the affected window. Earlier verified windows remain committed.

After reviewing the preview, opt into copying and run a separate comparison.

```sh
compare_logs -write
compare_logs -verify -json
```

Only switch readers over after a complete, equal verification. Keep the old database available until you have checked application queries, representative streams and retention behavior on the new database. A historical copy does not follow new writes.

| Command mode | Database effects | Exit status |
| --- | --- | --- |
| Default | Compare all windows. No insert requests or checkpoint. | 0 for a completed preview, including differences |
| `-verify` | Same read-only comparison. | 0 equal, 2 different |
| [`-verify -tenants all`](tenant-inventory.md) | Discover tenants on both sides, compare each one and repeat discovery. Requires the same IDs and unrestricted access. | 0 equal, 2 different, 1 incomplete or source empty |
| [`-replay-queries`](query-replay.md) | Read each exact query from both engines. No writes or checkpoints. | 0 all equal, 2 different, 1 incomplete |
| [`-check-mirror`](mirror.md) | Temporarily hold deliveries, request both flushes, compare, release. No ingest requests. | 0 equal and nonempty, 2 different, 1 inconclusive |
| `-write` | Stage missing occurrences, recheck the destination, send the batches and compare both sides again. | 0 after all windows verify |
| `-write -resume` | Validate the existing checkpoint and reconcile outstanding work. | 0 after all windows verify |

Any configuration, connection, data-integrity or checkpoint error returns 1. A failed summary is incomplete, even if the last observed counts match.

## Credentials and controls

Use a secret manager to inject these settings into the process environment. Avoid credentials in shell history, URLs and checkpoint files.

| Environment prefix | Role |
| --- | --- |
| `OVMIGRATE_SOURCE_` | Read VictoriaLogs |
| `OVMIGRATE_DESTINATION_` | Read Open VLogs and write if no separate writer is configured |
| `OVMIGRATE_DESTINATION_WRITE_` | Optional dedicated writer identity |

Append `BEARER_TOKEN` or both `USERNAME` and `PASSWORD` to a prefix. Configure a private certificate authority with `OVMIGRATE_SOURCE_CA_FILE` or `OVMIGRATE_DESTINATION_CA_FILE`. The writer uses the destination's TLS settings. Credentials require HTTPS outside loopback. Redirects and base URLs containing credentials, query parameters or fragments are rejected. HTTP responses must confirm the expected tenant in `AccountID` and `ProjectID`.

| Option | Default |
| --- | --- |
| `-source`, `-destination` | `OVMIGRATE_SOURCE_URL` and `OVMIGRATE_DESTINATION_URL` |
| `-source-tenant`, `-destination-tenant` | `0:0` and the source tenant. A single account implies project 0. |
| `-window` | 5 minutes. The last window is shortened to the requested end. |
| `-timeout` | `OVMIGRATE_TIMEOUT` or 2 minutes per HTTP request. Each source export finishes before the first data batch for its window. |
| `-require-source-scope` | Require full tenant visibility headers on the source. Off by default for VictoriaLogs. |
| `-stage-limit` | Maximum encrypted scratch space per write window, 1 GiB by default, separate from the fingerprint index. |
| `-index-rows` | 65,536 distinct row hashes in an in-memory run. Lower this to constrain RAM. |
| `-temp-dir` | The OS temporary directory. Allocate scratch space for large windows. |
| `-batch-rows` | 512, up to 1,000. Requests also flush at a 2 MiB payload boundary. |
| `-examples` | Three differing row fingerprints with both multiplicities per window. Use 0 to omit. |
| `-state` | `ovmigrate-state.json` in the current directory for write mode. Use a private durable directory. |
| `-json` | Emit one JSON object per window plus a summary, suitable for an audit log. |

JSON reports include the half-open bounds, initial comparison, acknowledged transfers, any post-write comparison and per-side SHA-256 digests. The final `complete` and `equal` fields distinguish a clean comparison from incomplete work. The separate `covered` field means every source occurrence is present. Check `equal` for a strict migration because coverage allows extras. Keep reports private. They contain counts, time ranges and fingerprints, which may themselves be sensitive.

## Resume after an interruption

Wait for outstanding writes to finish and for the destination reader to see committed data. Use the same endpoints, tenants, bounds, window size and checkpoint path.

```sh
compare_logs -write -resume
compare_logs -verify -json
```

1. The checkpoint is private, locked and replaced atomically. Its job fingerprint binds the URLs, tenant pair, time bounds, window size and source scope requirement. The lock file can remain after exit. The OS releases the lock when the process exits.
2. Before each batch, the utility syncs the checkpoint with an in-flight count. An HTTP failure stops the run. A response code alone cannot establish whether the destination stored none, some or all of that batch.
3. Resume rechecks previously completed windows and their digest chain. It compares the interrupted source window with its original fingerprint and confirms the destination count fits the acknowledged and in-flight bounds.
4. The utility matches existing destination occurrences against source occurrences. Only the remaining multiplicity of each exact row is eligible to be sent.
5. A changed source, an unexpected destination count, an excess row, a tenant mismatch or an incompatible checkpoint stops reconciliation. Inspect a read-only preview and resolve the discrepancy before retrying.

This is a client-side reconciliation protocol. It assumes quiescent input, exclusive access to the target interval and read-after-write visibility. It cannot provide transactional, exactly-once delivery against a concurrently modified database. Losing a checkpoint removes the prior history check. An ordinary preview still compares both live datasets.

## What counts as the same event

Each window is streamed from the [VictoriaLogs query API](https://docs.victoriametrics.com/victorialogs/querying/#querying-logs) with `query=*`, explicit UTC bounds and `allow_partial_response=0`. A separate `* | stats count() as ovmigrate_count` query checks the number of exported rows. Partial responses, error trailers and malformed or out-of-range rows abort the scan.

Each complete event must include its timestamp, message, stream identifier and [stream label set](https://docs.victoriametrics.com/victorialogs/keyconcepts/). The importer preserves signed Unix nanoseconds, visible string fields and stream labels separately. If a resource label and a record attribute share a name, the exporter may return that key twice. The first value must match the stream label. The final value becomes the visible field. Ambiguous duplicates and incomplete projections fail closed.

The row fingerprint is SHA-256 over the native v1 record without its eight-byte tenant prefix. Fields and labels are sorted and length-prefixed. Timestamp offset and display formatting normalize to the same instant. The opaque `_stream_id` is regenerated in the destination tenant. Every other visible field participates. A window fingerprint hashes its sorted sequence of row fingerprints and unsigned 64-bit big-endian occurrence counts. Equality is duplicate-sensitive and independent of export order. As with any digest comparison, this assumes no SHA-256 collision.

When distinct rows exceed the memory limit, the utility merges sorted temporary runs. Each spill entry holds a 32-byte hash and two eight-byte counts. Reserve space for simultaneous input and output runs. Files are opened privately and immediately unlinked. Neither the checkpoint nor the spill files store raw events. A second source stream looks up each occurrence to decide whether it needs copying. Changed or unrecognized rows stop the transfer. Smaller windows reduce disk and timeout requirements.

The first required write probes `/insert/native?version=v1&preserve_stream_labels=1` with an empty POST. The destination must confirm the expected tenant, independent label preservation and [synced exact writes](sources/native.md#require-an-unmodified-migration-target). Upgrade every frontend and storage node before a migration. Older servers may echo the tenant even when storage can discard rows. A missing durability receipt, a buffered target or a forced-field writer stops the migration.

Missing rows are [staged locally](recovery.md#resource-bounds). The client checks the source contents against the plan and compares the destination again before sending the first data batch for the window. Every batch must confirm durable acceptance of the exact number of rows with zero skips. Both databases are queried again after writing. Concurrent writers can still race the last comparison. A failed batch may have committed a prefix or a subset of shards. Resume from the checkpoint after the in-flight request has settled.

## Saved stream references

Use the [read-only stream ID lookup](stream-map.md) for searches or dashboards that pin specific source IDs. Verify each `mapped` result against a known interval under full tenant visibility. The lookup matches stream labels. Use a separate event comparison to establish row equality.

For a remapped migration, pass both `-source-tenant 7:9 -destination-tenant 8:10` to `-map-stream-id`. Put `"tenant": "7:9", "destination_tenant": "8:10"` in the [query replay manifest](query-replay.md). Each reader checks its own tenant. The manifest runs unchanged queries, so a pinned source stream ID or a tenant label embedded in a query still needs review.

## Reproduce the tests

```sh
go test -race ./cmd/ovmigrate ./internal/migrate
OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod \
  go test -race -count=1 -run TestReferenceMigration ./internal/migrate
```

The opt-in test starts a released VictoriaLogs executable with temporary storage and an isolated Open VLogs destination. Synthetic cases cover escaped labels, a shadowed OpenTelemetry resource attribute, repeated records, two five-nanosecond windows, excluded boundaries and tenant remapping. Separate recovery tests simulate a lost acknowledgement after zero, one or two occurrences were accepted.

A standalone loopback run with VictoriaLogs v1.56.0 migrated 20,013 synthetic rows into a fresh Open VLogs process with separate reader and writer credentials. It included 20,000 distinct rows at one timestamp and forced spills at 1,024 distinct hashes. Verification after restarting the destination matched all 20,013 rows. A completed resume acknowledged zero new rows. This checks correctness on a synthetic workload and makes no throughput claim.
