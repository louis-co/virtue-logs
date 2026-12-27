# Recover missing historical logs

Use `ovmigrate -reconcile` when a healthy VictoriaLogs or Open VLogs source covers a **stable historical interval** and an Open VLogs destination already contains some of its events. A preview shows the missing occurrences and the rows that exist only at the destination. With `-write` the command appends just the missing occurrences. It has no delete or overwrite operation.

The [VictoriaLogs HA recovery guide](https://docs.victoriametrics.com/victorialogs/cluster/#how-to-recover-a-broken-vlstorage-node-in-ha-setup) describes a failed-disk case where the two clusters distribute logs differently. Its procedure removes a time range from one cluster before copying that range back to avoid duplicates. For an Open VLogs destination, this tool compares the two **logical tenant datasets** and can preserve the records on the surviving storage. Hardware repair, shard placement and rebuilding storage replicas remain separate operational work.

## Decide whether the interval is safe

1. Repair or replace failed infrastructure first. Confirm every expected destination node is serving its readable data. Missing or temporarily unavailable shards can make existing records look lost.
2. Use a healthy, authoritative source with complete coverage. Pin each URL to one consistent cluster. Select a past interval that both systems can retain through the final comparison. Keep it closed to late arrivals, backfills, expiration and other writers. Wait for any buffered or in-flight deliveries to settle.
3. Check that the destination reader sees acknowledged writes from the destination writer. Avoid load balancers that can alternate between unsynchronized replicas, stale caches or independent clusters. If reads can lag writes, wait for convergence before retrying. A stable but stale reader can still cause duplicates.
4. Select one account and project on each side. Use full-tenant readers and a writer authorized to append unchanged rows to the destination tenant. Remove proxy filters, hidden fields, sample rates, result caps and write-time transformations. No row selector, field projection or automatic tenant discovery is used.
5. Retain a backup and use one operator per target interval. The checkpoint lock protects only jobs using that same local file. Two independent recovery jobs can otherwise race.

The source and destination must be stable for the entire run. There is no cross-server transaction or distributed snapshot. A changed source after an append can leave already accepted rows in place. Keep readers on the healthy system until the recovery audit is complete.

## Preview and review

Build from the repository root. Use the [migration credential and TLS environment settings](migration.md#credentials-and-controls) if authentication is enabled. Keep secrets out of URLs, flags and reports.

```sh
go build -o /tmp/ovmigrate ./cmd/ovmigrate
export OVMIGRATE_SOURCE_URL=http://127.0.0.1:9428
export OVMIGRATE_DESTINATION_URL=http://127.0.0.1:9429

recover_checkout_logs() {
  /tmp/ovmigrate -reconcile \
    -source-tenant 7:9 -destination-tenant 8:10 \
    -start 2026-06-01T12:00:00.123456789Z \
    -end 2026-06-01T12:10:00.123456789Z \
    -window 5m -state "$HOME/checkout-recovery.json" "$@"
}

recover_checkout_logs -json
```

Choose the incident interval and a **new** checkpoint path for the job. The start is inclusive and the end exclusive. Bounds accept RFC3339 timestamps or exact Unix nanoseconds with an `ns` suffix. The end must be in the past. Intervals touching Unix epoch zero are unsupported. Preview sends no ingestion requests and creates no checkpoint.

For an Open VLogs source, add `-require-source-scope` to the function above. This pins the source to a reader capable of confirming full visibility. An unmarked VictoriaLogs source cannot satisfy that option. The flag is part of the checkpoint identity, so keep it consistent across the run.

Review each `before.recovery` object. `already_present` counts the overlap, `missing_examples` and `excess_examples` separate the two kinds of differences, and `expected_destination_sha256` fingerprints the entire planned result. `-examples` defaults to three per kind and accepts 0 to omit fingerprints of individual rows. Keep the audit private. Even hashes and counts can be sensitive.

### How a row is identified

The identity includes exact Unix nanoseconds, every visible field, the message and the complete stream label set. A label may differ from a same-named event attribute. The two values are preserved separately. The destination regenerates the opaque `_stream_id` and uses its own tenant. The [canonical native-record fingerprint](migration.md#what-counts-as-the-same-event) ignores JSON key order, export order and differences in timestamp spelling that represent the same instant. Digest comparison assumes no SHA-256 collision.

For each identical row, let `S` be its source occurrence count and `D` its destination count. The planner appends `max(S-D, 0)` occurrences and expects `max(S, D)` afterward. It preserves `max(D-S, 0)` extras. Two rows with the same message and different timestamps or stream labels are distinct.

| Source | Destination before | Append | Preserve as extras | Destination after |
| ---: | ---: | ---: | ---: | ---: |
| 3 | 1 | 2 | 0 | 3 |
| 1 | 3 | 0 | 2 | 3 |
| 0 | 1 | 0 | 1 | 1 |

Both sides can have the same total count and still need repair. A legitimate repeated event stays repeated. A changed event can appear as one missing and one excess, and recovery preserves both versions. Use [strict migration](migration.md) when destination-only rows must block writes.

## Append and verify independently

After reviewing the plan, keep the interval quiescent and explicitly enable writes. Each write run computes its own current plan. It never trusts a prior preview as a list of rows to resend.

```sh
recover_checkout_logs -write -json
recover_checkout_logs -verify -json
```

The final JSON object reports three separate facts.

| Field | Meaning when true |
| --- | --- |
| `complete` | Every requested window finished successfully. |
| `covered` | Every source occurrence is present at the destination. |
| `equal` | Every occurrence matches in both directions, including multiplicities. |

An incomplete run forces both `covered` and `equal` to false. A successful repair can have `covered=true` and `equal=false` when the destination has extras. In reconciliation mode, `-verify` exits 2 for missing source occurrences and 0 for complete coverage. Run an additional `-verify` without `-reconcile` if exact equality is required. Read-only preview exits 0 on a completed plan, including a plan with gaps. Any execution error exits 1.

### What the command checks

* Each export requests `query=*` with explicit UTC bounds and `allow_partial_response=0`. A separate count request checks for truncated exports. Malformed rows, missing required metadata, mismatched tenant echoes, partial or unknown responses and error trailers stop the run.
* Open VLogs readers must confirm `X-Open-VLogs-Query-Scope: full`, the expected `X-Open-VLogs-Tenant` and `VL-Partial-Response: false`. The destination always requires those confirmations. A filtered or hidden-field read is rejected. A tenant-only restriction can still give full access within that tenant.
* A standalone VictoriaLogs v1.56.0 source can omit scope and partial-response headers. The report displays `source_scope=unmarked` in that case. Its [query API](https://docs.victoriametrics.com/victorialogs/querying/#querying-logs) must still echo `AccountID` and `ProjectID`. A proxy that silently filters both export and count can defeat comparison. Confirm complete source visibility independently. Scope declarations cannot switch between marked and unmarked within a run.
* Before its first data batch, the writer runs an empty preflight. All recovery insert requests require native v1 label preservation and a [synced exact-write acknowledgement](sources/native.md#require-an-unmodified-migration-target) for the mapped tenant. Upgrade every destination server before recovery. The Open VLogs server rejects a mismatched tenant or forced field transformations before applying the data. Each response must acknowledge the entire batch with zero skipped rows.
* The client reads the source again and stages only the missing occurrences. It verifies this stream and its independent count before sending data. A second full destination fingerprint must still match the original inventory. A changed destination stops the window before any data batch.
* After appending, the client independently reads both sides again. It verifies that the source is unchanged, nothing is missing, the exact planned destination fingerprint matches, and the count and fingerprint of all excess occurrences are unchanged. No previous batch acknowledgement substitutes for this check.

### Interrupted or uncertain writes

A failed POST can mean none, some or all of its rows were accepted. Stop other writers, wait for that request to settle and confirm read-after-write visibility. Inspect another read-only preview. Use the same endpoints, tenant pair, bounds, window size, source scope setting and checkpoint to continue.

```sh
recover_checkout_logs -json
recover_checkout_logs -write -resume -json
recover_checkout_logs -verify -json
```

The journal records an in-flight count before each batch. Resume rechecks completed windows against a history digest including preserved extras. It validates the interrupted source, planned destination digest, excess fingerprint and plausible committed count, then recomputes the missing occurrences from the current live data. An incompatible checkpoint, changed history or unexpected count stops the run. A completed resume appends nothing. Keep the original checkpoint for investigation if any check fails.

A separate job with a fresh checkpoint also recomputes the current difference. It cannot verify the prior history or identify pending writes from an earlier job. Never start a second job to work around an unresolved timeout or a stale reader.

## Resource bounds

The default `-index-rows 65536` bounds distinct fingerprints per in-memory run. Larger comparisons use sorted temporary files with 48-byte entries. Merging can require simultaneous input and output files. Even rows sharing one nanosecond can spill. The client holds at most 512 rows or 2 MiB per native batch by default. `-batch-rows` accepts 1 through 1,000. The individual decoded row limit is 2 MiB and the JSON scanner permits additional wire escaping.

[Strict copy](migration.md), reconciliation, [deletion-marker migration](deletion-markers.md) and [rebalancing](rebalancing.md) stage missing payloads before writing. Each window uses an immediately unlinked scratch file with independently authenticated AES-GCM batches and a temporary in-memory key. No key or event payload goes into the checkpoint. `-stage-limit` caps encrypted file bytes per window, including framing, and defaults to 1 GiB. It excludes the separate fingerprint index. Set `-temp-dir` to a private filesystem with sufficient space. If a cap is reached before data transfer, use smaller windows with a fresh reviewed job or raise the cap before resuming the same job. If staging failed in a build predating `f4f34a7`, the checkpoint might lack a fingerprint for the interrupted window. Reconfirm the original source and destination contents against the saved preview before proceeding.

`-timeout` applies per HTTP request and defaults to two minutes. Smaller windows reduce individual export times and staging requirements. Recovery trades additional reads and local scratch space for selective writes.

## Run the isolated tests

```sh
go test -race -count=1 ./cmd/ovmigrate ./internal/migrate
OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod \
  go test -race -count=1 -run '^TestReferenceRecovery' ./internal/migrate ./tests/migration
```

The [binary test](../tests/migration/recovery_test.go) uses a released [VictoriaLogs v1.56.0](https://github.com/VictoriaMetrics/VictoriaLogs/releases/tag/v1.56.0) source and builds both local executables. On December 25, 2026 the synthetic source had 4,182 events. Of the 1,437 destination events, 1,378 overlapped and 59 were extras. The utility acknowledged 2,804 new occurrences. After restarting Open VLogs, an independent row-by-row comparison confirmed all 4,241 events, excluded boundaries and the unrelated tenant. Resuming the completed job wrote zero rows.

Local integration tests also cover escaped and shadowed labels, lost acknowledgements after zero, one or two successful writes, timeouts, stale reads, scoped identities and changed extras with unchanged counts. The tests use isolated single-node processes and local HTTP fault simulations. They do not reproduce a physical disk failure, a distributed outage or a production workload.
