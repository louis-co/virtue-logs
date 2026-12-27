# Rebalance historical logs into a fresh storage pool

Use `ovmigrate -rebalance` to copy a fixed, quiet historical interval between **two disjoint Open VLogs clusters**. The new frontend distributes inserts over its own storage peers. The tool compares exact row multiplicities across the logical pools and verifies the full interval after copying. **It never deletes the old rows, changes membership, switches traffic or follows live writes.**

Adding a storage node only distributes new writes. For history already in the old pool, build the replacement alongside it, choose a frozen interval, review a read-only plan and explicitly approve its digest. If the destination already contains an unrelated population in the same tenant and interval, see [historical reconciliation](recovery.md). To move one tenant from VictoriaLogs, see [migration](migration.md).

## Before starting

1. **Isolate the pools.** Run two [cluster frontends](cluster.md). The source needs query and administrative discovery routes. The destination needs those plus native ingestion. Check the configured storage nodes, directories, read topology and free space on both sides. Use distinct storage paths for the new pool. Keep a [verified backup](backup.md) of anything irreplaceable.
2. **Freeze the interval.** Pause backfills, deletes and late arrivals. Wait for outstanding sends to drain. Choose an end in the past, and ensure that retention, disk pressure or partition changes cannot remove rows during the move. Keep the destination interval exclusive to this job. `-quiesced` is your confirmation of these conditions. The tool cannot enforce them on remote processes.
3. **Use consistent endpoints.** Pin each URL to one complete, read-after-write view. Disable intermediary caching. Do not combine the old and new nodes under a single query frontend, which would expose duplicate copies. Verify the same physical storage is never reachable through two routes.
4. **Prepare access.** Each reader must list tenants with `POST /select/tenant_ids`, call `POST /api/cluster/probe` and export complete log records and counts from `POST /select/logsql/query`. On a protected installation these discovery routes require administrative access. The destination writer must be authorized for every selected tenant without forced fields or remapping. Validate ingestion limits and storage capacity, including the retained old pool.

Use the [migration environment settings](migration.md#credentials-and-controls) for authentication and private CAs. The source and destination use separate `OVMIGRATE_SOURCE_` and `OVMIGRATE_DESTINATION_` reader credentials. Supply a separate `OVMIGRATE_DESTINATION_WRITE_` credential if needed. Inject credentials from a secret manager. Keep them out of URLs, shell history and report files. Use HTTPS outside loopback.

The tool checks every immediate peer using the frontend's probe. It rejects an empty, duplicated, overlapping or unavailable peer set, ignores ordering and binds the sorted identities to the plan. Peer URLs are never followed by the migrator or included in reports. Normalized host, port and path checks cannot detect every DNS alias, proxy route, shared disk, replaced node behind a stable URL or overlap below another frontend. Confirm the physical layout independently. A healthy probe does not prove that the configured peers include every intended historical shard.

## Review a plan

Run from the repository root. The following local example uses a private directory on durable storage. Use new paths and dates for your own deployment and confirm both clusters retain the requested interval.

```sh
umask 077
job="$HOME/rebalance-orders-june"
mkdir -m 700 "$job"
go build -mod=readonly -o "$job/ovmigrate" ./cmd/ovmigrate

export OVMIGRATE_SOURCE_URL=http://127.0.0.1:19430
export OVMIGRATE_DESTINATION_URL=http://127.0.0.1:29430

move_history() {
  "$job/ovmigrate" -rebalance -tenants all \
    -start 2026-06-01T00:00:00Z -end 2026-06-02T00:00:00Z \
    -window 1h -state "$job/state.json" -temp-dir "$job" \
    -examples 0 -json "$@"
}

move_history > "$job/preview.jsonl"
tail -n 1 "$job/preview.jsonl"
```

The default preview sends read and probe requests only. It leaves no checkpoint or lock. Inspect every `window` and the final `summary` before proceeding. Check the expected `source_nodes`, `destination_nodes`, tenant IDs, time range, volumes and `complete: true`. For a fresh job, expect `destination_rows` and `excess` to be zero and `missing` to equal `source_rows`. A nonempty destination can be compared, but a fresh write refuses even a matching subset. A resume accepts only the progress allowed by its checkpoint.

* `-tenants all` discovers tenants with events in the source interval. An unexpected destination tenant in that interval stops an all-tenant job. An empty source interval is rejected.
* `-tenants 7:9,7:10` limits the move to those tenants and leaves every other tenant alone. Each selected tenant must have at least one source row. Tenant IDs stay unchanged. Omission, duplicate identities, remapping and `-reconcile` are rejected.
* Order is numeric account and project, then chronological UTC windows. The first instant is inclusive and the last exclusive. Each next start is the preceding end. The last window is shortened when required. RFC3339 timestamps and signed integer nanoseconds with the `ns` suffix retain nanosecond precision. Intervals touching or crossing epoch zero are unsupported.
* `plan_sha256` binds the endpoint identities, topology, selection mode, resolved tenant list, exact grid and every source window fingerprint. It stays stable as destination rows arrive and when peers are reordered. A data change, membership change or different URL, selection or grid requires investigation and a new review.
* A plain preview exits 0 after a complete comparison, including differences. `-verify` returns 2 on differences. Any error or plan mismatch returns 1 and the results are incomplete. The JSON reports contain hashes and tenant metadata. Keep them private.

## Copy and verify

Use a successful, complete preview of the intended source and an empty destination scope. Extract the reviewed digest from that report. Stop on any failed command and investigate before moving on.

```sh
plan=$(python3 - "$job/preview.jsonl" <<'PY'
import json, sys
with open(sys.argv[1]) as report:
    last = None
    for line in report:
        last = json.loads(line)
if not (last and last.get("type") == "summary" and last.get("complete")
        and last.get("mode") == "rebalance-preview" and last["source_rows"]
        and last["destination_rows"] == 0 and last["excess"] == 0):
    raise SystemExit("Expected a completed preview against an empty scope")
print(last["plan_sha256"])
PY
)

move_history -write -quiesced -plan "$plan" > "$job/copy.jsonl"
move_history -verify -plan "$plan" > "$job/verified.jsonl"
tail -n 1 "$job/verified.jsonl"
```

Every write first rechecks **all** selected windows and the reviewed digest before contacting the native writer. It sends an empty exact-write preflight for each tenant needing data. The tool stages the missing rows for one window, confirms the live destination still matches, records an intent before every batch and sends only the missing multiplicities through `/insert/native?version=v1&preserve_stream_labels=1`. Each response must acknowledge the intended tenant, exact insert count and zero skips.

Reads require full visibility, tenant echoes, `allow_partial_response=0`, a definitive `VL-Partial-Response: false`, clean trailers, complete record metadata and a matching independent count. The [row comparison](migration.md#what-counts-as-the-same-event) covers nanoseconds, messages, visible fields and stream labels independently, including an attribute shadowing a stream label. Opaque storage-local stream IDs can be regenerated. Repeated rows are distinct occurrences.

The command verifies each copied window and then reads the entire range again, including already completed windows, before reporting success. In the independent verification look for `complete: true`, `equal: true`, matching source and destination counts, zero missing and excess, and the same plan digest. Check actual per-node counts through trusted local diagnostics where available. Exact balance is workload-dependent. The tool guarantees no specific partition layout or row count per node.

## Resume, inspect failures and plan the traffic switch

If a POST times out, the destination may contain none, some or all of that batch. **Stop and establish read-after-write visibility first.** Keep all other writers and retention changes out of the interval. Restore the expected peer membership and confirm pending writes have finished. Never start another copy job to override an ambiguous result.

```sh
move_history -plan "$plan" > "$job/after-interruption.jsonl"
move_history -write -resume -quiesced -plan "$plan" > "$job/resumed.jsonl"
move_history -verify -plan "$plan" > "$job/reverified.jsonl"
```

* Keep the original preview, digest, state path, URLs, tenants, interval and window size. The single private checkpoint is locked and atomically replaced after syncing. It contains the plan binding, count of verified windows, next UTC instant, history hash and any pending intent. The lock file can remain after exit. Its OS lock is released on process exit.
* Resume re-reads every completed window against the history chain, checks the interrupted source and plausible acknowledged plus in-flight counts, and requires untouched windows to be empty. It recomputes the live difference before sending. A completed resume rechecks the entire dataset and sends no inserts. `acknowledged` counts replies observed during the current invocation only.
* If no checkpoint exists after a failed preflight, correct the issue and recheck the original preview before beginning a fresh job against an empty scope. If the checkpoint is missing and the target contains data, preserve the evidence and investigate. A different state path does not authorize adoption of those rows.
* If tenants, topology, source history or destination contents unexpectedly change, keep the original cluster online. Investigate the divergence, validate backups and build another fresh destination if necessary. The workflow has no automatic cleanup or rollback.
* Keep the old cluster and backup available after successful verification. Separately account for logs outside the interval, late arrivals and any live tail. Test representative application queries against the new cluster and verify every relevant tenant. Switching readers and writers is a separate operator decision. Never query both complete copies together.

This is an offline comparison and reconciliation protocol. It provides no distributed lock, snapshot isolation across shards or exactly-once guarantee under concurrent mutation, proxy filtering or stale reads.

## Capacity and verification

The default window is five minutes. Each invocation supports at most 1,000,000 tenant-window pairs and 65,536 discovered tenants per pool. A write keeps one 32-byte comparison per pair. Each pool supports at most 4,096 immediate peers and 8 MiB per metadata response. For larger jobs select a wider window or split by disjoint intervals or tenants with separate checkpoints. Smaller windows bound individual exports and scratch requirements.

`-index-rows` defaults to 65,536 distinct hashes before sorted runs spill to disk. `-batch-rows` defaults to 512, with a 2 MiB payload cap per native request. `-stage-limit` defaults to 1 GiB of encrypted staging per window and excludes the fingerprint index. Scratch files are private and unlinked on creation. Budget for simultaneous merge runs. `-timeout` defaults to two minutes per request. See [resource bounds](recovery.md#resource-bounds) for staging and index details. Throughput depends on several complete reads, network bandwidth and storage speed.

Run the [isolated rebalancing drill](../tests/cluster/rebalance.py) from the checkout with local Go dependencies.

```sh
go test -race -count=1 ./cmd/ovmigrate ./internal/migrate
go build -mod=readonly -o ./bin/ ./cmd/open-vlogs ./cmd/ovmigrate
python3 tests/cluster/rebalance.py
```

The drill starts two storage processes behind the old frontend and three behind the new one. It uses independent loopback proxies, three synthetic tenants, nanosecond boundaries, a nine-nanosecond final window, an empty window, deliberately repeated rows and an OpenTelemetry label collision. It checks source and destination outages, incomplete replies, an altered peer set, one lost acknowledgement and a killed migrator at the tenant boundary. It restarts storage, reorders peers and compares full JSON event multisets and count queries on every leaf independently of the migration fingerprint.

Repeated local runs, including one with race-instrumented binaries, preserved all 2,064 occurrences. At the second interruption 810 rows were durable. Resume appended the remaining 1,254, and a completed resume sent zero inserts. These are synthetic correctness results. They do not simulate hardware failure, power loss, WAN partitions or production throughput.
