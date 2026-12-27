# Recover an oversized event from ovagent

Use this option when one oversized file or Kubernetes event must not block the rest of that file. The default behavior is to flush preceding rows and retry the blocked event. Leave this default in place when downstream order is essential.

## Enable local quarantine

```sh
ovagent -tmpDataPath=/var/lib/ovagent \
  -fileCollector.glob='/var/log/my-service/*.log' -fileCollector.tenantID=7:9 \
  -remoteWrite.url=http://127.0.0.1:9428/insert/jsonline \
  -remoteWrite.maxJSONLineSize=256KiB \
  -remoteWrite.fileQuarantineMaxBytes=64MiB
```

The byte budget is shared by file and pod readers, separate from the normal [packet budgets](agent-queue.md). A positive limit enables the feature. It is incompatible with `-mirrorAuthKey`. Remote HTTP, gRPC and syslog inputs do not use it.

The collector checks every applicable outbound format, including optional replicas. A shard checks only the chosen destination. Quarantine applies when an otherwise valid normalized event exceeds the block limit or the encoded JSON line limit. A small source line can expand substantially during JSON escaping. Set the JSON limit to the smallest receiver limit. A receiver with a smaller limit can still skip records. Source line limits, invalid input and decoding rules apply **before** this check. Queue capacity errors, storage faults and invalid encodings never cause a row to be moved aside.

One record is saved for the entire event. None of its replicas receive it automatically. The agent persists an uncompressed native v1 record preserving the original tenant, timestamp, stream labels and normalized fields. This file contains log data in plaintext. Use a private, persistent filesystem supporting file locks, hard links and directory sync, separate from the collected trees. The checkpoint moves only after the file and its directory entry have been synced. A crash between saving the event and saving the checkpoint can produce a second copy.

## Notice a problem

- `ovagent_collector_rows_quarantined_total` counts committed quarantine events by source. They do not contribute to forwarded or skipped row counts.
- `ovagent_collector_multiline_splits_total` counts splits as the checkpoint advances. A later blocked event cannot erase an earlier count or increment it again on retry.
- `ovagent_quarantine_rows` and `ovagent_quarantine_bytes` include files from previous runs. `ovagent_quarantine_limit_bytes` is the configured payload budget. Allow additional filesystem space for metadata and ordinary traffic.
- While a file is outstanding, `/ready` and `/insert/ready` return 503. Delivery of other events continues. A drain cannot report success. Shutdown reports pending records and exits with an error. Restarting with quarantine disabled or a budget smaller than the published records fails. An interrupted write that left only a private `.pending-<digits>` staging file does not block restart. The agent removes the temporary file even when quarantine is now disabled and resumes from the previous checkpoint. An invalid entry or damaged published file still fails validation.
- At 4,096 files or the configured byte limit, the next oversized event pauses its input with `quarantine_full`. An I/O problem reports `quarantine_io`. No evictions run in this directory.

## Recover offline

1. Stop the agent. Preserve the original input and queue state. Check the expected destinations, their tenant overrides and the original shard selection before sending anything. The filename records the **input** tenant. If routing changed, establish the intended mapping independently.
2. In the directory selected by `-remoteWrite.tmpDataPath` (default `vlagent-remotewrite-data` under `-tmpDataPath`), inspect `.ovagent-quarantine-v1`. Each private file is named `account-project-sha256-nonce.native`. Verify the SHA-256 of the entire file against its name. The nonce keeps identical legitimate occurrences separate. Never replay temporary files or a file with an inconsistent digest. Restart also checks file type, permissions, tenant and digest.
3. Compare existing event counts and contents with the original producer inventory. For an Open VLogs destination with the **same** tenant and no transformations, send an empty preflight and then the file using [exact native writes](sources/native.md#require-an-unmodified-migration-target). The example below targets local tenant `7:9`. Run the first command and verify its response before running the second. Use appropriate TLS and credentials outside loopback.

```sh
url='http://127.0.0.1:9428/insert/native?version=v1&preserve_stream_labels=1'
exact_write() {
  curl --fail-with-body --silent --show-error --include \
    -H 'Content-Type: application/octet-stream' \
    -H 'AccountID: 7' -H 'ProjectID: 9' \
    -H 'X-Open-VLogs-Require-Exact-Write: 7:9' \
    --data-binary "$1" "$url"
}
exact_write ''
```

Require HTTP 200, an empty body, tenant echo `7:9` on `X-Open-VLogs-Require-Exact-Write`, `X-Open-VLogs-Preserve-Stream-Labels` equal to `1` and `X-Open-VLogs-Exact-Durability` equal to `sync`. Require zero skips and zero ingested rows on the probe.

```sh
# Set file to one verified file path for this tenant.
exact_write "@${file:?choose one verified record}"
```

4. Require the same receipts with exactly one ingested row and zero skips. Query the actual timestamp and stream, and reconcile occurrences on each intended replica. If a response is ambiguous, check storage before retrying. A normal 2xx alone does not establish durability. Other receivers, tenant remapping and transformations require an independently checked conversion.
5. Move only verified files to a private archive outside the queue and the collected paths. Restart with the same checkpoint state and enough space for any remaining files. Check the gauges, readiness and any waiting rotations.

The [two-process recovery test](../tests/migration/quarantine_test.go) runs these checks on disposable storage, including a restart of the server after replay.

```sh
go test -run '^TestAgentQuarantineRecovery$' -count=3 ./tests/migration
go test -race -run 'Test(Quarantine|FileQuarantine|FileWire|Wire)' ./internal/collector ./cmd/ovagent
```
