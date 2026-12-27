# Recover a replica after losing a shard

A healthy cluster and its replica can store the same event on completely different nodes. To repair the replica, compare all the events visible through each frontend, including duplicate occurrences. The [reconciliation guide](recovery.md) has the operator commands, access requirements and restart procedure.

This [reproducible drill](../tests/migration/cluster_test.go) runs the shipped `open-vlogs` and `ovmigrate` binaries on loopback. It simulates losing one storage directory, replacing it with an empty one, and losing a write acknowledgement during recovery. The old directory stays intact. All data is synthetic.

## Run the drill

From the repository root with the Go dependencies already cached, run

```sh
go test -count=1 -v -run '^TestClusterRecovery$' ./tests/migration
```

The harness builds the child binaries with `go build` and module downloads disabled. It starts seven server processes and a test-only response proxy. Each server gets a private temporary directory and a loopback port. No existing database, credentials or reference binary are required. The test skips in short mode.

To repeat with race detection on the harness, then instrument the child binaries too, run

```sh
go test -race -count=3 -v -run '^TestClusterRecovery$' ./tests/migration
GOFLAGS=-race go test -count=1 -v -run '^TestClusterRecovery$' ./tests/migration
```

## What the drill checks

The two frontends have different shard counts and node order. One writes to two storage nodes in tenant `7:9`. The replica receives the same input in reverse order on three nodes in tenant `8:10`. Both frontends permit partial responses by default. Recovery explicitly requires a complete response from each.

The test uses four consecutive two-second windows beginning at `2026-06-01T12:00:00.123456789Z`. Each window includes events at its start, one nanosecond after it and one nanosecond before its exclusive end. Of 3,600 distinct events, 84 occur four times each. Rows include sparse fields, quoted multiline text, Unicode and two stream labels. The replica also has 12 local diagnostics, two surplus occurrences and one event with the same fields and timestamp but different stream membership.

Three consecutive harness runs on December 25, 2026 produced the following counts. An additional run with instrumented server and migration binaries reproduced them.

| Step | Observed result |
| --- | --- |
| Seed and flush | 3,852 source occurrences and 3,867 on the replica, including 15 surplus occurrences. |
| Kill one replica node | 1,284 occurrences offline. All 84 duplicate groups lost some copies. The strict count returned HTTP 502. The explicitly partial count returned 2,583 with `VL-Partial-Response: true`. |
| Attempt recovery during the outage | `-reconcile -write` refused the incomplete destination with zero native insert requests. |
| Replace the failed node, then stop a source node | The destination was readable again. Recovery refused the incomplete source with zero native insert requests. |
| Restore the source and preview | Four windows, 1,284 missing and 15 surplus. No insert requests or recovery checkpoint. The comparison spilled to a temporary disk index in each window. |
| Apply and disconnect | 321 occurrences confirmed in the first window. The next 37 reached the storage nodes before the proxy dropped the response. The client stopped with an uncertain batch. The leaves contained 358 new events. |
| Kill and restart all three destination storage processes | The same 358 new events remained visible after WAL recovery. The destination frontend restarted with a different node order. |
| Resume with `-write -resume` | 926 additional occurrences sent. Total appends matched the 1,284 lost occurrences exactly. |
| Restart all seven processes and reorder both frontends | `-verify` confirmed coverage. Repeating `-write -resume` sent zero native requests. All 3,867 destination occurrences were present, including the original 15 extras. |

The verifier reads each storage node directly through the HTTP API. It compares full JSON rows with occurrence counts, independent of the migration fingerprint and native wire encoding. It removes only the opaque `_stream_id` after checking that the ID exists. It also checks the two frontend totals, each surviving shard's original contents, two out-of-range destination events, 11 events in destination tenant `8:11` and four in source tenant `7:10`.

The target is **covered** and **unequal**. The source has no missing occurrences, while the destination still owns its extra data. The repair appends through normal [cluster routing](cluster.md), so a recovered event can reside on any destination node.

## Operational boundaries

- Restore the expected read topology first. A node that is merely offline can bring its rows back later. Keep an old failed disk out of the read set once its missing rows have been replaced.
- Confirm the healthy source covers the entire interval. Destination-only data lost with a failed disk requires another backup. This test places extra records and unrelated tenants on surviving nodes.
- Freeze historical windows and wait for pending deliveries to settle. Pin each side to one consistent cluster, require full tenant visibility and confirm read-after-write consistency. A stale replica or two overlapping readers can corrupt the comparison even if the HTTP responses report success.
- The disconnect happens after a successful write. Real outages may leave only part of a batch durable. Inspect the affected systems before resuming. The drill exercises process crashes and WAL replay on a local filesystem. It does not emulate damaged media, power loss, WAN partitions or concurrent live writes.
