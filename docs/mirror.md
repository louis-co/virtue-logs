# Verify a live dual write before switching reads

Use `ovmigrate -check-mirror` when one durable [ovagent](agent.md) delivers the same events to VictoriaLogs and Open VLogs. The check compares **one tenant in one fixed interval**. It counts repeated occurrences, even identical events with the same nanosecond timestamp. It never changes the read route or copies, repairs or deletes events.

The relay continues to sync and acknowledge new batches while comparison runs. Readers temporarily see older data because delivery of new packets pauses for **all tenants on this relay**. Earlier packets drain to both receivers. The client asks both receivers to flush, scans their visible events and checks the streamed counts independently. It must confirm release of the same hold before reporting success.

Tracked mirroring requires the default `-remoteWrite.overflowPolicy=reject` on every destination. The relay rejects [optional eviction](agent-queue.md) in this mode.

## Establish a clean starting point

1. Inventory every path into the two databases, including direct writes, forwarding proxies, retries, other relays and scheduled backfills. Use two distinct, stable receivers. The check compares canonical URL roots, including default ports and literal IPs. It cannot detect two DNS names, proxy paths or load balancers that alias the same store. Avoid failover to different data between requests.
2. Stop or divert earlier producers into a durable buffer. Drain and stop any old forwarders. Confirm with every receiver and intermediary that all earlier requests have finished, including timed-out requests. A sender's empty queue alone cannot establish this. If you cannot rule out earlier writes, keep the old read route and postpone verification.
3. [Copy and verify](migration.md) any closed historical intervals. Give both sides identical retention, timestamp, stream and field policies for the checked data. Exclude deletion, retention expiry, compaction that changes visible data and writes that bypass this relay during the check.
4. Start replication with a fresh, private `-remoteWrite.tmpDataPath`. An old ordinary spool cannot be adopted, even when drained. Preserve it and any independent file checkpoints. Reuse the new spool and its original two receivers for every restart. Never edit its hidden tracking files. Ensure only this relay can write the mirrored interval, then restart producers through it.

Budget free space for both durable copies and for any backlog before the check. Include a safety margin for packet overhead and retries. The hold lasts at most five minutes. Keep it short enough to fit the available queue and the acceptable read delay. A full queue refuses whole batches. Producers must handle backpressure.

### Check for colliding field names

A resource label and a log field can have the same name and different values. For example, a resource might identify `service.name=edge` while its event says `service.name=checkout`. A regular relay can move the event value to `record.service.name`. Both receivers would then agree even though queries using the original field now find different events.

A relay started with `-mirrorAuthKey` refuses a conflicting or missing field for a nonempty independent stream label. This applies before the first check, between checks and during a hold. The producer receives HTTP 503 or OTLP gRPC `Unavailable` for this conflict. Earlier batches in a large request may already be committed. Keep the source events, reconcile the accepted prefix and normalize the conflicting names at the producer before replay. Confirm that the new naming works with the intended queries. An explicit stream selector cannot bypass the check.

A refusal cancels the hold, sets `ovagent_mirror_label_conflict` to 1, makes `/ready` return 503 and prevents another check on that spool. The relay syncs an empty marker to preserve the warning across restarts. If it cannot confirm this marker on disk, drain and shutdown report an error. Preserve the spool and follow the uncertainty procedure below. Unrelated valid records can still be delivered. The guard covers conflicts visible to the relay. Upstream transformations, duplicate input keys already collapsed by a decoder and arbitrary field overrides still require independent checks. See also [duplicate keys during dashboard replay](query-replay.md#duplicate-keys-in-a-query-row).

## Example on loopback

This example assumes a standalone VictoriaLogs server on port 19428 and Open VLogs on 19430. The two servers must already be running with writable storage. Inject distinct `OV_SHIP` and `OVMIGRATE_RELAY_BEARER_TOKEN` secrets into the agent, and inject only the latter into the verifier. A producer gets only `OV_SHIP`. Choose an unused path on the first start.

```sh
ovagent -httpListenAddr=127.0.0.1:19429 \
  -httpAuth.bearerTokenEnv=OV_SHIP \
  -mirrorAuthKey=env:OVMIGRATE_RELAY_BEARER_TOKEN \
  -tmpDataPath=./relay-state -remoteWrite.tmpDataPath=mirror-01 \
  -remoteWrite.url=http://127.0.0.1:19428/insert/multitenant/native \
  -remoteWrite.url=http://127.0.0.1:19430/insert/multitenant/native \
  -remoteWrite.maxDiskUsagePerURL=1GiB,1GiB
```

Mirror control requires two replicated native v1 endpoints. The public paths are `/insert/native` and `/insert/multitenant/native`. Custom headers, URL query options apart from `version=v1`, sharding and `-remoteWrite.dropInvalid` are rejected. The control endpoint is opt-in. Give `POST /internal/mirror` its own bearer secret via `-mirrorAuthKey=env:NAME` or `file:///path`. Restrict it to operators. It cannot be authenticated by query string. Never reuse an ingest, upstream, monitoring or administrative token.

Send synthetic events with known counts and confirm both receivers have the intended tenant and labels. Then choose an absolute start and end containing the events. The end is exclusive. This example checks the minute beginning at noon UTC on December 25.

```sh
ovmigrate -check-mirror=http://127.0.0.1:19429 -mirror-hold=45s \
  -source=http://127.0.0.1:19428 -destination=http://127.0.0.1:19430 \
  -source-tenant=7:9 -start=2026-12-25T12:00:00Z \
  -end=2026-12-25T12:01:00Z -window=15s -json
```

Use HTTPS outside loopback. Include any proxy prefix in each root. The checker takes `OVMIGRATE_RELAY_BEARER_TOKEN` and optionally `OVMIGRATE_RELAY_CA_FILE`. Both [reader credentials](migration.md#credentials-and-controls) need full, unredacted visibility and permission to POST `/internal/force_flush`. Protect that administrative operation separately from log shipping. Checkers accept the tested flush reply, an empty HTTP 200. Disable proxy caching and retries of control or insert requests. The relay does not send the checker credentials to either receiver.

## Decide what to do with the result

| Exit | Meaning | Action |
| --- | --- | --- |
| 0 | A nonempty interval matched and release was confirmed. | Check independent producer counts and representative queries. Repeat for every required tenant and interval. |
| 2 | Comparison completed with missing or extra occurrences. | Keep the old read route. Investigate per-window hashes, bypass writes and transformations. |
| 1 | The check was inconclusive or failed. | Ignore matching intermediate counts. Confirm delivery has resumed before trying another check. |

Read the final `summary` in JSON mode. Require `complete`, `equal` and `mirror.released`. The `initial_pending_packets` value counts packets across both destinations. `buffered_rows` counts newly accepted rows across all tenants once per row. Rows admitted after the boundary are outside the result and should appear in a subsequent check. `destination_scope` must be `full`. A standalone VictoriaLogs source can be `unmarked`. In that case the operator must verify full visibility independently.

Both readers could omit the same row. A matching result does not establish that every original producer event arrived, that a future retry cannot duplicate it or that other intervals are equal. Keep independent producer counts. The operation needs stable input routes and receiver visibility throughout. The [historical read bridge](bridge.md) is for disjoint data. Do not combine two overlapping copies of a mirrored interval.

## Release, retry and rollback

- The deadline defaults to 45 seconds. Set `-mirror-hold` from 1 second to 5 minutes in whole milliseconds. Only one check can own a hold. Interrupting the checker triggers a release attempt. A lost client leaves an automatic expiry on the agent. A lost release reply, a changed relay process or an expired hold prevents a successful result.
- Watch `ovagent_mirror_hold_expires_timestamp_seconds`, `ovagent_mirror_buffered_rows`, `ovagent_mirror_uncertain`, queue bytes, rejected rows and dropped rows. Admission and storage failures cancel the hold and let pending deliveries resume. HTTP 409 on begin can indicate a busy relay, an incorrect pair, unhealthy queues or an uncertain prior outcome.
- A refused connection can be retried before delivery. Once a connection exists, a timeout, rejection, nonstandard acknowledgement or reported skipped row can make the outcome uncertain. A crash during an attempt can do the same. Mirror-enabled queues sync an in-flight marker before each attempt. Uncertainty survives restarts and blocks verification on this spool while regular delivery continues. A late successful retry does not clear it.
- After uncertainty, drain and stop the relay, establish that earlier attempts have finished on both sides and reconcile a quiet interval with independent counts. Resolve any duplicates explicitly. Preserve the old spool. Only after those checks start a fresh mirror spool using the initialization procedure above.
- Switch a small group of readers first. Keep replication active and both databases available. If an issue appears, route those readers back after checking source freshness. During an outage either receiver can lag. Check queued bytes, delivery errors and a known recent event before relying on either one. Repeat the comparison after the backlog drains. Retiring a receiver is a separate planned operation with producers paused, all packets drained and both stores backed up.

## Reproduce the drill

```sh
OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod \
OPEN_VLOGS_TEST_MIRROR_RACE=1 \
  go test -race -count=3 -run '^TestReferenceLiveMirror$' -v ./tests/migration
go test -race ./internal/mirror ./internal/collector ./internal/migrate ./cmd/ovmigrate
```

The [loopback drill](../tests/migration/mirror_test.go) uses released VictoriaLogs 1.57.0 plus the three locally built executables. It backfills three rows, sends another three through the relay, then accepts six more across two tenants during a stalled scan. The selected tenant reaches nine rows. It exercises receiver downtime, switching the read client back, catch-up, intentional duplicates, a killed relay with new synced packets and recovery to 18 matching occurrences. A bypass write creates a final 18 versus 21 mismatch and exit 2. The interrupted run must exit 1 even with equal counts. After bringing both receivers to 21 matching rows, the drill sends a conflicting OTLP attribute through the live relay during a comparison. The sender receives 503 and the check exits 1 even though both readers still see the same 21 rows. Separate [late delivery tests](../internal/collector/mirror_tracking_test.go) make a retry finish before the first attempt and exercise restart and first-time activation.

The drill uses synthetic data and simulated read routing on one host. [Independent Linux guest recovery](multihost.md) covers separate kernels and disks. These checks do not cover physical power loss or production traffic.
