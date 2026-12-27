# Open VLogs readiness

**26 December 2026 · Compared with VictoriaLogs v1.57.0**

Open VLogs has its own query engine and on-disk format. The comparison uses separate servers. Keep the original database available while evaluating a replacement. A passing test covers its named behavior. No percentage of the upstream product follows from the number of tests.

## Where the improvement matters

**Recommendation for self-hosted teams that batch writes.** Open VLogs is a clear improvement for the tested workload when the compatibility differences below do not affect the customer. The [4.8 million event replay](upstream-benchmark.md#local-comparison-on-26-december-2026) measured 2.54–2.81× the acknowledged throughput and 63% less disk use with batches of 2,000. Every timestamp was present after restart. A single sender waiting after each event managed only 323–330 rows/s against 8,766–8,789 for VictoriaLogs. Keep the existing system if that delay is unacceptable and batching is unavailable.

For self-hosted installations that value confirmed local writes, [the immediate-crash test](benchmarks.md#what-survives-an-acknowledged-write) shows a concrete gain. Both products recovered every event after a clean stop or a 12-second delay. With a process kill immediately after HTTP success, Open VLogs recovered every event in the three tested bursts. Waiting for disk can add latency. Use an independent replica or backup for disk loss.

The [explorer](explorer.md) includes a sender preview, exact time selection and an alert tester. [Tenant inventory](migration.md), [dashboard replay](query-replay.md), [live comparison](mirror.md) and [missing-only repair](recovery.md) can be used separately while the existing system remains available.

Treat mismatched alert identities, unaccounted-for events, unacceptable wait times and required unsupported protocols as reasons to keep the existing read path. Avoid using the same storage directory for the two products. Confirm the checks below on a parallel copy before changing production routing.

## Release and deployment checks

Each number identifies a work area. Keep discoveries under their area so a newly discovered case does not silently change what a finished check meant. The comparison results below use disposable synthetic data.

| ID | State | What to prove | Evidence or next check |
| --- | --- | --- | --- |
| 1 | Verified for these cases | Live queries see changing data | [Membership and inner join](../tests/query/tail_lookups_test.go) both released the waiting event after a lookup arrived. Three runs passed against both binaries. [Unit tests](../internal/search/tail_lookup_test.go) cover tenant scope, errors and idle refreshes. |
| 2 | Verified for fixtures | Dashboard calculations, alerts and exports agree | [755 query scenarios](query/compatibility.md) include 231 targeted numeric comparisons. [48 bundled requests](integrations/query-replay-checks.md) matched after omitting opaque stream IDs from event lists. Review conditional overwrites, absent labels, dynamic fields and [CSV or wildcard ordering](query/transform-compatibility.md#remaining-differences-observed-in-exploratory-queries) where used. |
| 3 | Compatibility decision | Account for six measured response differences | Compare the [exact six cases](query/compatibility.md#measured-differences) against actual consumers. Keep tenant restrictions, hidden labels and precision guarantees intact. Record an explicit alternative for any affected query. |
| 4 | Verified for fixtures | Recovery preserves the intended rows | [Rotation with every file slot occupied](collector-rotation.md), [oversized events](agent-quarantine.md), [crash recovery](benchmarks.md#what-survives-an-acknowledged-write) and [delete cancellation](delete-queue.md) have targeted regressions. Quarantine is opt-in. Collectors normally pause at an oversized output row. |
| 5 | Verified for supported paths | Existing installations can be moved without silent changes | [Verification](migration.md) now checks every selected tenant and refuses buffered Open VLogs readers. [Live verification](mirror.md) refuses an event that conflicts with its stream label. Verify [stream IDs](stream-map.md), [saved links](integrations/vmui-links.md), [deletion markers](deletion-markers.md), and [operator settings](operator-migration.md) for each deployment. The [mixed-cluster protocol](sources/storage-read.md#supported-reads) covers a subset. Use a separate full cluster for unsupported requests, especially unsorted limits. |
| 6 | Verified locally | The same release passes as a whole | The full run at `c720c34` passed `make check` with the reference, the separate GenAI module, 52 [browser tests](explorer.md) each in Chromium and WebKit, nine forward [upgrade drills](benchmarks.md#upgrade-drill) and one rollback to `b784483`. All nine bundles passed `make release-all` and `make verify-release`. macOS ARM64 ran natively. The other eight bundles passed archive and executable inspection. Repeat on each release. |
| 7 | Needs deployment data | Real dashboards and alerts return the intended records and alert identities | [Replay](query-replay.md) the actual requests over a fixed, populated time range. Review every mismatch, rejection and empty result. The [bundled replay](integrations/query-replay-checks.md) tests a sample workload. |
| 8 | Needs deployment traffic | Switching and rolling back preserves every acknowledged event | [Mirror](mirror.md) the streams, reconcile event contents and duplicate counts per tenant, switch readers, and exercise rollback at the target rate. Include delayed arrivals and refused writes. |
| 9 | Needs independent infrastructure | Losing an entire machine or disk leaves a complete recoverable copy | [Three virtual guests](multihost.md) on one host recovered 192 acknowledged events. Repeat across independent hosts and disks. Verify [restores](backup.md) and [replica repair](recovery.md) against the original event inventory. |
| 10 | Deployment-specific | Required external services behave like the controlled tests | Check only the integrations the deployment uses. Examples include [certificate issuance and renewal](acme.md), [cloud senders](sources/lambda.md), [routing](ha.md) and [Kubernetes](kubernetes-checks.md) with the chosen network and storage providers. |

Further performance tuning remains paused. The [measurements](upstream-benchmark.md#local-comparison-on-26-december-2026) do not establish the 4× target across all metrics. Acknowledgements still wait for local durable storage. Verify remote delivery separately.

## Closed reproductions

A closed case means the specific regression passed. It does not close its entire work area.

| Area | Reported behavior | Repeatable check | Fix |
| --- | --- | --- | --- |
| 1 | Live queries kept an outdated lookup after a matching record arrived | `TestTailRefreshesLookupsOncePerDelivery` and `TestRelease/tail/rolling-*` | `fae7a04` |
| 4 | Renamed logs could change tenants and replay through a sibling rule | `TestRotationSiblingOwners` and `TestRotationHardLinkKeepsLiveName` | `19ba16e` |
| 4 | An oversized CRI closing fragment could swallow or corrupt the next record | `TestOversizeCRIFinal` and `TestOversizeCRIPartialRetry` | `19ba16e` |
| 2 | Group labels named `__name__` could collapse separate alert series | `TestMetricNames` and `TestMetricNamesOracle` | `6c31ddc` |
| 5 | A restricted reader could hide excess rows or a forced field could change the copy | `TestStrictCopyPolicy` and `TestStrictCopyGuards` | `635c245` |
| 5 | Buffered or expired writes could be acknowledged without recoverable rows | `TestStrictCopyStorage`, `TestNativeExactWALRecovery` and `TestNativeExactBufferedShard` | `635c245` |
| 5 | Separate flushed parts or equal timestamps could block confirmed deletion-marker imports | `TestReferenceDeletionMarkerParts` with [ambiguity checks](deletion-markers.md) | `47bdabe` |
| 4 | An older restore could be removed by default retention before startup | `TestRestoreGuardMidnightAndRetry`, `TestSyslogStartupBarrier` and [CLI recovery](../cmd/ovbackup/smoke.py) | `c7a6674` |
| 2 | Non-finite text changed average and standard deviation thresholds | `TestNonfiniteOracle` with [96 comparisons](../tests/query/nonfinite_test.go) | [Numeric reductions](query/aggregates.md#compatibility-and-limits) |
| 4 | One file slot could lose the middle file after a late line completed | `TestRotationYieldUnreadSlot` | `a7951fb` |
| 4 | Interleaved CRI fragments and multiline logs could make no progress under continuous writes | `TestMultilineBusyCRIWindow` and `TestMultilineBusyCRIRetryRestart` | `a7951fb` |
| 4 | An exact rule overlapping a wildcard could reread a renamed file | `TestRotationOverlappingRules` | `a7951fb` |
| 4 | After a quiet week an active file could lose its restart checkpoint | `TestRotationIdleLiveCheckpoint` | `a7951fb` |
| 4 | Three rotations could restart in a different order | `TestRotationDiscoveryOrder` for checkpoints that record order | `a7951fb` |
| 2 | A computed ratio of one could fail an alert threshold spelled `1.0` | `TestComputedEqualityOracle` | `a7f5b53` |
| 2 | A ten-second selection inside a forty-second window could divide by forty | `TestRelease/stats_query/extra-clock-restricted` | `a7f5b53` |
| 2 | Additional relative filters could follow the historical evaluation clock | `TestAdditionalFilterClock` and `TestCountsFallback` | `a7f5b53` |
| 2 | Projected example labels could change identity when keys were sorted | `TestProjectedLabels` and `TestProjectedLabelsOracle` | `b886df5` |
| 2 | Extra conditions combining more than one filter could give different results across routes | `TestAdditionalFilterPipes` | `cca9323` |
| 4 | Interrupted cleanup could leave abandoned snapshot or expiry directories | `TestOrphanStartupRecovery` and `TestOrphanRecoveryGates` | `5dac72d` |
| 4 | Cancellation at publication or a missing journal could change deletion behavior | `TestPublicDeleteStopBarrier` and `TestDeleteMissingQueueKeepsMembership` | `b8bf6f0` |
| 4 | A waiting rotation could lose a file when every slot was occupied | `TestRotationWhileAllSlotsOccupied` and `TestRotationYieldEmptySlot` | `bd637cf` |
| 5 | Exact native writes could accept a dry run or lossy input | `TestNativeExactInput` and `TestNativeExactDebugPreflight` | `69ddefe` |
| 5 | A buffered storage node could make a migration look durable | `TestMigrationReadDurability`, `TestDurabilityReceiptEveryScan` and `TestClusterRecovery` | `919e282` |
| 2 | Mixed numbers, hidden fields and regrouping could change a chart total or ranking | `TestReductionStabilityOracle`, `TestMixedRankingOracle`, `TestNumericProjectionOracle` and `TestNumericGroupingOracle` | `c1e6d5a`, `1296114` |
| 4 | A first start could import unwanted historical file or pod data | `TestSkipExistingRotationAcrossRestart` and `TestSkipExistingPodRestart` | `6de86be` |
| 5 | Tenant remapping could leave saved queries pointed at the old account | `TestReplayMappedScope` | `eb879de` |
| 4 | One escaped JSON row could block earlier good records or stop the rest of the file | `TestFileWireOversizeKeepsPrefix`, `TestQuarantineLargeJSON` and `TestAgentQuarantineRecovery` | `d3b69bd`, `2735235` |
| 5 | A destination-only tenant could be missed during migration | `TestInventoryReference` and `TestInventoryInconsistentReads` | `9cce751` |
| 5 | The same field rewrite on both receivers could produce a false match | `TestReplayCollisionCLI`, `TestMirrorConflictRestart` and `TestReferenceLiveMirror` | `e079a8d`, `c048419` |
| 6 | An unfinished TLS handshake could consume the entire shutdown budget | `TestOperatorAPI/OpenVLogs/ListenerTLS` and `TestOTLPConnectionTimeout` | `afb1a4c` |
| 4 | Unpublished files could block a restart, rejected mirror settings could change the queue, and a later refusal hid earlier multiline splits | `TestQuarantineInterruptedDisable`, `TestQuarantineRejectedMirrorRestart` and `TestFileWireMultilineSplitBeforeRefusal` | `85c68a0` |

## Scope of the evidence

- [Ingestion](research/ingestion.md), [queries](research/query.md) and [operations](research/operations.md) describe the comparison target. Use the individual feature guides and reproducible tests to see which combinations were exercised.
- The six measured query differences concern sparse field counts, tenant enumeration, surrounding rows, stream-label hiding, projected sample times and nanosecond precision. A result can be more restrictive or more precise and still require an adjustment.
- Local confirmation and remote delivery are separate. A crash after queue acceptance but before saving a file checkpoint can repeat a record. A crash between changing a partition and recording completion can replay the frozen deletion. Use the procedures linked above.
- The software scope excludes a vendor support contract, commercial certifications and a managed hosting service.
