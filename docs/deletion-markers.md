# Migrate surviving events after a VictoriaLogs deletion

By default, [ovmigrate](migration.md) stops on any export row without a nonempty `_msg`. Use `-allow-deletion-markers` only for a **known, completed deletion on a trusted, unfiltered VictoriaLogs v1.57.0 source**. This mode recognizes a narrow subset of metadata-only rows. It counts them separately and copies only surviving events. It never issues a delete, recreates a deleted message or removes copies that already exist on the destination.

## Check the source first

The [administrative compatibility test](admin-compatibility.md#asynchronous-deletion) found that deleting the first row of a partially surviving stream can leave its timestamp and stream identity in `*`. The v1.57.0 release can retain several such rows for a single stream on the same UTC day when writes were flushed separately. They can survive a forced merge. A surviving event can have the same timestamp as a marker, down to the nanosecond. Here is one synthetic marker.

```json
{"_stream":"{app=\"billing\"}","_stream_id":"0000000700000009a42dc17bb6495ffde902472813bc785f","_time":"2026-06-01T12:00:00.12345678Z"}
```

**The export has no explicit deletion flag.** Confirm the server version, deletion history and full tenant visibility independently. Check that the original deletion filter now returns no matches. Wait for active tasks, buffered writes and late arrivals to settle. Keep both sides stable and use a fresh destination or one known to contain only surviving events.

VictoriaLogs does not attest to full visibility. A proxy or policy that consistently rewrites all responses can conceal data even from independent counts. Do not use this option with hidden fields, row filters, projections, ambiguous message-less inputs or an unknown source. A labeled stream can also be ambiguous. For example, native ingestion with `-defaultMsgValue=` and `ignore_fields=app` can retain a genuine event with only stream metadata. Even a matching message at the same timestamp cannot distinguish that event from a marker. If you cannot rule out genuine metadata-only rows or selective redactions, keep strict mode enabled. The tool checks the observed wire format and tenant headers. It does not authenticate the release version or infer that every missing message was deleted.

## Preview, copy and verify

Set the [endpoint and credential environment variables](migration.md#credentials-and-controls), then adjust the historical interval and tenant pair. Use a new checkpoint path.

```sh
go build -o /tmp/ovmigrate ./cmd/ovmigrate

compare_survivors() {
  /tmp/ovmigrate -allow-deletion-markers -json \
    -source-tenant 7:9 -destination-tenant 8:10 \
    -start 2026-06-01T00:00:00Z -end 2026-06-02T00:00:00Z \
    -window 1d -state "$HOME/survivors.json" "$@"
}

compare_survivors
```

Review `before.source.deletion_markers` and `deletion_markers_sha256` in each window. The summary reports `source_deletion_markers`. Zero counts and empty marker digests are omitted from JSON. Event totals, duplicate multiplicities, missing and excess counts and event digests exclude markers. The raw source count is `source_rows + source_deletion_markers`. Marker counts cannot tell you how many events were deleted.

```sh
compare_survivors -write
compare_survivors -verify
```

Require a complete, equal verification before switching readers. Strict mode rejects destination excesses, including previously copied events that have since been deleted from the source. [Reconciliation](recovery.md) with `-reconcile` deliberately preserves destination-only rows, so use it only if retaining all such rows is appropriate. The option is incompatible with `-require-source-scope`, live mirror checks, rebalancing, stream ID mapping and query replay.

## What the checks cover

1. For every source scan, ovmigrate independently queries `_msg:""` and `*`. The marker identities must match exactly. Every candidate must contain only a canonical UTC `_time` inside the window, a labeled `_stream` and a 48-character lowercase hexadecimal `_stream_id` with the source tenant prefix. Empty, null, duplicate or extra fields fail the scan. An unlabeled `{}` stream can also contain genuine metadata-only events when `-defaultMsgValue=""` is configured, so those candidates always fail.
2. Each marker needs its own surviving event in the same stream, UTC day and window. See the timestamp rules below. Each window supports up to 65,536 candidates, including repeated markers for the same stream. The digest covers each candidate in stream-day fingerprint and timestamp order, independently of export order. Existing single-marker fingerprints are unchanged.
3. Independent `* | stats count()` and `* | stats count(_msg)` queries must agree with the full export and surviving event counts respectively. In the release test, hiding `_msg` also made `count(_msg)` zero. This is why counts alone cannot establish deletion. The destination must confirm full tenant visibility and exact writes. Missing messages there always fail.
4. After validating an existing checkpoint, the writer records the source and destination fingerprints and any reconciliation plan before staging. Writes stage missing event occurrences in encrypted scratch space under the [recovery limits](recovery.md) before sending any event data. The source scan must still match the plan, including the marker fingerprint. The destination is rechecked before sending, then both sides are read back. A failure after a write leaves accepted data in place. There is no cross-server transaction.
5. After an interruption, wait for outstanding writes to settle and use `compare_survivors -write -resume` with the original options. The checkpoint binds the marker mode and verifies marker counts and fingerprints for interrupted and completed windows. If a marker changes or disappears, investigate the source before starting another job.

### How timestamps are checked

The export omits storage part identities. The following checks establish a separate visible survivor for each marker. Only the operator can confirm the deletion history.

- Group rows by exact source stream ID, canonical stream labels and UTC day within the window. A survivor before the first marker in that group fails the scan. Two markers in the same group at the same nanosecond also fail, even if both queries show them.
- For each marker, look for a nonempty message at or after its timestamp and **strictly before the next marker** in the group. For example, markers at offsets 0 and 10 ns with survivors at 1 and 11 ns pass when the labels match. Two survivors at 11 ns leave the first marker unconfirmed. A marker-only window fails. If a window cuts off a survivor, realign or widen it and preview again with a new checkpoint.
- When the group has multiple markers, every confirming event must show all stream labels with matching values. For a single marker with a later survivor, the original check requires at least one matching visible label.
- If an event shares the marker timestamp, exactly one event at that timestamp is allowed in the group and all its visible label fields must match the complete stream label set. A missing or shadowed label or a second event at that instant fails the scan, even with a later survivor. Duplicate events away from marker timestamps retain their multiplicity.

### Older checkpoints

A version 1 marker checkpoint may have lost the original plan if staging failed before the first batch. Resume refuses an unfinished version 1 marker checkpoint with no pending plan. Compare the original preview with a fresh read of both databases, confirm the source is still complete, then start with a separate state path. Completed history and existing pending plans remain verifiable. Marker checkpoints written now use version 2. Ordinary migration checkpoints keep their original format.

## Reproduce the release check

```sh
OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod \
  GOMAXPROCS=2 go test -race -count=1 -v -run DeletionMarker ./internal/migrate
```

The [release regression](../internal/migrate/markers_reference_test.go) uses isolated loopback servers, a temporary storage path and synthetic data. It skips without the local v1.57.0 executable. Four labeled streams contained 20 events. After deleting eight, `*` returned 16 rows, with four metadata-only markers and 12 surviving events including four duplicate occurrences. The test checks the destination independently, exercises a completed resume and fresh rerun, and rejects hidden messages and a marker-only interval.

A second fixture flushed two streams three times in one day. Six of 15 events were deleted. Six markers remained, including three with a surviving event at the same nanosecond. After adding a separate part outside the window and forcing a merge, the marker and survivor fingerprints were unchanged. The destination contained all nine survivors, including three duplicate occurrences. Resume wrote zero rows.

[Fault tests](../internal/migrate/markers_test.go) exercise malformed records, incomplete responses, count discrepancies, missing or shared survivors, ambiguous ties, marker changes during staging, the candidate limit and lost acknowledgements.
