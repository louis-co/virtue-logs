# Snapshot backups and recovery

`ovbackup` creates a portable, checksummed tar archive from one Open VLogs storage node. It can ask a running node to seal its active UTC days or read existing immutable snapshots with the server offline. Restore always builds a **fresh storage root**. The original server, source snapshots and archive stay in place.

A snapshot includes all tenants in each selected day. It preserves event multiplicity, timestamps, fields and stream data. Keep credentials, access rules, configuration, alert state, collector queues and any detached days on their own recovery plans. This format uses Open VLogs storage parts. For transferring records from another product use the [migration guide](migration.md).

## Try an isolated recovery drill

Run from the repository root on Linux or macOS with Go and Python 3 installed.

```sh
mkdir -p bin
go build -o bin/ ./cmd/open-vlogs ./cmd/ovbackup
python3 cmd/ovbackup/smoke.py
```

The drill runs both binaries in temporary directories on ephemeral loopback ports. It generates credentials in memory, ingests 18 events across two projects and three days, snapshots the live node, then writes one more event. It compares the original and recovered row multisets, exact nanosecond timestamps, stream IDs, duplicate counts, filters, empty tenants and `stats count()`. It restarts the recovered server, restores a single older day separately, and checks that the extra event stayed outside the archive. It checks that default retention, undersized byte and percentage caps, and a failed listener bind leave the restore protected. It also tries an incorrect digest and an occupied destination. Set `OV_BINARY` and `OV_BACKUP_BINARY` to exercise alternate local builds.

## Create an archive

The following examples assume a synthetic server on loopback using `./data` and data less than 45 days old. Run `ovbackup` where the server's absolute snapshot paths resolve to the same files. Put archives on a private volume with enough free space. The temporary directory here is only for the exercise.

```sh
umask 077
work=$(mktemp -d)
archive="$work/events.tar"
base=http://127.0.0.1:9428
storage="$PWD/data"

bin/ovbackup create -server "$base" -storageDataPath "$storage" \
  -archive "$archive" -dry-run

bin/ovbackup create -server "$base" -storageDataPath "$storage" \
  -archive "$archive" -maxBytes=20GiB -json > "$work/report.json"

digest=$(python3 -c 'import json, sys
print(json.load(sys.stdin)["archive_sha256"])' \
  < "$work/report.json")
bin/ovbackup list -archive "$archive"
bin/ovbackup verify -archive "$archive" -sha256 "$digest"
```

The live dry run posts to `/internal/partition/list`. It reports matching days without creating snapshots. Row counts and sizes are unknown until the node seals the days, so those fields are absent from its JSON. The real command posts to `/internal/partition/snapshot/create`. The node locks writes while flushing pending events and hard-linking the immutable parts. Copying and verification run after the node releases that lock. Plan for the extra space that pinned parts can consume after compaction or deletion.

The archive only reads returned paths under the specified storage root's `snapshots/YYYYMMDD/` directory. Requests allow loopback HTTP or HTTPS with an optional path prefix, bypass proxy settings and refuse redirects. The request timeout defaults to `2m`. A timeout can leave completed snapshots on the node. Inspect the [snapshot list](operations.md#snapshots-and-recovery) before retrying.

Use the following flags on `create -server` when the local listener requires authentication. Pass only environment variable **names** on the command line. Supply their values through the deployment's secret manager.

| Access method | Additional flags |
| --- | --- |
| Administrator bearer token | `-httpAuth.bearerTokenEnv=OV_BACKUP_TOKEN` |
| Administrator Basic credentials | `-httpAuth.usernameEnv=OPEN_VLOGS_USER -httpAuth.passwordEnv=OPEN_VLOGS_PASSWORD` |
| Private HTTPS authority | `-tlsCAFile=/path/to/server-ca.pem` |
| Mutual TLS | `-tlsClientCertEnv=OV_BACKUP_CLIENT_CERT -tlsClientKeyEnv=OV_BACKUP_CLIENT_KEY` with PEM values |

An endpoint key configured for `/internal/partition` takes precedence over administrator credentials. For that setup, use the existing authorized administration tool to create the snapshots and pass their paths to the offline mode. `ovbackup` refuses URLs containing credentials or query parameters.

### Use existing snapshots

Choose one complete directory per UTC day. The following shell variables stand for paths returned by the node's snapshot list. Both paths must end in `YYYYMMDD/YYYYMMDDhhmmss-ID`.

```sh
bin/ovbackup create -archive "$work/offline.tar" \
  -snapshot "$SNAPSHOT_A" -snapshot "$SNAPSHOT_B" -dry-run
bin/ovbackup create -archive "$work/offline.tar" \
  -snapshot "$SNAPSHOT_A" -snapshot "$SNAPSHOT_B"
```

This mode makes no HTTP requests. The dry run reads and verifies all selected source parts and estimates archive size. Keep the snapshot directories unchanged until creation completes. The command reads each source twice and checks its size and checksum during the copy. It never deletes snapshots. Server cleanup expires them after `-snapshotsMaxAge`, which defaults to three days.

## Check tenant counts

`verify`, `restore -dry-run` and `restore` show tenant counts under each selected UTC day and under the combined `Selected` line. Use the combined counts to compare with a snapshot baseline. For a single day, use the same `-partitionPrefix=YYYYMMDD` for verification and restore. The prefix limits the reported counts and the days restored. The archive digest still covers the whole file.

With `-json`, the top-level `tenants` array covers the selection and each `partitions[].tenants` array covers one day. For example, a day with two rows for account 7, project 4 and one row for project 10 has this array.

```json
[{"tenant":"7:4","rows":2},{"tenant":"7:10","rows":1}]
```

Entries sort numerically by account, then project. Each verified storage block contributes its decoded row count to its own tenant, including every copy of repeated events. Only tenants with rows appear. A verified day with no rows has `[]`. Tenant entries contain only IDs and counts. Keep these reports private.

The same checks work on existing version 1 archives. Counts come from the parts, so the archive format is unchanged and `list` and `create` omit these arrays. If the selection exceeds 100,000 distinct tenant/day pairs, the command warns and omits **all** tenant arrays. Verification, restore and aggregate counts still work. A missing array means the breakdown is unavailable. Try a narrower prefix when possible.

## Restore to a new root

Copy the archive back to a local regular file. Retrieve the **trusted archive digest** from the original backup report kept separately. A digest computed from a newly downloaded file cannot establish that it is the intended backup.

```sh
fresh="$work/recovered"
bin/ovbackup restore -archive "$archive" -sha256 "$digest" \
  -storageDataPath "$fresh" -retentionPeriod=45d -maxBytes=20GiB -dry-run
bin/ovbackup restore -archive "$archive" -sha256 "$digest" \
  -storageDataPath "$fresh" -retentionPeriod=45d -maxBytes=20GiB

bin/open-vlogs -storageDataPath "$fresh" -retentionPeriod=45d \
  -httpListenAddr=127.0.0.1:0 -demo.disable
```

### First startup after restore

**Set retention on the server itself.** The `ovbackup -retentionPeriod` value only controls warnings. Both tools default to seven days and treat bare numbers and `M` as [31-day months](retention-period.md). Choose a period covering the oldest selected day and the entire drill. Keep data older than the maximum server retention of 36,525 days offline.

Every restore publishes an empty `.ov-restore-pending` file with the new root. Leave it in place. Before enabling cleanup, `open-vlogs` checks the current UTC cutoff and active partition sizes. For example, starting an 11-day-old restore with the seven-day default fails. Increase `-retentionPeriod` and retry against the same root. If a disk cap would evict a day, increase or disable `-retention.maxDiskSpaceUsageBytes` or `-retention.maxDiskUsagePercent`. These caps count active parts and WALs, preserve the newest two days and use total filesystem capacity for percentages. An unknown capacity prevents verifying a percentage cap.

The server rechecks the limits once all listeners bind. A rejected policy or failed bind leaves the marker for the next attempt. After a successful check the server removes the marker and enables normal retention, including on later restarts. **Keep the chosen settings in your service configuration.** Time passing or new writes can then cause eviction. Use matching, updated binaries for the drill. Older servers ignore the marker and roots restored by older tools lack it.

Use the private address printed by the recovered server. Reapply authentication and tenant rules before permitting other clients to connect. Compare per-tenant counts and filtered results with a baseline taken at the snapshot boundary, including the oldest timestamp, the latest timestamp, repeated identical events and empty tenants. For an exact baseline, pause senders and drain outstanding queues first. Leave the original data untouched until recovery checks and cutover are complete.

## Crash during snapshot creation or expiry

On startup, the storage node examines temporary directories while holding its exclusive lock. It skips this cleanup on the protected first open of a restored root. A partial `.snapshot-*` directory can be reclaimed when all its entries match the hard links expected from the active day. A retired `.expired-*` day must pass separate file, manifest, part index and write-ahead log checks. A recovery marker lets the node resume an interrupted cleanup. Published snapshots use their own expiry setting.

If the layout is ambiguous or the active source for a temporary snapshot is missing, the node preserves the files. Look for `orphan recovery` in storage status. Before manually retiring any leftovers, check the original day and verify a separate backup. The [startup tests](../internal/store/orphan_test.go) use interrupted directory layouts and recheck that finalized snapshots still restore.

## Move historical days between hot and cold storage

1. Select a closed UTC day with `-partitionPrefix=YYYYMMDD`. Account for late-arriving events. A later snapshot of the same day is another full copy of that day.
2. Create and verify the archive. Record the node identity, day, digest, counts and creation time in an independently protected inventory. Restrict access to the entire archive because it includes every tenant in that day.
3. Use your chosen storage client to copy the archive to a private, encrypted location. Download a copy into a fresh local path, verify it against the trusted digest and perform a recovery drill before changing hot retention. The utility performs no cloud operations.
4. For a historical query, restore to an isolated node with sufficient retention. You can select a day from a larger archive. Avoid querying the same events from two overlapping nodes in one fan-out, which can duplicate counts.

For [split-role clusters](cluster.md), create a separate archive per storage node. Coordinate the write pause across all nodes if a common cutoff matters. Restore each archive to its own fresh root and preserve the original shard and replica layout. There is no cluster-wide atomic snapshot. Hard-linked snapshots and independent archives can retain deleted records, so apply the relevant deletion and expiration policy to all copies.

## Validation and limits

- `-partitionPrefix` accepts a UTC year, month or day in `YYYY`, `YYYYMM` or `YYYYMMDD` form. An empty selection fails. `-maxBytes` caps the sum of the selected files’ sizes on disk, excluding tar headers and staging filesystem overhead. The storage parts themselves retain their column compression.
- `list` checks structure, the archive inventory and each storage manifest without reading the bulk part contents. Its `payload_verified` is false. `verify`, `restore` and `restore -dry-run` check file checksums and decode storage blocks. Their recovery inventory covers only the selected days. `-sha256` also compares the complete archive against the trusted digest. An internal checksum alone cannot authenticate an archive.
- Archive version 1 is an unencrypted GNU tar. `OPEN-VLOGS.json` describes each day, source snapshot, file size, per-file SHA-256 and row count. `OPEN-VLOGS.sha256` covers that inventory. Data follows under `partitions/YYYYMMDD/` in storage manifest order. The reader expects the original byte layout, canonical headers, regular files, zero padding and the exact end markers. Keep the file intact without extracting and repacking. Limits are 32 MiB for archive metadata, 8 MiB per day manifest, 36,526 days and 200,000 payload files.
- Inputs and destination parents must be accessible through real directories. Parent traversal, symbolic links, malformed names, unsupported versions, missing or extra files and duplicate entries fail validation. Use private, trusted parent directories on local filesystems with exclusive rename and directory sync support. Linux and macOS builds use their native no-replace operations.
- Destination parents must exist. Archive and restore destinations must be entirely unused, even for a dry run. Files are created with mode `0600` and directories with `0700`, subject to the process umask. The process writes a private sibling, flushes it and publishes it with one exclusive rename. An existing file, directory or link is never overwritten.
- An interrupted operation normally removes its staging path. A crash can leave a hidden `.ovbackup-*` file or `.ovrestore-*` directory. Inspect its owner and confirm the process stopped before cleaning up. If publication succeeded but the final parent sync failed, the command reports that state explicitly. Inspect and verify the visible target before taking further action.
