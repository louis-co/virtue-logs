# Storage retention

## Size limits for active partitions

Choose at most one size limit per local store.

| Flag | Budget |
| --- | --- |
| `-retention.maxDiskUsagePercent=10` | 10% of the total capacity of the filesystem containing `-storageDataPath` |
| `-retention.maxDiskSpaceUsageBytes=100GiB` | A fixed 100 GiB |

On a 1 TiB volume, a 10% limit gives the database about 102.4 GiB. A 20 GiB store stays within budget even if unrelated files occupy 900 GiB. The [VictoriaLogs disk retention guide](https://docs.victoriametrics.com/victorialogs/#percentage-based-disk-space-limit) describes overall filesystem usage. Open VLogs follows the behavior observed in VictoriaLogs v1.57.0 and counts the database's active partitions.

Open VLogs checks retention at server startup and periodically. Time retention applies first. For the size check, the store adds up immutable parts and write-ahead logs from newest day to oldest. It removes the oldest whole UTC days until the total fits, always keeping the newest two active days under size pressure. Time retention can still expire those days. Usage can exceed the budget between checks or when the newest two days alone exceed it.

Leave room for merges, backups and other files. Snapshots can keep disk blocks in use after a partition is removed. The independent `-storage.minFreeDiskSpaceBytes` guard checks actual available space. Below that threshold (10,000,000 bytes by default), writes stop and existing records remain readable. In the low-space test, both Open VLogs and VictoriaLogs v1.57.0 rejected JSON line inserts with HTTP 503. The older v1.56.0 release returned HTTP 429.

## Snapshot cleanup

Omitting `-snapshotsMaxAge` keeps the three-day default. Set `-snapshotsMaxAge=0` to disable automatic expiration, including on restart. Plan separate cleanup for snapshots you keep indefinitely.

Use `POST /internal/partition/snapshot/delete_stale` for [manual cleanup](https://docs.victoriametrics.com/victorialogs/#how-to-remove-snapshots). Omitting `max_age` uses the server setting. A zero age returns HTTP 200 with `[]` and leaves snapshots untouched. A positive override such as `?max_age=1d` removes snapshots older than one day even when automatic expiry is disabled. The response lists the paths removed by that call.

Embedded callers using `store.Options{}` retain the three-day default. To disable expiry, set `SnapshotsMaxAgeSet: true` with `SnapshotsMaxAge: 0`. Existing positive durations work with or without the boolean.

## Reproduce the checks

The store tests simulate filesystem capacity and free space independently. The operator test runs temporary loopback servers, writes four synthetic days, and ages a test snapshot while each server is stopped. For a comparison with the release, point `OPEN_VLOGS_TEST_REFERENCE_BINARY` at a trusted local VictoriaLogs v1.57.0 executable.

```sh
go test -count=1 -run 'Test(DiskLimit|SnapshotAge|RetentionAndDiskPressure)' ./internal/store
go test -count=1 -v -run '^TestOperatorAPI$/./^RetentionLimits$' ./tests/operations
```
