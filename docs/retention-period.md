# Retention periods and restores

`open-vlogs` and `ovbackup` interpret a bare number or a number followed by
uppercase `M` as a fixed number of **31-day months**. This matches VictoriaLogs
v1.57.0. Use explicit days if you need a particular number of days.

| `-retentionPeriod` value | Window |
| --- | --- |
| Omitted | 7 days |
| `2`, `2M`, `62d` | 62 days |
| `0.5`, `0.5M` | 15 days and 12 hours |
| `1.5M` | 46 days and 12 hours |
| `60d` | 60 days |

Earlier Open VLogs builds used 30 days per month. Upgrading with `2M`
extends the window by two days. It cannot recover partitions already deleted.
Use `60d` to keep the earlier window.

## Before starting a restored server

Pass the same value to `ovbackup restore -dry-run`, the actual restore, and
the first server start. The backup tool only warns about the selected UTC
partitions. It leaves the server configuration unchanged. With a 61-day-old
partition, `60d` triggers a warning and `2M` does not. Allow extra time if
startup will be delayed.

The server checks event age at ingestion and expires whole UTC partitions
during cleanup. A partition older than the UTC date of the cutoff can be
removed on startup. Disk limits can also remove partitions, and
`-maxBackfillAge` can further restrict ingestion. See the
[restore procedure](backup.md) and [operating guide](operations.md).

## Accepted range and compatibility

Both commands require a period from 1 through 36,525 days inclusive. Explicit
`0`, `0M`, `0d`, `23h`, negative values and non-finite numbers fail. Use
uppercase `M` for a standalone month count. A trailing lowercase `m` is
rejected. Use positive durations such as `24h`, `1d12h`, `2w` or `1y`
(365 days) for other intervals.

The local v1.57.0 release rejected `1201M` but accepted `1200M` and
`36526d`. Both exceed the shared Open VLogs storage and backup limit.
Open VLogs also rejects ambiguous mixed month forms such as `1M2d`.
The release treats the embedded `M` as minutes. Write `33d` if you intend
one 31-day month plus two days. These rules apply only to `-retentionPeriod`.

## Reproduce the restart check

Set `OPEN_VLOGS_TEST_REFERENCE_BINARY` to a local VictoriaLogs v1.57.0
executable, then run from the repository root.

```sh
go test -count=1 ./internal/retention ./cmd/open-vlogs ./cmd/ovbackup
go test -count=1 -v ./tests/operations -run '^TestOperatorAPI$/.*/^RetentionMonths$'
```

The [process test](../tests/operations/months_test.go) seeds disposable
stores under a 70-day window, restarts with each shorter period, and queries
the surviving rows. It also submits events five minutes on either side of the
cutoff. Without the reference executable, only the Open VLogs side runs.
