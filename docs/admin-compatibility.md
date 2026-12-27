# Administrative API compatibility

The [operator tests](../tests/operations) run the same documented workflows on a freshly built Open VLogs and, when supplied, a released [VictoriaLogs v1.56.0](https://github.com/VictoriaMetrics/VictoriaLogs/releases/tag/v1.56.0) or [v1.57.0](https://github.com/VictoriaMetrics/VictoriaLogs/releases/tag/v1.57.0) executable. The results below were observed on December 25, 2026 with synthetic data. The [current operator guide](https://docs.victoriametrics.com/victorialogs/) can describe newer releases.

## Reproduce locally

Run these commands from the repository root with the Go dependencies already cached. The first command runs only Open VLogs when the reference variable is unset. The second enables the side-by-side comparison. The third additionally instruments the Open VLogs server for race detection.

```sh
go test -count=1 -v ./tests/operations

export OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod
go test -race -count=1 -v ./tests/operations
GOFLAGS=-race go test -count=1 -v ./tests/operations
```

The harness accepts a local executable and never downloads a reference binary. It checks the version and skips the reference comparison if the path is unset or the version differs. Look for both `TestOperatorAPI/OpenVLogs` and `TestOperatorAPI/VictoriaLogs` in the output. Short mode skips the process tests.

Each child uses a private temporary directory, UTC, a loopback listener and no credentials. The harness confirms the storage path via `/flags` before inserting anything. Requests use no ambient HTTP proxy and follow no redirects. Snapshot and deletion calls affect only the temporary databases. The harness never connects to an operator-supplied server. Profiling bodies and captured process output remain in test memory.

## Health and inspection

| Request | Results and client guidance |
|---|---|
| `GET /health`, `GET /-/ready` | Both returned 200. Readiness text differs. Use the HTTP status for probes. Open VLogs also exposes `/ready`. |
| `GET /ping`, `GET /insert/ready` | Both returned 204 with an empty ping body and 200 with `{"status":"ok"}` for ingestion readiness. |
| `GET /select/buildinfo` | VictoriaLogs reports its own version. Open VLogs advertises [query API compatibility](query/compatibility.md) `v1.57.0` and identifies its product and build revision. Use `-version` for the actual executable version. |
| `GET /flags` | Both exposed the active storage path, `-retentionPeriod=7d`, `-snapshotsMaxAge=2h` and opt-in deletion. Expect a text representation of active settings. |
| `GET /metrics` | Both exposed rows, parts, merge activity, read-only status, snapshot count and admission counters. Labels and storage classes differ. Compare the logical totals described in [metrics](metrics.md). |
| `GET /debug/pprof/heap`, `GET /debug/pprof/profile?seconds=1` | Both returned compressed Go profile data. The Open VLogs process was explicitly started with `-pprof`. |
| `POST /select/tenant_ids` | The same half-open UTC range without tenant headers returned numeric account/project pairs for `7:9` and `7:10`. See [tenant discovery](https://docs.victoriametrics.com/victorialogs/querying/#querying-tenant-ids). |

Keep [system endpoints](https://docs.victoriametrics.com/victorialogs/security-and-lb/#system-endpoints) private. Profiles, process flags, stream labels and task filters can reveal operational information. The tests use isolated processes. A production deployment still needs [administrator access controls](operations.md#authentication-and-isolation).

## Partitions, snapshots and restart

1. The suite ingested 74 synthetic events over four UTC dates and two tenants. After each `POST /internal/force_flush` it checked messages, precise timestamps, stream labels and fields. Newly written data was visible. [Forced flush](https://docs.victoriametrics.com/victorialogs/#forced-flush) tests visibility. These checks establish no crash-loss window.
2. `POST /internal/force_merge?partition_prefix=YYYYMMDD` scheduled a [background merge](https://docs.victoriametrics.com/victorialogs/#forced-merge). The suite waited for the merge counter to increase, active merges to return to zero and the storage part count to fall. All rows remained intact. Separate storage engines produce different part counts.
3. `POST /internal/partition/list` returned active UTC days. `POST /internal/partition/detach?name=YYYYMMDD` hid one day from both tenants. `POST /internal/partition/attach?name=YYYYMMDD` restored it. A second detached day whose files stayed in place reopened on clean restart. These are the documented [partition operations](https://docs.victoriametrics.com/victorialogs/#partitions-lifecycle).
4. Under `/internal/partition/snapshot/`, the suite used `POST create` with day, month, year and omitted `partition_prefix`, then checked `POST list` and the `vl_snapshots` gauge. The run created 13 snapshots because all four dates fell in the same month. The expected number adapts at calendar boundaries.
5. After two more inserts, a copy of the first day's snapshot opened in another fresh process of the same engine. The restore recovered exactly 20 events across both original tenants. The two later inserts were absent. The binaries use independent storage formats and different snapshot directories. Treat returned paths as opaque. For cross-engine data transfer, use [migration](migration.md).
6. `POST delete?path=...` returned HTTP 204. `POST delete_stale` returned a JSON array of removed paths, including `[]` when nothing expired. Omitting `max_age` uses `-snapshotsMaxAge`. With a zero effective age, both servers keep every snapshot and return HTTP 200 with the literal `[]` as `text/plain`. Supplying `max_age=1d` kept new snapshots and `max_age=1s` removed the remaining 12 after the age threshold. [Snapshot cleanup](https://docs.victoriametrics.com/victorialogs/#how-to-remove-snapshots) runs independently of log retention. Use a long enough limit for real backups.

## Logging and admission limits

`POST /internal/log_new_streams?seconds=2` logged one new stream when two records shared the same labels. A distinct stream arriving after the window generated no diagnostic. The test also checked `-logNewStreams` on a separate process. **The v1.56.0 diagnostic included the synthetic event text.** Open VLogs emitted tenant and stream metadata. Stream labels themselves can contain sensitive data. See [logging new streams](https://docs.victoriametrics.com/victorialogs/#logging-new-streams).

The [retention and backfill tests](../tests/operations/admission_test.go) submitted seven events with `-retentionPeriod=2d` and `-futureRetention=1d`. Each summary reports actual searchable events and the corresponding counters. An HTTP success or the parser's received-row count alone cannot confirm durable acceptance.

| Age relative to the test clock | VictoriaLogs v1.56.0 | Open VLogs |
|---|---|---|
| 4 days old and 48 h 05 min old | Both rejected | Both rejected |
| 47 h 55 min old, current and 23 h 55 min ahead | All three accepted | All three accepted |
| 24 h 05 min ahead | Accepted in these runs | Rejected |
| 3 days ahead | Rejected | Rejected |
| Old and future reasons on `vl_rows_dropped_total` | `too_small_timestamp`, `too_big_timestamp` | `too_small_timestamp`, `too_big_timestamp` ([updated counters](ingestion-metrics.md)) |

The [documented future limit](https://docs.victoriametrics.com/victorialogs/#backfilling) is relative to the current time. The reference observation five minutes beyond the limit is specific to the tested batch and clock. The suite logs that candidate independently and requires Open VLogs to enforce its configured time bound. It makes no assumption that another release or UTC rollover will reproduce the exception. Both engines accepted a 55-minute-old record and rejected one aged 65 minutes with `-maxBackfillAge=1h`. Reducing [time retention](https://docs.victoriametrics.com/victorialogs/#retention) from seven days to one on restart removed the four-day-old partition while retaining the current row.

## Asynchronous deletion

The [deletion APIs](https://docs.victoriametrics.com/victorialogs/#how-to-delete-logs) were enabled only on disposable servers with `-delete.enable`. The harness first queried each filter and passed explicit `AccountID` and `ProjectID` headers to select tenant `7:9`. The same events in `7:10` had to remain unchanged through completion and restart.

* `POST /delete/run_task?filter=...` returned a JSON `task_id`. Keep IDs as strings. Both servers now return the submission time in decimal Unix nanoseconds. Both servers exposed the ID, `tenant_ids`, `filter` and `start_time` through `GET /delete/active_tasks` while work was running. Open VLogs scopes listing and cancellation to the requested tenant. Always set both headers.
* `POST /delete/stop_task?task_id=...` returned `{"status":"ok"}` for a running task. A task may finish between inspection and cancellation. The test allows that race only if the task is no longer active. Cancellation does not restore partitions already rewritten. The harness verifies the surviving subset after restart.
* The second filter matched 13 events. Both engines returned zero matches after completion and again after a clean restart. With the first event of each day's billing stream among the deleted records, the unfiltered VictoriaLogs export retained four metadata-only records containing `_time`, `_stream` and `_stream_id`. Open VLogs retained none. A separate single-event deletion produced no markers on either engine. Validate the intended filter directly and account for possible markers when comparing raw row counts. See [deletion marker checks for migration](deletion-markers.md) for the supported v1.57.0 case.

The [queue tests](delete-queue.md#verification) also cover future-dated records, a paused worker, stop across restart and partial admission in an Open VLogs cluster. They do not establish secure erasure from media, expiry of independent backups, a guarantee about cancellation latency or wire compatibility between storage formats. See [operations](operations.md), [backup and restore](backup.md) and the [cluster recovery drill](cluster-recovery.md) for those operational boundaries.
