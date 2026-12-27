# Log deletion and recovery

Enable `-delete.enable` on a single server or the public query frontend. In a cluster, also enable `-internaldelete.enable` on each receiving Open VLogs storage node and any intermediate routers. Keep those endpoints private. Limit access to administrators. Upgrade the storage nodes before enabling this API on a new frontend. A peer without the queue protocol cannot confirm a submission.

Use the same `AccountID` and `ProjectID` on every call. An omitted header selects zero for that component. Open VLogs limits listing and cancellation to that tenant. VictoriaLogs v1.57.0 exposes those operations across tenants to authorized deletion clients. An upstream gateway may impose its own restrictions.

## Before submitting

Preview the exact filter with `/select/logsql/query`. Review the records, scope, counts and backup retention. Include an absolute time range if you need the preview and job to select the same time window. Avoid secrets in filters. A pending job includes its filter text on disk and in the active list.

| Operation | Request | Result |
| --- | --- | --- |
| Submit | `POST /delete/run_task`, form parameter `filter` | HTTP 200 and a `task_id` string after each configured node has persisted the job |
| Inspect | `GET` or `POST /delete/active_tasks` | Array of pending, running and retrying jobs, each with `task_id`, `tenant_ids`, `filter` and `start_time` |
| Stop | `POST /delete/stop_task`, form parameter `task_id` | HTTP 200 and `{"status":"ok"}` after an executing attempt exits. Completed and repeated stops also succeed. Unmatched IDs are subject to the limit below. |

Submit one nonempty LogsQL filter of at most 16 KiB. Outer pipeline stages and query options are rejected. A membership filter can contain a subquery. Syntax is checked on submission. Each worker resolves the subqueries against its local data before its first rewrite. The results can differ between shards.

Keep the returned ID as a string. It represents the submission time in decimal Unix nanoseconds, which can exceed the exact range of JavaScript numbers. An event must match the filter in that tenant **and** have an original timestamp at or before submission. If a job starts at `T`, `*` includes `T` and excludes `T+1ns`. The filter `_time:1s` selects `[T−1s,T)`. Relative filter times stay at the original `T` through retries and restarts. A filter selecting only future events cannot delete them.

## Failures and restarts

Each store keeps up to 16 active jobs in a private `delete-queue.bin` journal alongside the data. It writes and syncs an updated journal before acknowledging. A worker processes one job at a time. An unsuccessful execution goes to the back of the queue with a five-second retry delay. A temporary read-only state pauses execution. A shutdown retains incomplete jobs. Restart with deletion enabled to resume. Starting with both deletion flags off leaves that queue dormant. A damaged journal prevents startup with deletion enabled. A missing journal alongside recognizable membership files also blocks startup. Preserve the directory and recover the matching journal and inputs together.

A membership filter such as `kind:=seed or not app:in(kind:=seed | fields app)` can remove the very rows that define its lookup. The worker saves the distinct results, including empty sets, in a private `delete-inputs-<id>.bin` file and syncs its journal entry before modifying a partition. The lookup budget is 64 MiB per job. Treat the files as sensitive log data. Retries reuse those values even if source records have disappeared. Durable completion or cancellation retires the file. Restart also clears recognized orphan files.

If a prepared job has missing, damaged or mismatched inputs it stays pending without changing more data. Check backups and the remaining records before stopping it. On upgrade, unfinished OVQ1 jobs using subqueries stay on hold because that format did not retain the original values. Stop them by ID and review any replacement filter against the remaining data. Plain filters resume normally. Older binaries cannot read OVQ2 journals.

A stop can reach a shard before its submission arrives. The shard records the tenant and ID so the delayed submission cannot revive the job. Each store can retain 512 such unmatched stops. When full, it returns HTTP 503 locally or 502 through a cluster frontend for new unmatched stops. You can still cancel an admitted job. Old stops expire as the store advances its completed-ID window.

A cluster frontend merges active lists by ID. If a node cannot confirm any operation, the frontend returns HTTP 502. **A failed submission can already be running on some nodes.** Keep the `X-Open-VLogs-Delete-Task-ID` response header. Restore connectivity, inspect the active list and verify the affected records on each node. To halt pending work, stop the original ID on all affected nodes. A stop leaves committed changes in place. A partition already being published can finish while the stop request waits. A successful reply confirms that the worker can no longer publish changes for that job. If the request times out, repeat the stop with the same ID. A newly submitted job has a new cutoff and can match more records.

The frontend never replays a completed shard to catch up a missing peer. For example, if both shards receive a backfilled event dated `T−1s` after the first shard finishes, the pending shard can delete its new event while the completed shard keeps its copy. Avoid concurrent backfills until you have verified the final result. If a worker finishes a rewrite but cannot record completion, it retries the journal write. While a journal error remains unresolved, the active list reports an error and shutdown reports a failure if the final sync fails. A crash in that interval can repeat the frozen job. Journal updates and partition rewrites are separate transactions.

Pending filters and recent IDs belong to the original data directory. The [backup tool](backup.md) archives data snapshots separately. Verify independent archives, downstream copies and detached partitions after a deletion. The [bounded VictoriaLogs storage adapter](sources/storage-delete.md) uses a different protocol and a separate replay checkpoint.

## Verification

`tests/operations/delete_queue_test.go` exercises two live servers separately for the cutoff comparison, restarts an Open VLogs node with a pending and a canceled job, and checks partial submission in a two-shard cluster. `internal/app/delete_inputs_test.go` interrupts a two-day rewrite, checks recovery across queue versions and rejects missing, damaged and wrong-tenant inputs. `internal/deletion/cluster_race_test.go` delays admission during a two-shard cancellation. `internal/app/delete_test.go` checks exact nanosecond boundaries on a resumed node and late backfill on a completed peer. Run from the repository root with `OPEN_VLOGS_TEST_REFERENCE_BINARY` set to a trusted local VictoriaLogs v1.57.0 executable.

```sh
go test -race ./internal/deletion ./internal/cluster ./internal/app ./internal/store ./internal/search
go test -count=3 ./tests/operations -run '^TestOperatorAPI$/.*/^DeleteQueue$'
```

See the [VictoriaLogs deletion guide](https://docs.victoriametrics.com/victorialogs/#how-to-delete-logs), the [v1.57.0 submission handler](https://github.com/VictoriaMetrics/VictoriaLogs/blob/v1.57.0/app/vlselect/main.go#L419-L476) and its [storage executor](https://github.com/VictoriaMetrics/VictoriaLogs/blob/v1.57.0/lib/logstorage/storage.go#L920-L965) for the corresponding upstream behavior.
