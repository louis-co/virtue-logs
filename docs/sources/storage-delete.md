# Bounded storage deletion through VictoriaLogs 1.57.0

A trusted VictoriaLogs select frontend can submit a single-tenant deletion to local Open VLogs storage. This opt-in adapter implements a narrow subset of the private v2 protocol observed with [VictoriaLogs v1.57.0](https://github.com/VictoriaMetrics/VictoriaLogs/releases/tag/v1.57.0). Recheck the wire format and results before changing versions.

## Set up the two roles

- **Open VLogs storage** needs both `-internaldelete.enable` and `-internaldelete.victoriaLogs`, local storage, and an authenticated administrator. Both flags default off. Keep the internal listener private and use verified TLS outside loopback. The storage node does not need public `-delete.enable`. The first flag also enables the native delete protocol, which has its own filter rules. The v2 restrictions apply only to VictoriaLogs requests.
- **VictoriaLogs frontend** needs `-delete.enable`, the private `-storageNode` address and a dedicated administrator credential, for example via `-storageNode.bearerTokenFile`. Follow the [authenticated storage setup](storage-read.md#connect-a-select-frontend) for private networking, TLS and a separate read path for verification. Keep partial responses disabled for verification queries. Disable automatic retries on the entire delete path.
- **Protect the frontend separately.** Its storage credential grants access across tenants. Restrict the [public delete API](https://docs.victoriametrics.com/victorialogs/#how-to-delete-logs) to trusted administrators. Validate caller permissions, both tenant headers and a single unambiguous form field before forwarding. The release parses and normalizes input. Storage cannot detect duplicate or discarded arguments from the original public request. Never rely on public URL parameters or extra headers to narrow a delete.

## Scope a request

For a disposable fixture, use `POST /delete/run_task` with exactly one `AccountID: 258` and one `ProjectID: 7` header and a single form-encoded `filter` value such as

```text
_time:[2026-12-25T00:00:00.123456789Z,2026-12-25T00:00:00.123456791Z) AND job_id:=red
```

The frontend removes the explicit `AND` on the wire. This example matches exactly two timestamps, at nanoseconds 123456789 and 123456790 of the specified second. Every matching occurrence qualifies, including duplicates. A missing field, `Red`, `redder`, and `red` in another field do not match.

Before submitting, review the exact filter and counts as a read for the same tenant on **every** participating node. Confirm backups and stop writes that might repopulate the interval. Afterwards verify the survivors and counts independently. In a mixed cluster other storage implementations enforce their own rules and may accept work asynchronously. A task ID cannot establish completion on all nodes. A failure on one node cannot undo changes elsewhere.

## Private request contract

The release sends `POST /internal/rpc/delete/run_task` with a known body length of at most 4 KiB, one administrator authorization header and a Go multipart form. The handler accepts only the five ordinary text parts below, each exactly once, in any order.

| Part | Required value |
| --- | --- |
| `version` | `v2` |
| `task_id` | Canonical decimal Unix nanoseconds within five minutes of the storage clock |
| `timestamp` | Identical to `task_id` |
| `tenant_ids` | Canonical singleton JSON such as `[{"account_id":258,"project_id":7}]`. Both IDs must be positive unsigned 32-bit integers. Zero cannot be distinguished from an omitted public header. |
| `filter` | Exactly `_time:[START,END) FIELD:=VALUE` with one ASCII space between terms |

Both bounds use UTC RFC 3339 seconds with an uppercase `Z` and optional one to nine fractional digits. Require positive Unix nanoseconds, start inclusive and end exclusive, with a duration from one nanosecond through one hour. The field matches `[A-Za-z][A-Za-z0-9_]{0,63}` and the value matches `[A-Za-z0-9_]{1,128}`. The frontend quotes some reserved words such as `and` or `or`, even when the public request contains no quotes. The adapter refuses quoted names and values. The handler compares the row timestamp and exact case-sensitive field value directly. It never evaluates general LogsQL, expands selectors or resolves relative times.

The wire parser rejects URL parameters, alternate tenant headers, unknown headers, repeated headers, encoded or chunked bodies, trailers, files, extra parts, preambles and epilogues. In addition to authorization and the multipart type, only `Content-Length`, `User-Agent` and `Accept-Encoding` are allowed in the Go request headers. Use a direct connection. Enabling PROXY protocol on any listener prevents startup in this mode. A proxy adding forwarding or tracing headers can cause rejection. The native protocol still uses its own media type, version and hop checks on this path.

## Completion, retries and physical limits

The adapter admits one request at a time under the shared RPC concurrency limit. It checks the storage free-space threshold and applies a 15-second context deadline. Success is an empty HTTP 200 after the local store finishes. There is no adapter task queue, active-task list, stop endpoint or automatic retry. Failure responses omit credentials, filters and storage details.

Before changing any rows, the database syncs the largest accepted ID to `delete-task.id` in its data directory. Equal or older IDs are refused across all tenants and frontends, including after a restart with the same directory. An unreadable or corrupt checkpoint blocks these requests. Keep clocks synchronized and serialize submissions. Even an empty match or interrupted rewrite can consume an ID. This checkpoint records admission only. Partition backups do not carry it, and a new public submission can generate a fresh ID. After a timeout, lost response, restore or partial failure, inspect storage before deciding what remains. Never remove the checkpoint to retry a task.

The one-hour limit bounds matching event times. Rows, rewritten bytes and temporary space can still be large. Only attached UTC days overlapping the interval are flushed. A part is eligible for rewriting only if it has a block for the chosen tenant whose timestamp range overlaps the interval. Rewrites can copy unrelated rows. Allow temporary space for replacements. Lock waits and disk operations can exceed the context deadline. Each partition publishes separately, so cancellation or failure can leave completed changes in place. Detached data, snapshots, backups, concurrent arrivals and other copies require separate review.

## Repeat the checks

```sh
OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod \
  GOMAXPROCS=2 go test -race ./internal/cluster ./internal/app ./internal/store ./cmd/open-vlogs \
    -run '^Test(VictoriaDelete|BoundedDelete)' -count=3 -v
```

The [reference test](../../internal/cluster/victoria_delete_reference_test.go) runs the released frontend against ephemeral loopback storage with a synthetic bearer token. It checks pending and flushed rows, verified TLS, rejection of a missing project, exact nanosecond boundaries, duplicates, near matches, three tenants and survival after reopening. The release used HTTP/1.1 in both cases. Without the executable the reference test skips. The [adapter tests](../../internal/cluster/victoria_delete_test.go) also cover Go HTTP/2, native routing, malformed requests, low space, cancellation, concurrency and replay. The [full router test](../../cmd/open-vlogs/victoria_delete_test.go) checks scoped reader denial and the actual survivors after an administrator submits the same task. The [database tests](../../internal/store/delete_task_test.go) check rejection after reopening, a corrupt checkpoint, late arrivals and a two-nanosecond range crossing UTC midnight.
