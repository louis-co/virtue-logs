# Run a server

See [node metrics](metrics.md) for Prometheus scrape and push settings, dashboard expressions, and how to interpret storage and query counters.

## Single node

```sh
go build -o bin/open-vlogs ./cmd/open-vlogs
bin/open-vlogs -httpListenAddr=127.0.0.1:9428 -storageDataPath=./data -retentionPeriod=7d
```

Open [the explorer](http://127.0.0.1:9428/select/vmui/). `-httpListenAddr=unix:/absolute/path` also works. Stop with SIGINT or SIGTERM. Use `-help` for the flags available in your build. `-insert.disable` and `-select.disable` remove the corresponding routes. Separate syslog and OTLP gRPC listeners are opt-in. See [listeners and proxies](listeners.md) for multiple addresses, PROXY headers, environment overrides, TLS ciphers, path prefixes, health checks and graceful shutdown.

Choose a fresh directory on a persistent local filesystem with advisory locks, atomic renames, directory sync and hard links. Each process takes an exclusive lock on its directory. Keep enough headroom for a part rewrite alongside the original. The server verifies checksums before use. Preserve the original directory and investigate I/O failures if a manifest or referenced part cannot be read.

Current readers accept `OVL1` through `OVL7` parts and mixed `OWL1`, `OWL2` and `OWL3` write logs. New immutable parts use [the OVL7 index and encodings](storage-io.md#part-format). Ordinary row transactions write `OWL2`. [Packed transactions](storage-io.md#write-log) use `OWL3` for more compact replay. Older servers cannot read formats introduced after their build. Take a [verified backup](backup.md) before upgrading and restore it to a fresh directory if a rollback is required. The [upgrade drill](benchmarks.md#upgrade-drill) covers a mixture of old and new parts. VictoriaLogs uses a separate storage format. Move those records via the [migration API client](migration.md).

| Control | Default or effect |
| --- | --- |
| `-retentionPeriod=7d` | Oldest accepted event age. Minimum one day. A bare number or an uppercase `M` means [31-day months](retention-period.md). Use explicit days for a fixed window. Entire UTC partitions expire after their last day is outside the window. |
| `-maxBackfillAge` | Optional stricter cut-off for newly submitted history. |
| `-futureRetention=2d` | Future timestamp allowance. |
| `-retention.maxDiskSpaceUsageBytes` | Evict whole days under capacity pressure. The most recent two active days are protected from capacity-based eviction. This is a soft cap. |
| `-retention.maxDiskUsagePercent` | Alternative [size limit for active partitions](storage-retention.md) based on total filesystem capacity. Unrelated files do not count toward it. |
| `-storage.minFreeDiskSpaceBytes` | Reject writes below this threshold. The default is 10,000,000 bytes. |
| `-storage.durability=sync` | Local storage syncs its write-ahead log before acknowledgment. `buffered` accepts writes into memory and risks losing acknowledged rows during a crash. |
| `-inmemoryDataFlushInterval=5s` | Interval for sealing recent rows into immutable columns. They are visible before sealing in both modes. |
| `-storage.hotBytes=16MiB` | Pending data threshold per UTC day for starting compression before the interval. |
| `-storage.compressedBufferBytes=16MiB` | Shared budget for compressed sections awaiting a disk checkpoint. Zero writes each section through to disk. |
| `-memory.allowedBytes` | A positive value sets the decoded column cache capacity and overrides the percentage. A separate query pool gets half this value. |
| `-memory.allowedPercent` | A positive percentage sets cache capacity and half that percentage sets the query pool. With both settings zero the cache gets the smaller of 64 MiB and one eighth of available RAM. The query pool defaults to 30% of detected RAM. Detection accounts for Linux cgroup limits and the Go memory limit. |
| `-blockcache.missesBeforeCaching` | By default admit a dictionary with up to 64 values and 16 KiB of encoded data on its first read and other columns on their second miss. Set this flag explicitly for a uniform threshold. Use 0 or 1 for first access or 2 for second access. |
| `-snapshotsMaxAge=3d` | [Snapshot cleanup age](storage-retention.md#snapshot-cleanup). Use `0` to disable automatic expiration. |

The server sets the Go garbage collector's heap growth target to 60% when `GOGC` is unset. This reduces peak memory during sustained ingestion at the cost of more frequent collections. Set `GOGC=100` to use the standard Go growth target or tune it for your workload. The target is a percentage of live heap and roots, independent of the column cache budget. Use `GOMEMLIMIT` for a soft Go runtime memory limit and allow space for mappings and other process memory.

The unit of persistence is a batch within one UTC day. A large upload can commit earlier batches before encountering malformed data or a failure. Retrying can duplicate events. HTTP response headers `X-Open-VLogs-Ingested` and `X-Open-VLogs-Skipped` report accepted and skipped rows. For local storage, rows outside the retention, backfill or future window count as skipped even on HTTP 200. Parser metrics still count normalized rows and storage metrics record time rejections. A cluster frontend cannot report time filtering by remote shards. Reconcile a bounded query against the original count for imports. The sampled workspace is temporary, read-only to HTTP clients and excluded from the real store's status.

In the default `sync` mode, concurrent writes to one UTC day can share a disk sync. Each transaction keeps its own sequence, tenant and checksum. No timer delays a lone request, and local commits are published only after a successful sync.

The [storage I/O guide](storage-io.md) explains read concurrency, memory mappings and background I/O hints. The cache budget is separate from the memory needed by the Go runtime, active queries, incoming batches, compressed indexes and operating system file cache. It does not cap total process memory. Entries use the identity of an immutable part and its column offset so an attached replacement cannot return stale values.

When a day's pending data reaches the hot threshold, one background worker compresses it into an immutable, queryable section. A second segment can fill while it runs. Further writes wait when the worker falls behind. Reads switch atomically from rows to compressed sections and then to a committed disk part. The worker can combine up to seven waiting sections per day with the next segment to share file and manifest syncs. The next segment goes straight to disk when its raw size exceeds 64 MiB or the shared budget cannot hold it. The budget accounts for compressed buffers and estimated index memory. Temporary encoding work, outstanding readers and hot rows can use additional RAM.

The flush interval, explicit flushes, snapshots and graceful shutdown drain compressed and hot rows. Sync mode keeps all pending sequences in the write log until the manifest is durable. This can increase the active log size and replay time. After publication, replay skips sealed sequences. A short already-sealed prefix may remain in the file during sustained writes. The server trims it when idle or replaces the file with a synced copy of the newer records.

### Buffered local ingestion

Use `-storage.durability=buffered` only on a standalone instance with a replayable input or when recent loss is acceptable. An HTTP success then means the rows reached memory. Both the original rows and compressed sections remain vulnerable until a successful disk checkpoint. Grouping sections can increase the number of rows lost in a crash. Set `-storage.compressedBufferBytes=0` for smaller, more frequent checkpoints. The periodic timer schedules work and does not bound the loss window. If storage or compression falls behind, the window can be longer. The existing synced log is still recovered on startup after a mode change. Re-enabling sync cannot recover buffered rows already lost to a crash.

The server warns at startup, returns `X-Open-VLogs-Durability: buffered` on local authenticated responses, exposes `open_vlogs_storage_buffered_writes 1` and marks the mode in Storage. Peer RPC inserts are disabled in this mode to avoid counting a volatile copy as a durable replica. Splunk indexer acknowledgments require sync. A frontend using `-storageNode` rejects a nondefault local setting.

## Authentication and isolation

The default server trusts callers on the bound listener. Tenant headers select data and do not authenticate anyone. Keep listeners private. Before allowing untrusted users to connect, enable an access policy and encrypted transport. Secure raw syslog listeners separately. The standalone policy does not configure an external proxy or network access controls.

- Set both `OPEN_VLOGS_USER` and `OPEN_VLOGS_PASSWORD` via your secret manager to require HTTP Basic authentication as an administrator. The equivalent flags are `-httpAuth.username=admin -httpAuth.password=env:NAME`, where `NAME` is supplied by the secret manager. Keep literal credentials out of shell history and process arguments. Remember that the browser caches Basic credentials.
- `-auth.file=policy.json` loads bearer identities. Set exactly one of `token_env` and `token_file` per identity. Relative file names resolve from the policy directory. Missing or duplicate tokens, invalid filters, duplicate JSON keys, nulls and unknown fields fail startup. Administrator identities cannot have tenant restrictions. Basic administrators and bearer identities can coexist.
- Use `Authorization: Splunk …` only on HEC routes and `DD-API-KEY` only on Datadog routes. Repeated Authorization values and competing credentials on a Datadog request fail authentication. OTLP gRPC accepts authorization metadata. Administrative and query clients can use bearer tokens. The UI uses same-origin credentials, such as Basic authentication or a trusted reverse proxy injecting a token. It does not store tokens.
- Tenant-scoped identities have their account and project forced by policy, regardless of incoming headers. Read filters intersect on the original row. Hidden fields are removed before user filters and discovery, including their copies in stream labels. A value repeated inside `_msg` remains visible unless the message is hidden too. Do not place secrets in logs.
- `/health`, `/ready`, `/-/ready` and `/ping` are unauthenticated health endpoints. Admin operations, flags, tenant enumeration and global storage statistics are restricted to administrators when a policy is active. Endpoint keys guard their configured paths independently.

This example uses only environment names. The writer's extra dimension is enforced even when input already has a different value. A read identity is restricted to those rows.

```json
[
  {"token_env":"LOG_WRITER","write":true,"tenant":{"account_id":7,"project_id":2},"extra_fields":{"team":"checkout"}},
  {"token_env":"LOG_READER","read":true,"tenant":{"account_id":7,"project_id":2},"filters":["team:=\"checkout\""],"hide":["private.*","authorization"]},
  {"token_env":"LOG_ADMIN","admin":true}
]
```

For public names with TCP port 443 routed to the application, see [automatic certificate issuance and renewal](acme.md). For an existing certificate, enable `-tls -tlsCertFile=server.crt -tlsKeyFile=server.key` for HTTP and OTLP gRPC. Add `-mtls -mtlsCAFile=client-ca.crt` to require verified clients. Set [TLS per address](listeners.md#tls-per-address) when different networks require different certificates or client authorities. The server reloads the certificate chain, key and configured client CA at each handshake. Use `-tlsMinVersion=TLS13` to require TLS 1.3, the default floor is TLS 1.2. Never commit private keys. Configure syslog TLS via its [transport flags](sources/system.md).

### Credentials at startup

The server reads `-httpAuth.password` and each endpoint key once, after applying flag precedence. Prefer `env:NAME`, `%{NAME}`, a mounted regular file such as `file:///run/secrets/log-reader` or a path relative to the working directory such as `file://./keys/reader`. A bare endpoint key value names an environment variable. A bare password is a literal for compatibility. Supply secrets through the environment or a mount to keep them out of process listings. `OPEN_VLOGS_PASSWORD` and resolved values are final data and are never expanded recursively.

A trusted operator can also configure an HTTPS credential endpoint with a system-trusted certificate. Plain HTTP is restricted to literal loopback IPs. The server makes a direct GET with a five-second timeout and no ambient credentials, proxy, redirects, URL user information, query or fragment. It requires a complete, uncompressed 200 response. The server accepts one nonblank line of up to 64 KiB, including an optional LF or CRLF, from a file or response. Failed reads stop startup. A file or endpoint returning a file or HTTP(S) locator in place of a secret also fails. For an intentionally URL-shaped password, use a direct environment value. Restart to reread these credentials. For online rotation use the bearer policy below.

Endpoint keys override general login only on the configured path. Pass exactly one `X-Auth-Key` header. The `authKey` URL parameter remains available for [existing clients](https://docs.victoriametrics.com/victorialogs/#common-flags), but URLs often enter access logs. The server rejects competing or repeated keys. The optional profiler omits `/debug/pprof/cmdline` because process arguments can contain credentials.

When upgrading from a build that treated a password reference as literal text, rotate the credential and verify both a successful login with the new value and rejection of the old value. The [server checks](../cmd/open-vlogs/credential_test.go) compare file-backed Basic login and endpoint keys with a released VictoriaLogs process.

### Rotate access without restarting

The [server](../cmd/open-vlogs/listeners.go) loads the entire policy at startup. Send SIGHUP to reload it and any configured rule files independently. Administrators can also use `POST /api/access/reload` to reload access alone. For a mounted secret, set `-auth.reloadInterval=10s` for periodic checks. The default is off and the minimum nonzero interval is one second. These controls require `-auth.file`.

1. Mount a trusted, read-only policy and token files. A file-backed entry can be `{"token_file":"tokens/reader","read":true,"tenant":{"account_id":7,"project_id":2}}`. Token files contain a single value up to 64 KiB with an optional final LF or CRLF. Keep them out of the repository. Changes in another shell's environment do not update a running process.
2. Replace files atomically. To avoid a gap across multiple servers, add a second identity with the new credential and the same scope. Reload each process, move callers to the new credential, then remove the old entry and reload again. Never reuse the same token in two entries.
3. Check `GET /api/access` on **each** instance. Administrators see the generation, identity count, activation time, attempt and failure counters, and `last_success`. A failed reload returns HTTP 400 or logs an error and leaves the entire last working policy active, including its old credentials. Review the [metrics](metrics.md#read-the-signals) when rotating automatically.
4. An effective change cancels in-flight HTTP requests, live tails and OTLP calls for removed or altered identities. Unchanged identities keep their sessions across reloads, even when the entries change order. Cancellation cannot undo an already committed batch or retract bytes already sent. Reconnect with an authorized credential and check ingestion before retrying.

Each process applies changes independently. HTTP Basic, endpoint keys, raw syslog and peer client credentials have separate configuration. Reloading an access policy does not change them. Limit write access to the policy directory to trusted operators. Use a regular file for each input and keep the policy below 8 MiB.

## Traffic limits

HTTP uploads and OTLP gRPC share an insertion limit. A positive `-maxConcurrentInserts` bounds entire requests, including the final commit. The default (zero) uses twice the available CPU count for admission and parsing. `-insert.maxQueueDuration` defaults to one minute. A full queue returns HTTP 429 with a retry hint or gRPC ResourceExhausted before committing that request. Syslog uses independent stream and packet listeners.

With the default limit and synced local storage, up to 32 small JSON Lines requests can release their parsing slots when the slots are full, then wait for the final commit. This lets concurrent clients share a WAL sync. Each request still waits for its own commit result. When all 32 slots are in use, subsequent requests keep their original slots through completion. The extra slots apply only to uncompressed uploads with known length up to 4 KiB, a query string up to 4 KiB, a normalized batch up to 16 KiB and no earlier committed batch. Compressed, chunked, buffered and remote writes retain the usual limit.

Monitor `open_vlogs_small_commit_active` and `open_vlogs_small_commit_capacity` alongside `vm_concurrent_insert_current` and `vm_concurrent_insert_capacity`. To bound all in-flight inserts to eight, for example, set `-maxConcurrentInserts=8`. See [small-write measurements](small-writes.md).

## Queries and diagnostics

`-search.maxQueryDuration` defaults to 30 seconds for ordinary queries. The `timeout` request argument can reduce it. Live tails can run until canceled. `-search.maxConcurrentRequests` controls available slots and `-search.maxQueueDuration` limits queue wait. `-search.maxMemoryPerQuery` limits each blocking stage. Concurrent requests on the same frontend also share an [estimated query memory budget](query/shared-memory.md), including queries from the sample workspace. Allow additional headroom for the column cache, execution buffers and other process memory. `-search.maxQueryTimeRange` can require bounded queries across nested expressions. The `-search.maxQueryLen` default is 16 KiB per parameter for `query`, `extra_filters` and `extra_stream_filters`. Repeated values of each parameter share its budget. The maximum configurable length is 1 MiB. `-defaultParallelReaders` sets a default block reader count for queries without a parallelism option. `-search.logSlowQueryDuration` defaults to five seconds, or zero to disable. Slow query logs include duration and row counts and omit filter text. Watch for HTTP 429, 422 and 504. Streaming clients must inspect the `X-Open-VLogs-Error` trailer for an interrupted response. A client disconnect cancels its running work.

```sh
base=http://127.0.0.1:9428
curl -fsS "$base/health"
curl -fsS "$base/insert/ready"
curl -fsS "$base/metrics"
curl -fsS "$base/api/workspace"
curl -fsS "$base/flags"
```

The **Storage** page shows physical rows, pending rows, daily partitions, disk pressure and active sources. Compare processed events with `vl_rows_dropped_total` by reason. Inspect `vl_storage_is_read_only` and `vl_storage_failed_flushes_total` before retrying. The `debug=1` ingestion option and `-logIngestedRows` can disclose raw event content in server logs. Use only with synthetic or sanitized data.

## Snapshots and recovery

Use administrative POST requests. The example operates on all days. Add `partition_prefix=YYYYMMDD` to limit snapshot creation or a merge to a day.

```sh
base=http://127.0.0.1:9428
curl -fsS -X POST "$base/internal/force_flush"
curl -fsS -X POST "$base/internal/partition/list"
curl -fsS -X POST "$base/internal/partition/snapshot/create"
curl -fsS -X POST "$base/internal/partition/snapshot/list"
```

1. Copy the returned snapshot directories to independent storage before expiration. Each contains a manifest and hard links to immutable parts. Deleting live rows does not remove their copies from snapshots, exports or backups.
2. To restore, choose a **new**, offline storage directory. Copy the contents of one snapshot per day into `partitions/YYYYMMDD/`. Use regular file copies across machines. Never overlay an active partition.
3. Start a separate server on a private port and point it at that fresh directory. Set retention long enough to include every restored day **before** startup, since startup runs retention cleanup.
4. Compare tenant counts, time ranges and representative queries before switching traffic. Leave the original data intact until recovery is verified.

`/internal/partition/detach` and `/internal/partition/attach` take `name=YYYYMMDD`. Detach flushes the day and removes it from this running process. It rejects writes to that day. Startup discovers any intact partitions still on disk. `/internal/force_merge` schedules a rewrite. `/internal/partition/snapshot/delete` accepts a listed `path` and `/internal/partition/snapshot/delete_stale` accepts `max_age`. A zero age keeps every snapshot.

## Deletion

[Deletion](delete-queue.md) is disabled by default. With `-delete.enable`, an administrator can submit a single LogsQL filter to `POST /delete/run_task` as `filter`. Always run the exact filter as a normal query and review counts first. Explicitly set `AccountID` and `ProjectID` to select a tenant. The response includes a `task_id` after durable admission. Jobs have a fixed cutoff and retry locally after restart. A cluster HTTP 502 can mean that only some nodes accepted the job. Check its [recovery procedure](delete-queue.md#failures-and-restarts) before resubmitting. `GET /delete/active_tasks` lists that tenant's running work. `POST /delete/stop_task` with the ID cancels subsequent work. A cancellation cannot undo completed partition rewrites. Re-query the filter to verify completion and review backups separately.
