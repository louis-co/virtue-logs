# Storage clusters

The same executable runs as a standalone database, a storage node, or a stateless frontend. A frontend uses `-storageNode` for all persistent log data. Each storage node owns an independent directory. A populated Open VLogs server can become a storage node immediately.

The [VictoriaLogs cluster guide](https://docs.victoriametrics.com/victorialogs/cluster/) describes the corresponding roles. Open VLogs peers use **Open VLogs RPC v1** by default. For a staged transition, choose the role and protocol explicitly.

| Frontend | Storage | Supported path |
| --- | --- | --- |
| VictoriaLogs 1.57 | Open VLogs | [Native inserts and flushes](sources/native.md#receive-from-vlinsert) on synchronized storage. Enable [bounded v5 queries, count pipelines and metadata](sources/storage-read.md), [numeric aggregates](sources/storage-numeric.md) and [tenant discovery and polling tails](sources/storage-discovery.md) with `-internalselect.victoriaLogs` on authenticated local storage. [One-tenant v2 deletion](sources/storage-delete.md) requires both `-internaldelete.enable` and `-internaldelete.victoriaLogs`. |
| Open VLogs | VictoriaLogs 1.57 | [Insert-only mode](sources/storage-write.md) requires `-select.disable -insert.victoriaLogs=https://storage.example.test:9428`. The release returns an acknowledgement without a stored-row count. |
| Open VLogs | Disjoint Open VLogs and VictoriaLogs servers | Use the separate [read-only bridge](bridge.md) over public HTTP for bounded historical scans. |

For a cluster of Open VLogs nodes, see [durable deletion queues](delete-queue.md) for admission, retry and recovery after a partial submission.

Mixed deployments support only the documented query and deletion subsets. Verify every shard independently after a delete. Do not assume mixed peers share stream identifiers, persistence formats or durability guarantees.

## Local setup

Build `bin/open-vlogs` and start each command in a separate shell. Use empty, writable directories for this example. Only the frontend needs public insert and select endpoints.

```sh
bin/open-vlogs -httpListenAddr=127.0.0.1:19431 -storageDataPath=./data/a -insert.disablePublic -select.disablePublic
bin/open-vlogs -httpListenAddr=127.0.0.1:19432 -storageDataPath=./data/b -insert.disablePublic -select.disablePublic
bin/open-vlogs -httpListenAddr=127.0.0.1:19430 -storageNode=127.0.0.1:19431,127.0.0.1:19432
```

```sh
base=http://127.0.0.1:19430
curl -fsS "$base/insert/jsonline?_stream_fields=service" --data-binary @- <<'LOGS'
{"service":"api","_msg":"first","elapsed":42}
{"service":"api","_msg":"second","elapsed":71}
LOGS
curl -fsS "$base/select/logsql/query" --data-urlencode 'query=* | stats by (service) count() as n, max(elapsed) as slowest'
curl -fsS -X POST "$base/api/cluster/probe"
```

The two-node example should report a count of 2 and a maximum of 71. Open the [frontend](http://127.0.0.1:19430/) and choose **Storage** to inspect connections, failures and rerouted rows. **Check nodes** issues a live RPC probe. Each node's own Storage page, when its public selection routes are enabled, reports local partitions, disk space and snapshots.

## Topology

- Repeat `-storageNode` or supply a comma-separated list. Bare hostnames use port 9428. Explicit HTTP(S) URLs support a deployment prefix.
- Use `-select.disable` on a dedicated ingest frontend or `-insert.disable` on a dedicated query frontend. These flags disable both the public and the corresponding internal RPC routes, including on a storage node. For dedicated storage, use `-insert.disablePublic -select.disablePublic` to keep private RPCs available while removing public insertion, search and UI endpoints. Disable internal routes independently with `-internalinsert.disable` and `-internalselect.disable` on nodes which never receive upstream RPCs.
- Larger installations can use another frontend as a downstream node. Use a tree without overlapping leaves. Duplicate identical addresses are rejected and requests carry a hop limit of eight. Two different paths to the same data will count it twice. Avoid load balancing requests across unrelated shards behind a single address.
- The writer stripes new events across the configured nodes. Adding storage leaves existing data in place. Keep all nodes with retained history in the read set, even when you stop sending new writes to one. To retire a node, wait for retention or explicitly migrate and reconcile its historical rows.
- Readers send bounded scans including tenant, timestamp bounds, index hints and known column dependencies in parallel. For eligible counts, rates, message lengths and time buckets, nodes return [partial aggregates](distributed-queries.md) for the frontend to combine. Other queries return compressed, checksummed batches for global evaluation. Distinct values, top lists, ordering and quantiles can require extensive row transfers. Inspect [the router counters](metrics.md#read-the-signals) to see which path ran.

## Concurrency and transport

- `-insert.concurrency=2` caps concurrent write and flush RPCs per destination. A new insert takes a free slot on another node if its first choice is busy. If all eligible nodes are busy, it waits for the next free slot until cancellation or `-storageNode.timeout`. Read and live tail pools use independent `-storageNode.maxConcurrentRequests` limits. Monitor used slots, reroutes and failures via [/metrics](metrics.md).
- The receiver checks `-internalinsert.maxRequestSize` (default 64 MiB) on both wire bytes and decoded frame payloads. A batch over that limit gets HTTP 413 before storage. Senders split large shards into separate requests of at most 8,192 rows and approximately 8 MiB each. Limits apply individually, so earlier accepted batches may already be durable.
- Snappy compression is on by default. `-insert.disableCompression` sends raw checksummed inserts. `-select.disableCompression` asks for raw checksummed responses to queries and live tails. Both settings are independent of external HTTP compression and TLS. Upgrade all nodes before enabling raw inserts. Older receivers can ignore the raw response request.

## Failures and copies

For ordinary inserts, if a dial fails before transmission, or a storage node reports a pre-write refusal, the frontend tries another node. It returns an error if delivery is uncertain. Successful shards in a failed batch are not rolled back. There is no distributed transaction or global exactly-once promise. Record source IDs if a sender must reconcile retries.

[Exact migration inserts](sources/native.md#require-an-unmodified-migration-target) use a separate `insert_strict` operation. The frontend requires a synced count from every storage node, even when its share is zero. It never reroutes a rejected strict batch. A buffered, unavailable or older node prevents confirmation. Upgrade all nodes before starting an import. If a shard committed before a failure, use the migration checkpoint to recover only missing occurrences.

A missing node at query startup returns **HTTP 502** by default. Opt in to partial results with `options(allow_partial_response=true) *`, `allow_partial_response=true` in the request, or `-search.allowPartialResponse` in the server. Priority follows that order. When every node is unavailable the query fails even if partial responses are allowed. Inspect `VL-Partial-Response` and treat `unknown` as uncertain. A streamed response can fail after HTTP headers are committed. Check the `X-Open-VLogs-Error` trailer or use a buffered aggregate and reconcile counts. The browser keeps a warning visible on partial results.

A live tail registers a subscriber and history snapshot together at each node, forwards history, then switches to updates. A disconnected active source ends the subscription. Reconnect from a bounded lookback and handle overlapping rows.

Sharding alone does not provide redundant copies. Use [ovagent](agent.md) with separate destinations when two independent clusters need the complete data. Read from one complete cluster at a time. Monitor queue lag before cutover. Snapshot and restore the relevant partition on each storage node using the [operations guide](operations.md). A frontend flush fans out to all nodes. Snapshots and partition attachment are local storage operations. External asynchronous deletion requires `-delete.enable` on the public frontend and `-internaldelete.enable` on every downstream node. A partial failure can leave a deletion partially applied. Check the final query on every shard.

The [two-replica failover drill](ha.md) sends tenant-scoped requests through a real vmauth router. It stops a replica, restarts the queue mid-outage, checks the recovered replica privately and returns it to service. Keep strict responses enabled. An incomplete HTTP 200 gives a status-based router no reason to try the healthy replica.

The [lost-shard recovery drill](cluster-recovery.md) walks through replacing an unavailable shard, comparing complete replicas and resuming an interrupted append without deleting surviving data.

For an intentional topology change, [historical rebalancing](rebalancing.md) copies a fixed interval to a fresh pool with a different shard count. The destination serves as a separate cluster until you verify its results and switch consumers.

## Access controls

Run RPC listeners on a protected network. They handle raw records, so they must never be exposed through an untrusted public route. With access controls enabled, RPCs require an administrator identity. The public frontend enforces each read and write identity before releasing results or dispatching writes.

Use `-storageNode.tls`, optional `-storageNode.tlsCAFile` and `-storageNode.tlsServerName`, plus `-storageNode.tlsCertFile` and `-storageNode.tlsKeyFile` for mutual TLS. Supply an environment variable name through `-storageNode.bearerTokenEnv` or pair `-storageNode.username` with `-storageNode.passwordEnv`. A single setting applies to all destinations. Use a comma-separated list or repeat the flag for distinct per-node settings in the same order as the addresses. Include an empty item for a node without that setting. Other list lengths are rejected. Redirects and ambient HTTP proxy variables are ignored by the private RPC client. Set `-storageNode.timeout` to bound connection and response-header waits. Read, write and tail connections have separate concurrency pools.

Use your secret manager to inject the named variables. For example, to use a bearer token on the first node and HTTP Basic on the second, each with a different trust root, run

```sh
bin/open-vlogs -storageNode=a.example.test:9428,b.example.test:9428 \
  -storageNode.tls \
  -storageNode.tlsCAFile=/etc/pki/a.pem,/etc/pki/b.pem \
  -storageNode.bearerTokenEnv=NODE_A_TOKEN, \
  -storageNode.username=,ingest \
  -storageNode.passwordEnv=,NODE_B_PASSWORD
```

The `-storageNode.usernameFile`, `-storageNode.passwordFile` and `-storageNode.bearerTokenFile` options support secret-manager mounts. These files are read on each request, including over a pooled connection. Empty, missing or malformed values prevent a request. For the compatible `-storageNode.password` and `-storageNode.bearerToken` flags prefer `env:VARIABLE_NAME`. Do not pass a credential directly on the command line. The server redacts secret options in diagnostics. Each node uses an independent connection pool. Client keys are reloaded on new handshakes. Restart to reload a changed storage CA. The test-only `-storageNode.tlsInsecureSkipVerify` disables identity checks and rejects combinations with credentials or trust roots. Keep verification enabled in production.

## Reproduce the tests

```sh
go test -race ./internal/cluster ./internal/app
go build -o bin/open-vlogs ./cmd/open-vlogs
python3 tests/cluster/smoke.py
```

The isolated process test starts six loopback servers. It introduces a populated node, checks split roles against a single-node baseline, kills a storage server before a timed flush, writes while it is absent, verifies strict and partial reads, replays the WAL and checks all **3,240** synthetic sequence numbers after a clean restart. The suite also exercises version refusal, corrupted frames, TLS, header authorization, cancellation, duplicate timestamps and a second frontend level. This is a local correctness test. It does not model WAN partitions, physical disk failure or production performance.
