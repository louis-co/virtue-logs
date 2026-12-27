# Write to VictoriaLogs storage from Open VLogs

Use `-insert.victoriaLogs` to run an insert-only frontend against a trusted [VictoriaLogs cluster](https://docs.victoriametrics.com/victorialogs/cluster/). This mode sends the private v1 insert and flush requests observed with the [v1.57.0 release](https://github.com/VictoriaMetrics/VictoriaLogs/releases/tag/v1.57.0). Leave the flag unset for normal local storage or Open VLogs `-storageNode` RPC. For traffic going in the opposite direction, see [Receive from vlinsert](native.md#receive-from-vlinsert).

## Try a private loopback setup

Start a disposable VictoriaLogs storage process in one terminal. Keep its public query route available for independent verification.

```sh
state=$(mktemp -d)
victoria-logs-prod -httpListenAddr=127.0.0.1:19428 -storageDataPath="$state"
```

In a second terminal, start Open VLogs with public writes enabled and private inbound writes disabled.

```sh
open-vlogs -httpListenAddr=127.0.0.1:19429 -select.disable -internalinsert.disable \
  -insert.victoriaLogs=http://127.0.0.1:19428 -storageNode.timeout=15s
```

Send a synthetic event to the frontend, flush through it, then read directly from storage.

```sh
curl -fsS -H 'AccountID: 17' -H 'ProjectID: 23' \
  --data-binary '{"_msg":"synthetic shipment","service":"dispatch"}' \
  'http://127.0.0.1:19429/insert/jsonline?_stream_fields=service'
curl -fsS -X POST http://127.0.0.1:19429/internal/force_flush
curl -fsS -H 'AccountID: 17' -H 'ProjectID: 23' --data-urlencode 'query=*' \
  http://127.0.0.1:19428/select/logsql/query
```

Check for one event with `_stream` equal to `{service="dispatch"}`. Stop both processes after the check. The frontend opens no local database.

## Roles and credentials

- Supply one explicit HTTP(S) base URL per flag, optionally with a path prefix. Omit credentials, query parameters, fragments and the RPC suffix. Repeat the flag to **shard** rows across nodes. Each row goes to one destination. Keep all destinations in a single storage cluster.
- Require `-select.disable`. Public-only selection switches are insufficient. This frontend exposes no log queries, tail, tenant lookup or deletes. It rejects `-storageNode`, read bridges, deletion, demo mode, rule evaluation, the alert proxy, Splunk ACK and configurations that disable every insert route.
- On Open VLogs, use `-insert.disablePublic` instead of `-internalinsert.disable` for a private relay. Restrict inbound administrative and private routes to trusted writers. Private insert requests carry authoritative tenant IDs. Keep the forwarding graph acyclic and point the new flag directly at storage.
- On **VictoriaLogs v1.57.0**, `-insert.disable` disables both public and private inserts. `-internalinsert.disable` also blocks the required private insert. Both configurations returned HTTP 400 for the private write, while private flush still returned 200. To block public ingestion at the storage boundary, allow only the two private POST routes below through a restricted proxy. Ensure direct access is also restricted.
- The existing `-storageNode.*` profiles apply in destination order, including CA, server name, client certificate and key, and Basic or bearer credentials. Set one profile value for all nodes or one per node. Use secret environment or file references. Credentials are read on each request. Outside loopback they require HTTPS, and certificate verification cannot be disabled. Incoming client credentials and tenant headers are never forwarded.
- `POST /api/cluster/probe` sends an empty v1 insert to each node. Inspect the JSON `ok` field. This checks reachability and insert access only. Frontend health and readiness endpoints do not verify storage.

## Wire and acknowledgement limits

| Request | Body |
| --- | --- |
| `POST /internal/rpc/insert?version=v1` | Consecutive [native v1 records](native.md#observed-v1-representation) in one zstd frame, or identity with `-insert.disableCompression` |
| `POST /internal/rpc/force_flush?version=v1` | Empty, sent to every configured destination |

Both requests use `application/octet-stream`. Records carry the account and project as unsigned 32-bit integers and time as signed Unix nanoseconds. Equal events remain duplicates. Each storage engine generates its own stream IDs. The v1.57.0 receiver rebuilds stream labels from the **event values** for the encoded keys. It dropped missing labels and replaced shadowed values in loopback checks. The frontend rejects these rows, empty label values and labels on reserved metadata or message fields before sharding a sink batch. For an OTLP collision, give the resource label and the record attribute distinct names before ingestion.

Normal ingestion and private inbound limits still apply. The writer checks normalized rows against the 2 MiB and 2,000 event field limits and uses the cluster batch bounds of 8,192 rows and an 8 MiB size estimate. Size the receiver's `-internalinsert.maxRequestSize` for both encoded and decoded traffic. The release default is 64 MiB. `-insert.concurrency` controls per-node write slots and `-storageNode.timeout` bounds writes and flushes, including queue time.

The client accepts the release's empty HTTP 200 with zero content length. Keep that response intact through proxies. A generic empty 200 is indistinguishable from an acknowledgement. The protocol provides no per-row stored count. A successful write, including one relayed through Open VLogs RPC, means the destination acknowledged the batch. Node insert counters count those rows. Retention, filtering, visibility and crash durability depend on the remote server. Flush requests must succeed on every node and provide only the remote flush guarantee. Read back important data independently.

A saturated node can be bypassed before sending. A failed dial can reroute to another node within the timeout. The client does not follow redirects or retry refusals, lost replies or malformed responses, including 429 and 503. These responses cannot establish that nothing was written. Earlier batches, other shards or part of a failed request may have succeeded. Reconcile by event identity before retrying.

## Verification

Set `OPEN_VLOGS_TEST_REFERENCE_BINARY` to an absolute path to the released `victoria-logs-prod` executable and run the following checks.

```sh
GOMAXPROCS=2 go test -race -count=1 ./internal/cluster ./cmd/open-vlogs -run TestVictoriaWrite -v
```

The [client tests](../../internal/cluster/victoria_write_test.go) check disabled inserts, size refusal, epoch timestamps, malformed replies, timeouts, TLS, credentials, retry safety and role boundaries. The [frontend tests](../../cmd/open-vlogs/victoria_write_test.go) restrict the storage proxy to the two private routes, exercise both encodings and a private-only relay, then query storage directly for duplicate counts, nanoseconds, labels and tenant isolation. Tests launch temporary loopback processes and download nothing. Release tests skip when the executable is unset.
