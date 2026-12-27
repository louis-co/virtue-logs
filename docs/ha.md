# Two complete replicas with ovagent and vmauth

**Keep a recovering replica out of query rotation until you verify its data.** A healthy HTTP listener can return a successful but stale answer. The router cannot see replication progress.

This is the [VictoriaLogs HA workflow](https://docs.victoriametrics.com/victorialogs/cluster/#high-availability) with Open VLogs servers and [ovagent](agent.md). The only external runtime in the drill is the official [vmauth HTTP router](https://docs.victoriametrics.com/victoriametrics/vmauth/#load-balancing). It receives client queries and sends each to one replica. Never point one select frontend at the shards of both copies. That would count replicated rows twice.

Keep `-remoteWrite.overflowPolicy=reject` on both destinations and leave invalid-packet dropping off. A [lossy optional replica](agent-queue.md) can miss events even after its queue fully drains.

## Run the optional drill

From the repository root, use the project Go toolchain with dependencies already cached. Supply an **absolute path** to a trusted, verified release executable. The [test](../tests/ha/ha_test.go) skips without this variable or with `-short`. It checks the version banner, which alone cannot verify provenance. It builds the current server and relay in a temporary directory with module downloads disabled. Services use ephemeral IPv4 loopback ports, fresh storage and generated credentials. No installed service, cloud account or container runtime is needed.

```sh
export OPEN_VLOGS_TEST_VMAUTH_BINARY=/absolute/path/to/vmauth-prod
GOMAXPROCS=2 go test -mod=readonly -count=1 -v ./tests/ha
```

For example, on macOS arm64 the following obtains the tested [v1.159.0 release](https://github.com/VictoriaMetrics/VictoriaMetrics/releases/tag/v1.159.0) in a private directory. Check the archive against its published SHA-256 **before** extracting the router. Other platforms need their own asset and digest.

```sh
(
  set -eu
  work=$(mktemp -d)
  trap 'rm -rf "$work"' EXIT
  archive=vmutils-darwin-arm64-v1.159.0.tar.gz
  curl -fsSL "https://github.com/VictoriaMetrics/VictoriaMetrics/releases/download/v1.159.0/$archive" -o "$work/$archive"
  echo "32ba26ff32e22fe8221285e1d31672d1b8af59ff39ffc06f25c4b72edcc527d4  $work/$archive" | shasum -a 256 -c -
  tar -xzf "$work/$archive" -C "$work" vmauth-prod
  OPEN_VLOGS_TEST_VMAUTH_BINARY="$work/vmauth-prod" GOMAXPROCS=2 go test -mod=readonly -count=1 -v ./tests/ha
)
```

The drill uses three tenants (`7:2`, `7:3`, `8:2`). Each phase writes 12 distinct rows and repeats one identical row per tenant. It compares timestamps, messages, service fields and multiplicities for every tenant against the original input. It also checks the effective tenant, query scope, partial-response status and response errors.

1. Confirm all four shards contain rows, both copies match the first 39 events and routed query POSTs reach A.
2. Kill A's select, insert and both storage processes. Write 39 more rows. Observe A retries and a backlog, B drainage and complete results via B.
3. Kill and restart ovagent with its existing queue. Check the recovered packet counts while A is still down. Write another 39 rows and query through B again.
4. Restore A's storage and insert processes. Wait for both queues to empty. Compare **all 117 rows per copy** via a separate private A select address and B, with the advertised A select still stopped. Only then start A select, check both again and confirm routed traffic returns to A.
5. Stop one A shard without sending more writes. Check a direct strict 502 and an explicitly partial routed 200 with fewer rows. For strict routed POSTs, verify A's error counters and B's request counters both advance and all rows arrive. Restart the shard and recheck both copies.

Verified on Darwin arm64 with Go 1.26.12, Open VLogs working tree based on `0c388b7af6045ea25113f8abe2e713474c3f68e5` and vmauth `v1.159.0` (`23dfa56644`). This exercises process loss with disks intact, small buffered POSTs and a quiet recovery interval. It does not simulate independent power, disk or network failures.

## Wire the roles

Use the same [vmauth routes](../examples/ha/vmauth.yml) and [select access policy](../examples/ha/select.json) as the test. The following fixed ports illustrate the layout for an isolated loopback setup. Launch each process separately, with its own environment. Keep all storage and frontend addresses private. Only the query listener on 19800 represents the client-facing query API.

| Role | Replica A | Replica B | Open VLogs configuration |
| --- | --- | --- | --- |
| Storage | 19811, 19812 | 19821, 19822 | One process and persistent `-storageDataPath` per shard, with `-insert.disablePublic -select.disablePublic` |
| Insert | 19813 | 19823 | Local pair of `-storageNode` peers, `-select.disable -internalinsert.disable` |
| Select | 19814 | 19824 | Same local pair, `-insert.disable -internalselect.disable -auth.file=examples/ha/select.json` |

For example, replica A uses the following commands. Repeat for B using the second set of ports and separate directories. Use `-demo.disable` on all servers.

```sh
open-vlogs -demo.disable -httpListenAddr=127.0.0.1:19811 -storageDataPath=./a1 -insert.disablePublic -select.disablePublic
open-vlogs -demo.disable -httpListenAddr=127.0.0.1:19812 -storageDataPath=./a2 -insert.disablePublic -select.disablePublic
open-vlogs -demo.disable -httpListenAddr=127.0.0.1:19813 -storageNode=127.0.0.1:19811,127.0.0.1:19812 -select.disable -internalinsert.disable
open-vlogs -demo.disable -httpListenAddr=127.0.0.1:19814 -storageNode=127.0.0.1:19811,127.0.0.1:19812 -insert.disable -internalselect.disable -auth.file=examples/ha/select.json
```

Supply independent, YAML-safe bearer values through a secret manager. Give the relay `HA_PRODUCER`. Give the selects `HA_OPERATOR` and the three `HA_READER_72`, `HA_READER_73`, `HA_READER_82` values. Give vmauth the same reader values and three different client values named `HA_CLIENT_72`, `HA_CLIENT_73`, `HA_CLIENT_82`. Keep the operator credential off the router. It has administrative rights and the test uses it for select metrics.

```sh
ovagent -httpListenAddr=127.0.0.1:19801 -tmpDataPath=./relay -internalinsert.disable \
  -httpAuth.bearerTokenEnv=HA_PRODUCER \
  -remoteWrite.url=http://127.0.0.1:19813/insert/native \
  -remoteWrite.url=http://127.0.0.1:19823/insert/native

HA_SELECT_A=127.0.0.1:19814 HA_SELECT_B=127.0.0.1:19824 \
  vmauth-prod -httpListenAddr=127.0.0.1:19800 -httpInternalListenAddr=127.0.0.1:19802 \
  -auth.config=examples/ha/vmauth.yml -maxRequestBodySizeToRetry=64KiB -failTimeout=1s
```

- **Write** with `POST /insert/jsonline?_stream_fields=service` to port 19801. Send newline-delimited JSON, `Authorization: Bearer …`, `AccountID` and `ProjectID`. The relay producer can choose any tenant. Restrict producers or enforce identity at a trusted gateway. Each native destination receives a copy with the original tenant. Leave `-remoteWrite.shardByURL` off and omit tenant overrides.
- **Read** with a form-encoded `POST /select/logsql/query` to port 19800, for example `query=*&allow_partial_response=false`. Authenticate with the tenant's client bearer. The route sets tenant headers and replaces Authorization with a tenant-specific read bearer. The select policy independently pins that identity. Even with client headers claiming `99:99`, the test requires the configured tenant in `AccountID`, `ProjectID` and `X-Open-VLogs-Tenant`. A reader without a tenant defaults to `0:0`. Client credentials alone fail directly at select.
- **Restrict access.** The router maps the query path only. It does not enforce POST-only access. Missing query credentials return 401. An authenticated insert or metrics request on the query listener returns 400 in this release. Keep the internal listener, probes, RPCs and management paths private. Plain HTTP and unauthenticated insert and storage listeners here assume isolated loopback. Use encrypted transport, network restrictions and [access controls](operations.md#authentication-and-isolation) across hosts.

## Recover without stale reads

1. **Fence the affected query path.** Stop its advertised select or remove it from every router and prevent automatic restarts or discovery from putting it back. Check the survivor's freshness against acknowledged input. `first_available` prefers A and can retry transport failures or configured 502/503 responses on B. The one-second failure timeout only controls when the router may try A again.
2. **Keep collecting within capacity.** Preserve the relay data directory, target URLs and tenant settings across restarts. Check each destination's `vlagent_remotewrite_pending_packets`, `vlagent_remotewrite_pending_data_bytes`, `vlagent_remotewrite_retries_total` and `vlagent_remotewrite_rows_dropped_total`, plus `ovagent_queue_rejected_rows_total`. Size each queue for the outage and recovery rate. A full target can backpressure ingestion to both. Local acceptance precedes remote delivery. Lost acknowledgements can create duplicates.
3. **Restore storage and insert first.** Reuse the correct shard directories. If storage was lost, follow [lost-shard recovery](cluster-recovery.md). The relay only retains unacknowledged packets. An empty queue cannot reconstruct old data or prove that receivers accepted every row.
4. **Verify before readmission.** Pause writes at a known boundary as in the drill, or reconcile a closed input interval and account for all later writes and late arrivals. Wait for drainage, check errors and compare each tenant against trusted input and the survivor via a private, unrouted select. Require full scope, exact rows including duplicates and complete responses. Keep the replica fenced on any gap or uncertainty. Restore the advertised select only after reconciliation, then check both copies directly and verify actual routing with select request counters.
5. **Watch for misleading successes.** Keep strict queries. A query can opt into partial answers even with a strict server default. A partial 200, stale 200 or stream interrupted after headers cannot trigger a status-based retry. Require `VL-Partial-Response: false`, consume the whole body and check `X-Open-VLogs-Error` including trailers where available. Verify that intermediaries preserve the signals you need. Bodies beyond the configured retry buffer may not be replayable.

For real availability, separate the replica failure domains, provision each for the full load and plan for relay, queue-volume and router failure. This one-host example has a single relay and router. Replication is asynchronous and offers neither a cross-replica transaction nor a read-after-write guarantee.
