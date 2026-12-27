# ovagent

`ovagent` tails files, accepts log ingestion requests, and forwards records through a bounded disk queue. It uses the [VictoriaLogs agent](https://docs.victoriametrics.com/victorialogs/vlagent/) model. It runs independently of the query server. The local queue and checkpoint files are specific to Open VLogs.

See [file rotation and message decoding](collector-rotation.md) for restart behavior, incomplete lines and application JSON. See [sender field precedence](sources/field-precedence.md) for overrides on relayed records.

## Try it on loopback

Build the two executables in a temporary directory. Pick unused loopback ports if the example ports are taken.

```sh
work=$(mktemp -d)
go build -o "$work/open-vlogs" ./cmd/open-vlogs
go build -o "$work/ovagent" ./cmd/ovagent
mkdir "$work/logs"
"$work/open-vlogs" -httpListenAddr=127.0.0.1:19428 \
  -storageDataPath="$work/store" &
receiver=$!
"$work/ovagent" -httpListenAddr=127.0.0.1:19429 \
  -tmpDataPath="$work/relay" \
  -remoteWrite.url=http://127.0.0.1:19428/insert/jsonline \
  -fileCollector.glob="$work/logs/**/*.log" \
  -fileCollector.tenantID=7:4 \
  -fileCollector.hostnameField= \
  -fileCollector.streamFields=service \
  -fileCollector.refreshInterval=1s &
relay=$!
```

Once both listeners have started, write two synthetic events and query them.

```sh
printf '%s\n' '{"message":"shipment ready","service":"warehouse"}' >>"$work/logs/orders.log"
curl -fsS -H 'AccountID: 7' -H 'ProjectID: 4' \
  --data-binary '{"_msg":"parcel collected","service":"dispatch"}' \
  'http://127.0.0.1:19429/insert/jsonline?_stream_fields=service'
sleep 2
curl -fsS -H 'AccountID: 7' -H 'ProjectID: 4' --data-urlencode 'query=*' \
  http://127.0.0.1:19428/select/logsql/query
curl -fsS http://127.0.0.1:19429/metrics
kill -TERM "$relay"
wait "$relay"
kill -TERM "$receiver"
wait "$receiver"
```

To exercise recovery, stop the receiving server first and append another line. The pending packet count rises. Start the server at the same URL to let the agent drain. Restarting the agent with the same directories also recovers pending packets and input positions.

## Relay inputs

HTTP defaults to `127.0.0.1:9429`. The relay registers the server's [native HTTP](sources/native.md), JSON lines, Elasticsearch bulk, Datadog, Splunk, Loki, OpenTelemetry HTTP and [journald](sources/system.md) ingestion handlers. Enable OTLP gRPC with `-otlp.grpcListenAddr`. Enable [Syslog](sources/system.md) separately using the same socket flags as the server. The [vlinsert receiver](sources/native.md#receive-from-vlinsert) accepts internal v1 inserts and waits for queue drainage on an explicit flush. Use `-internalinsert.disable` to close those routes, or `-internalinsert.maxRequestSize=64MiB` to set the compressed and decoded request cap. The agent has no query or storage-management API. For a file-only or pod-only installation, `-insert.disable` keeps collectors, metrics and probes active while disabling HTTP ingestion and syslog sockets. Combining this setting with a gRPC listener is rejected.

The HTTP and gRPC receivers share `-maxConcurrentInserts` and `-insert.maxQueueDuration`. Defaults are twice the available CPUs and one minute. Set `-insert.maxLineSizeBytes` and `-insert.maxFieldsPerLine` for record limits. The flags `-nativeinsert.maxRequestSize`, `-datadog.maxRequestSize`, `-splunk.maxRequestSize`, `-loki.maxRequestSize` and `-opentelemetry.maxRequestSize` set per-protocol limits. Check `ovagent_insert_active`, `ovagent_insert_waiting`, `ovagent_insert_queued_total` and `ovagent_insert_timeouts_total` for admission pressure.

Datadog and Splunk each support `streamFields` and `ignoreFields` under their own prefix. Splunk also accepts `-splunk.tenantID`, `-splunk.msgField`, `-splunk.timeField` and `-splunk.preserveJSONKeys`. With bearer authentication configured, `DD-API-KEY` and `Authorization: Splunk …` are recognized only on their respective sender routes. Use ordinary bearer authentication for metrics unless a metrics key overrides it. Competing credentials on a Datadog route are rejected.

## Listener and health settings

`-httpListenAddr` accepts repeated flags or a comma list. Its default is `127.0.0.1:9429`. Set `-httpListenAddr=` to run headless. File collection, syslog, explicitly enabled gRPC and pushed metrics can still operate. A local `-healthcheck` needs at least one HTTP listener. Keep receivers on loopback or in a protected network.

- Use `unix:/absolute/path.sock` for a private Unix socket. The parent directory must exist. The agent restricts the socket to mode `0600`. Use ordinary HTTP over this socket without TLS or PROXY framing.
- `-httpListenAddr.useProxyProtocol=false,true` requires a PROXY v1 or v2 preamble on the second TCP listener only. Unspecified positions use ordinary HTTP or HTTPS. Allow connections to PROXY listeners only from a trusted proxy. The preamble conveys client address information. Authenticate the proxy separately. The built-in probe sends the preamble when required.
- `-enableTCP6` allows dual-stack wildcard listeners. Explicit IPv6 addresses also work. The default wildcard uses IPv4. Outgoing connections use Go's dialer.
- `-http.pathPrefix=/logs` mounts paths such as `/logs/ready`. Pass the same prefix, addresses, PROXY and TLS settings to `-healthcheck`. The probe checks all configured listeners and fails on redirects or a failed certificate check.
- `-http.idleConnTimeout` defaults to one minute. `-http.connTimeout` asks clients to reconnect after the next response once a connection reaches two minutes of age. Set it to zero to disable that limit. `-http.disableKeepAlive` closes idle connections after each response.
- `-http.shutdownDelay` marks probes unhealthy before graceful shutdown. `-http.maxGracefulShutdownDuration` is an alias for `-shutdownTimeout`.
- Use `-http.header.csp`, `-http.header.frameOptions` and `-http.header.hsts` for response headers. HSTS requires TLS. The host name stays private unless `-http.header.disableServerHostname=false` is set. Browser access from a different origin requires an explicit `-http.corsOrigin=https://console.example.test` and applies only to `/insert/` and `/metrics`. `-http.disableCORS` disables the exception. The agent rejects wildcard origins.

`GET /health` and `GET /ping` check liveness. `/ping` returns 204. `GET /ready` and `GET /-/ready` return 503 when admission is blocked, a queue has a disk error or a file collector is paused. These probes are public at the HTTP layer. A remote outage alone does not stop admission while space remains. With ingestion enabled, authenticated senders can use `GET /insert/ready` for a JSON readiness result.

### TLS and client certificates

Use `-tls -tlsCertFile=/run/relay.crt -tlsKeyFile=/run/relay.key` to enable TLS. A single value for each TLS option applies to all applicable listeners. For different identities, supply one position per address. Use an empty position for a cleartext listener's certificate and key. This example uses two independent local TLS endpoints.

```sh
-httpListenAddr=127.0.0.1:9429,127.0.0.1:9430 \
-tls=true,true -tlsMinVersion=TLS12,TLS13 \
-tlsCertFile=/run/first.crt,/run/second.crt \
-tlsKeyFile=/run/first.key,/run/second.key
```

The minimum is TLS 1.2. `-tlsCipherSuites` accepts secure Go TLS 1.2 cipher names. Omit it if a listener requires TLS 1.3. The separate gRPC server uses the first TLS configuration and negotiates HTTP/2. The HTTP and gRPC servers reload their certificate and key for new handshakes.

`-mtls -mtlsCAFile=/run/client-ca.pem` requires verified clients on every listener, including probes. Use `-mtls=true,false` and indexed CA settings to protect just the first of two listeners. Mixed deployments restrict cleartext to loopback or private Unix sockets. A configured client CA bundle is reread on new connections. Invalid replacements fail the handshake. Set `-healthcheck.caFile` and `-healthcheck.serverName` to verify a private listener certificate. Provide the probe's own client identity through `-healthcheck.certFile` and `-healthcheck.keyFile`. See [listener TLS](agent-tls.md) for distinct client CA bundles, indexed probes and optional automatic certificate issuance.

## Environment, authentication and diagnostics

The [vlagent environment and service flags](https://docs.victoriametrics.com/victorialogs/vlagent/#command-line-flags) include `-envflag.enable`. Set `-envflag.prefix=AGENT_` to read `AGENT_http_pathPrefix` as `-http.pathPrefix` and `AGENT_remoteWrite_url` as `-remoteWrite.url`. Case is preserved and dots become underscores. A command-line setting replaces the environment value for that flag, including repeated lists. With environment support enabled, `%{NAME}` expands within a flag value once. A missing reference fails startup. For example, a pod can use `-kubernetesCollector.excludeFilter='kubernetes.pod_name:=%{HOSTNAME}'`.

Use `env:NAME` or `file:///absolute/path` for credentials. The following arguments reference names supplied to the process by a secret manager.

```sh
-httpAuth.username=env:RELAY_USER -httpAuth.password=env:RELAY_PASSWORD \
-metricsAuthKey=env:RELAY_METRICS_KEY -flagsAuthKey=env:RELAY_FLAGS_KEY \
-remoteWrite.url=env:LOGS_ENDPOINT -remoteWrite.bearerToken=env:LOGS_TOKEN
```

- These references work on `-httpAuth.username`, `-httpAuth.password`, `-remoteWrite.basicAuth.username`, `-remoteWrite.basicAuth.password`, `-remoteWrite.bearerToken` and `-remoteWrite.oauth2.clientID` and `clientSecret`. A single credential supplied through its environment flag can also come directly from that variable. Use the explicit references for positional arrays. Credential files are reopened when read. Do not pass secret values in process arguments or URLs. Remote HTTP loading of credentials is unsupported.
- The `Env` and `File` forms described under [migration](#authentication-and-migration) remain available. Choose one source per credential. An authenticated TCP receiver requires TLS outside loopback. A relay credential permits writing any tenant.
- An endpoint key overrides the general login on that endpoint. `-metricsAuthKey` protects `/metrics`, `-flagsAuthKey` protects `/flags` and `-pprofAuthKey` explicitly enables and protects `/debug/pprof/`. Send exactly one key in the `X-Auth-Key` header. The compatible `authKey` query parameter can appear in proxy logs, so prefer the header. Missing or invalid keys return 403. Protect profiling access carefully. Command-line profiling is disabled and timed profiles accept at most 120 seconds.
- `/flags` requires an endpoint key or general authentication. It lists explicitly configured flags. The agent masks credentials, remote URLs, custom headers and expanded placeholders. Add a list such as `-secret.flags=tmpDataPath,httpListenAddr` to hide additional values. The agent logs no argument dump.
- Logs use the shared service logger. Use `-loggerFormat=json` for structured records, `-loggerJSONFields=msg:message` to rename a field, `-loggerLevel=WARN` to reduce verbosity, and `-loggerOutput=stdout` to change the destination. Timestamp, timezone, argument length and per-second error and warning limits are available in `-help`. `-version` prints the build version.

## Prometheus metrics

See [remote write delivery metrics](relay-metrics.md) for the per-destination request, response, retry and block counters, including the `status_code` label.

`GET /metrics` exposes Prometheus text. Enable `-metrics.exposeMetadata` for HELP and TYPE directives. `-http.disableResponseCompression` disables gzip on metrics and flags responses. Watch `vlagent_remotewrite_pending_data_bytes`, `vlagent_remotewrite_retries_total`, `vlagent_remotewrite_rows_dropped_total`, `ovagent_queue_rejected_rows_total`, `ovagent_collector_failures_total` and `ovagent_collector_rows_skipped_total`. Counters restart with the process. Pending gauges include recovered data. HTTP request metrics use registered route patterns.

Destinations use an ordinal such as `1:secret-url`. `-remoteWrite.showURL` explicitly adds the origin only. Paths and query strings stay private. `-secret.flags=remoteWrite.url` also suppresses the origin.

To push the same metrics to a Prometheus text receiver, use the following arguments.

```sh
-pushmetrics.url=env:RELAY_METRICS_URL -pushmetrics.interval=10s \
-pushmetrics.header=Authorization:env:RELAY_METRICS_AUTH \
-pushmetrics.extraLabel='instance="relay-a"'
```

The authorization reference supplies the complete header value. Headers and extra labels apply to every target. Repeat `-pushmetrics.url` for additional trusted destinations. Use HTTPS for authenticated pushes outside loopback. Extra labels are attached only on push and cannot reuse built-in names. The default interval is ten seconds. Gzip is enabled unless `-pushmetrics.disableCompression` is set. A failed metrics push is counted separately from log delivery and is retried with the next snapshot. Inspect `open_vlogs_push_requests_total`, `open_vlogs_push_errors_total` and `open_vlogs_push_last_success_seconds`.

## Cache memory and live migration

Use [the memory controls](agent-memory.md) to size batch-local caches from a byte allowance or a percentage of available memory. Use a process or container limit separately to control total memory.

For a move between databases, start with a [fresh tracked queue](mirror.md) and two native destinations. The optional `-mirrorAuthKey` enables a separate delivery hold for comparing a live mirror while new writes continue to sync locally. A previously used ordinary queue cannot be converted in place. See the [three-guest recovery drill](multihost.md) for the crash behavior of ordinary replicated queues.

## Forwarding and retries

- Supply one to 64 `-remoteWrite.url` flags. A root URL resolves to `/insert/jsonline` by default. The agent sends Zstandard-compressed HTTP POSTs. For a custom JSON lines receiver listening at `/`, use `-remoteWrite.keepPath=true`. For example, a forwarder may require `-remoteWrite.headers='Content-Type: application/json'`. Other supported JSON media types are `application/stream+json`, `application/x-ndjson` and `application/jsonl`. `-remoteWrite.format=jsonline` sends newline-delimited string fields. A URL ending in `/native` selects [native v1](sources/native.md) automatically. Explicit `-remoteWrite.format=native` with a root URL resolves to `/insert/native`. Format settings pair with destinations by position. Use receiver limits large enough for the encoded line and the decompressed request. `-remoteWrite.maxBlockSize` defaults to 8 MiB of uncompressed data, with a maximum of 16 MiB. A single line must fit one block.
- `-remoteWrite.maxJSONLineSize` limits each encoded JSON event including its final newline, independently of the block limit. The default 256 KiB matches the default receiver. Raising the input line limit alone will not raise this limit. Set it to the smallest JSON receiver limit across destinations. Open VLogs accepts up to 2 MiB with its receiver configured accordingly. Only choose larger values (agent maximum 16 MiB) for receivers able to accept them. Increasing a block size cannot make a receiver accept a larger line. Escaping can expand an input byte to six bytes. For compatible receivers, [native](sources/native.md) avoids this JSON expansion. Drain a queue before changing destinations.
- Optional [file quarantine](agent-quarantine.md) uses `-remoteWrite.fileQuarantineMaxBytes` to hold an oversized event on disk while forwarding later lines. The default is zero. Held events require offline recovery.
- The file and pod collectors flush valid preceding events before a size refusal, then retry from the blocked event. Look for `block_size` or `json_line_size` on `ovagent_collector_paused`. No part of a refused event goes to a replica. Sharded collection checks only the selected destination. HTTP ingestion reports a failed write when a normalized event exceeds its outbound limit. Earlier automatic flushes may already have succeeded.
- By default, all destinations get a copy. `-remoteWrite.shardByURL` chooses one destination using rendezvous hashing on tenant and stream. Reordering URLs preserves routing. All records with the same tenant and empty stream share one shard.
- `AccountID` and `ProjectID` follow the incoming tenant. For a single-tenant destination, override either explicitly with `-remoteWrite.headers='AccountID:12^^ProjectID:34'`. A JSON line carries `_time`, `_stream` and the label fields. The receiver assigns its own `_stream_id`. A conflicting record attribute is moved under `record.` so both it and the indexed label survive.
- Destination options pair by position, using repeated flags or top-level comma lists. An empty value reserves a slot. For example, `-remoteWrite.maxDiskUsagePerURL=256MiB,512MiB` sets two budgets. The default is 256 MiB of compressed packets including headers per URL. Setting zero also selects that budget. Set `unlimited` explicitly to remove the byte limit on a required destination. A separate cap allows 32,768 pending packets per URL. Provision extra disk for filesystem allocation, metadata, temporary writes and checkpoints.
- The queue is under `-tmpDataPath` (default `ovagent-data`). Change its subdirectory with `-remoteWrite.tmpDataPath`. One process owns the directory. Use a private persistent Unix filesystem with working file locks, atomic rename and directory sync. Queue contents are compressed and checksummed. Use a protected volume for sensitive logs.
- Success from the local sink means a batch has been written, synced and published locally. Remote delivery follows independently for each destination. By default, `-remoteWrite.overflowPolicy=reject` makes every destination required. A full required destination refuses the batch and keeps existing packets queued. With at least one required destination, an [optional replica](agent-queue.md) can use `drop-oldest` and a positive byte budget to keep accepting new data during a long outage. That replica can lose packets and cannot serve as a complete failover copy. HTTP writers can receive 503, file readers retry from the last committed position, and Syslog has no application-level acknowledgement. An HTTP request can contain multiple batches. Retrying a partially accepted request, losing a remote acknowledgement or crashing between queue commit and file checkpoint can produce duplicates.
- The agent removes a packet after remote HTTP 2xx. That response can still include receiver-side skips. The Open VLogs skipped-row header is counted when available. Other responses are retried indefinitely with exponential backoff and jitter. `-remoteWrite.retryMinInterval` defaults to 1s, `-remoteWrite.retryMaxTime` to 1m per interval and `-remoteWrite.sendTimeout` to 1m per attempt. `Retry-After` is honored up to 1h. `-remoteWrite.rateLimit` optionally paces compressed bytes per second. `-remoteWrite.dropInvalid` opts into dropping and counting HTTP 400 and 404 packets.
- `-remoteWrite.queues` starts one worker per URL by default for FIFO delivery. Values from 2 to 32 allow concurrent sends and out-of-order acknowledgements. The total limit is 128 workers across all destinations. A destination's workers share the configured rate limit. Pending bytes include packets in flight. Monitor `ovagent_remote_inflight_packets` alongside the pending counts.
- `-remoteWrite.flushInterval=250ms` enables low-volume batching. The default is zero for immediate delivery, with a maximum of one minute. Batching happens after local durability. Adjacent packets from the same tenant can share one Zstandard frame, up to 64 packets or the smaller of 2 MiB and the block limit. Larger individual packets travel alone. A tenant change, shutdown or full queue flushes early. Recovered packets are sent without the batching delay.
- Drain before changing a destination URL or tenant override. Startup fails if pending packets refer to an absent target. Restore the original flags to deliver them. SIGINT or SIGTERM stops inputs and attempts a drain for `-shutdownTimeout` (15s by default). Unacknowledged packets remain on disk.

## Remote identity and routing

These settings follow the [vlagent remote-write options](https://docs.victoriametrics.com/victorialogs/vlagent/#command-line-flags). They are positional per destination except for the global worker count and flush interval. Keep credentials out of URLs, flags and log files. Supply secret values through the process environment or existing protected, mounted files. The example uses reserved test domains and environment variable names.

### OAuth2 client credentials

Use [OAuth2 client credentials](https://pkg.go.dev/golang.org/x/oauth2/clientcredentials) as the destination's authentication method. Leave the Basic and static bearer options unset for that destination.

```sh
-remoteWrite.url=https://logs.example.invalid/insert/native \
-remoteWrite.oauth2.tokenUrl=https://identity.example.invalid/token \
-remoteWrite.oauth2.clientIDEnv=LOG_CLIENT_ID \
-remoteWrite.oauth2.clientSecretEnv=LOG_CLIENT_SECRET \
-remoteWrite.oauth2.scopes='logs.write;logs.submit' \
-remoteWrite.oauth2.endpointParams='{"audience":"logs"}'
```

- Use `clientIDFile` or `clientSecretFile` instead of the corresponding `Env` option when using a mounted secret. Multiple scopes use a semicolon delimiter. Only public `audience` and `resource` values may be passed directly. For other non-reserved string parameters, use one JSON object supplied through `oauth2.endpointParamsEnv` or `oauth2.endpointParamsFile`.
- The default `oauth2.authStyle=header` sends client credentials using HTTP Basic at the token endpoint. Choose `params` only for an issuer requiring form parameters. Token URLs cannot contain a query, embedded credentials or a fragment. HTTPS is required outside loopback.
- The token endpoint has an independent direct HTTP client. Configure its trust with `oauth2.tlsCAFile` and `oauth2.tlsServerName`. The receiver's custom headers, proxy and client certificate stay separate. Redirects are refused. Tokens are held in memory per destination, shared across its workers and refreshed after expiry, a credential change or a receiver HTTP 401. Token exchange failures retain the packet even with `-remoteWrite.dropInvalid`. Check `ovagent_remote_oauth2_requests_total` and `ovagent_remote_oauth2_failures_total`.

### Proxies and DNS discovery

Set `-remoteWrite.proxyURL` to the origin of an HTTP, HTTPS or SOCKS5 proxy. The agent ignores ambient proxy variables. For a private HTTPS proxy, supply `-remoteWrite.proxyTLSCAFile`. Optional proxy Basic authentication uses `-remoteWrite.proxyBasicAuth.usernameEnv` and `-remoteWrite.proxyBasicAuth.passwordEnv` or their `File` equivalents. Proxy credentials require an HTTPS proxy outside loopback. Authenticated receiver traffic through any proxy requires an HTTPS receiver. An HTTPS proxy and the receiving server are verified independently, including when the receiver requires a client certificate. `-remoteWrite.tlsHandshakeTimeout` defaults to 20s.

An address such as `https://srv+logs.example.invalid/insert/native` enables [DNS SRV discovery](https://docs.victoriametrics.com/victorialogs/vlagent/#srv-urls). Omit the port. Each new direct connection looks up the service and tries up to 32 advertised addresses in DNS priority and weighted order. With a proxy, the agent resolves the service locally for each request and passes the first address to the proxy. The logical service name remains the default TLS certificate name. Set `-remoteWrite.tlsServerName` explicitly for records such as `srv+_logs._tcp.example.invalid`. A missing or unusable service record triggers normal retries. Address changes keep the same spool identity. Monitor `ovagent_remote_srv_lookups_total` and `ovagent_remote_srv_failures_total`.

## Files

The [file collector](https://docs.victoriametrics.com/victorialogs/vlagent/#collect-logs-from-files) accepts repeated `-fileCollector.glob` values with positional `excludeGlob`, `tenantID` and `extraFields` values. Quote globs so the shell leaves them intact. An example invocation fragment follows.

```sh
-fileCollector.glob="$work/logs/**/{access,error}.log" \
-fileCollector.excludeGlob="$work/logs/**/archive/*.log" \
-fileCollector.extraFields='{"environment":"test","source":"gateway"}' \
-fileCollector.tenantID=7:4 \
-fileCollector.multiline.startPattern='^(INFO|ERROR) ' \
-fileCollector.multiline.maxLines=64 \
-fileCollector.multiline.maxBytes=128KiB \
-fileCollector.multiline.flushTimeout=2s
```

Patterns support `*`, `?`, character classes, recursive `**` and up to 64 alternatives. The first matching rule wins. Hidden entries require an explicit dot. Compressed files and symlink entries are skipped. Keep state and credential directories outside watched roots. Discovery defaults to every 10s and open files are polled every 250ms. Tune `refreshInterval`, `pollInterval` and `maxFiles` (default 1,024 per collector) using the corresponding prefix.

Choose a starting position for each collector. The default is to read from byte zero. An existing checkpoint takes precedence.

| Setting | First complete scan with no checkpoint file | Later discoveries, including new files after restart |
| --- | --- | --- |
| Default | Read from the beginning | Read from the beginning |
| `-fileCollector.skipExisting` | Skip bytes already present when each file is opened | Read from the beginning |
| `-fileCollector.startAtEnd` | Skip bytes already present | Skip bytes already present in each newly discovered file |

The same options are available with the `-kubernetesCollector.` prefix. Set at most one per collector. With `skipExisting`, a complete empty scan counts as initialization. A valid checkpoint file from an earlier release also counts, even if it has no entries. Keep it on persistent storage. Removing it triggers a new skip on startup. See [recovery and first discovery](collector-rotation.md#first-discovery) for failure behavior.

The checkpoint tracks device, inode, offset, a fingerprint of up to 128 preceding bytes and timestamp ordering. `checkpointsPath` is relative to `-tmpDataPath` unless absolute. Renamed handles remain open through `rotationWait` (1m) of inactivity. After restart a renamed file outside its glob can be recovered in the original directory while a matching nonempty checkpoint exists. Inactive missing checkpoints expire after seven days. Shrinkage and a changed fingerprint trigger a reread. Copy-truncate can still lose writes between polls, including when the replacement has an identical fingerprint. Prefer rename and create, delaying deletion and compression until collection finishes.

Plain text maps to `_msg`. JSON objects are flattened. Docker JSON and CRI records retain `output_stream`. CRI partial frames join per output stream. An unfinished fragment is discarded and counted at timeout or when its bounded read window fills. Only newline-terminated physical lines are committed. Oversized lines are skipped through their next newline. An oversized CRI frame invalidates the logical record on that stream. Its closing frame still ends the record, so the next log starts with its own timestamp and message. The optional RE2 multiline pattern starts a new event. A changed output stream also starts a new group. The default group limit is 256 lines, bounded by 512, with a 1s idle flush. The byte limit defaults to `-insert.maxLineSizeBytes` (256 KiB). Ensure the receiver can also accommodate metadata and JSON escaping.

The field lists `msgField` and `timeField` default to `message,msg,log` and `time,timestamp,ts`. A parsed application time takes precedence over the runtime or read time. Consecutive identical timestamps in one file advance by one nanosecond. `fileField` and `hostnameField` default to `file` and `hostname`, which also form the default stream. Use `streamFields`, `ignoreFields` and `decolorizeFields` to adjust labels and normalization.

## Kubernetes pod logs

Enable `-kubernetesCollector` with `-kubernetesCollector.logsPath` pointing to the node's mounted pod tree. The default is `/var/log/pods`. The expected layout is `<namespace>_<pod>_<uid>/<container>/<restart>.log` with CRI or Docker frames. Local collection derives namespace, pod, UID, container and restart count from the path. Default stream fields are `kubernetes.container_name`, `kubernetes.pod_name` and `kubernetes.pod_namespace`. The Kubernetes collector has separate checkpoint, tenant, timing, multiline, field and extra-field options under `-kubernetesCollector.`. For Docker nodes exposing pod symlinks see [Docker log links](docker-log-links.md).

When collection pauses, `/ready` and `/insert/ready` return HTTP 503 while `/health` stays live. A transition logs a fixed troubleshooting hint without the rejected input, token or path. Check `ovagent_collector_paused{source="kubernetes"}` or the `file` source. A value of 1 identifies a current problem. The `reason` label distinguishes `log_access`, `kubernetes_api`, `checkpoint`, `file_limit`, `queue_full` and other `collection` failures. Recovery reports 0 with `reason="none"`. A failed Kubernetes refresh keeps the input paused until a complete authorized list and file scan succeeds.

In a Kubernetes pod with the standard service environment, the collector now discovers its API server, identity and node automatically. Choose `-kubernetesCollector.offline` to read paths without contacting the cluster. For explicit credentials outside a pod, configure `apiServer`, `nodeName`, the CA and a bearer source. See [discovery modes and permissions](kubernetes-discovery.md) before upgrading. Discovery uses a [node field selector](https://kubernetes.io/docs/concepts/overview/working-with-objects/field-selectors/) and [paginated lists](https://kubernetes.io/docs/reference/using-api/api-concepts/#retrieving-large-results-sets-in-chunks). Files must match a pod in the current snapshot. Terminated pods absent from the snapshot are skipped.

Automatic discovery enables watches by default. Set `-kubernetesCollector.watch=false` to use polling only. Explicit API discovery opts into watches with `-kubernetesCollector.watch`. Grant `list` on pods and add `watch` when needed. The [watch](https://kubernetes.io/docs/reference/using-api/api-concepts/#efficient-detection-of-changes) starts from the complete list's resource version and uses the same node selector. Changes and expired versions trigger a fresh authorized list before the next file poll. Event bodies never supply forwarded metadata. A failed watch falls back to polling and increments `ovagent_collector_watch_failures_total`. A failed list pauses collection. The [Helm deployment](deployment.md) keeps discovery and watches off by default. Set `agent.daemonset.skipExisting=true` to skip existing logs on the first complete scan per node. Enable `agent.daemonset.discovery` to grant list access. Enable `agent.daemonset.watch` as well to grant watch access. The [K3s drill](kubernetes-checks.md) tests the label change and permission rollback.

Pod labels default on. Pod annotations, node and namespace labels and annotations are opt-in through `includePodAnnotations`, `includeNodeLabels`, `includeNodeAnnotations`, `includeNamespaceLabels` and `includeNamespaceAnnotations`. Metadata filters such as `-kubernetesCollector.excludeFilter='kubernetes.pod_namespace:="jobs"'` run before opening a file. Reading node metadata requires `get` on nodes. Namespace metadata requires `list` on namespaces. Missing permissions pause collection. Use care when forwarding annotations. Discovery caps one refresh at 30s, 128 pages of 250 pods, 512 namespaces and 64 MiB of responses.

## Authentication and migration

Use environment variable names or protected file references for secrets. For example `-remoteWrite.bearerTokenEnv=AGENT_SENDER_TOKEN` reads a token from the process environment. The alternative `-remoteWrite.basicAuth.usernameEnv` and `-remoteWrite.basicAuth.passwordEnv` pair enables Basic authentication. Each credential flag has a `File` equivalent. Credential files are reopened on each request. `-remoteWrite.headersEnv` names a variable with additional `Name:value^^Name:value` pairs, loaded at startup. Direct headers are limited to tenant IDs and approved JSON media types. URLs must omit embedded credentials. Redirects are never followed. Use `-remoteWrite.tlsCAFile`, `tlsCertFile`, `tlsKeyFile` and `tlsServerName` under the same prefix for remote TLS.

Inbound HTTP and gRPC share `-httpAuth.bearerTokenEnv` or paired `-httpAuth.basicAuth.usernameEnv` and `-httpAuth.basicAuth.passwordEnv`, with corresponding `File` options. Health and readiness stay public. Outside loopback, credentials require HTTPS and authenticated listeners require `-tls -tlsCertFile=... -tlsKeyFile=...`. Keep unauthenticated listeners isolated. A relay credential permits writing any tenant, so restrict clients or use a trusted gateway.

An existing `vlagent` defaults to native. See the [native sender guide](sources/native.md) for preserving multiple tenants with `/insert/multitenant/native`. For a fixed tenant, it can explicitly select the documented [JSON lines wire format](https://docs.victoriametrics.com/victorialogs/vlagent/#remote-write-format) with `-remoteWrite.url=http://127.0.0.1:19428/insert/jsonline?_stream_fields=service -remoteWrite.format=jsonline`. Specify `-remoteWrite.headers='AccountID:7^^ProjectID:4'` for a fixed tenant. Check tenant routing and stream fields with synthetic events before migrating. Start with a fresh queue and checkpoint location. The queue defaults favor bounded local storage, backpressure and retries. To match a deployment that discards HTTP 400 and 404 responses, turn on `-remoteWrite.dropInvalid`. The agent always verifies remote TLS. By default it retains unacknowledged packets. The optional [drop-oldest policy](agent-queue.md) can evict them on a secondary destination. Column cache budgets, filesystem tuning for data parts and insecure TLS bypass flags do not apply to this relay.

Run `go test -race ./cmd/ovagent ./internal/collector` for loopback relay, simulated Kubernetes authorization, file rotation, checkpoint, interruption, backpressure, replication, authorization, proxy, SRV, coalescing and watch tests. `go run ./cmd/ovagent -help` lists all flags.
