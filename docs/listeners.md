# HTTP listeners, proxies and shutdown

The server binds `127.0.0.1:9428` by default. Files, log data, system operations and private cluster RPCs share the HTTP listener. Use an [access policy](operations.md#authentication-and-isolation) and private networks for real data.

## Address and prefix

Repeat `-httpListenAddr` or supply a comma-separated list. All listeners share the same access policy and path prefix. Each address can have its own TLS settings. A Unix socket requires a plaintext listener. Use a directory with restricted permissions. A wildcard TCP listener defaults to IPv4, `-enableTCP6` allows dual stack, and an explicit IPv6 address selects IPv6.

```sh
bin/open-vlogs -httpListenAddr=127.0.0.1:9428 \
  -httpListenAddr=127.0.0.1:9430 \
  -http.pathPrefix=/service/logs -storageDataPath=./data
```

Preserve the prefix when proxying. With those flags, the explorer is at `/service/logs/select/vmui/`, queries use `/service/logs/select/logsql/query` and readiness uses `/service/logs/ready`. Both listeners serve the same storage. Requests outside the prefix return 404. The UI infers the base URL from its own address. Preserve streaming and turn off response buffering in front of `/select/logsql/tail`.

`-httpListenAddr.useProxyProtocol=true,false` requires HAProxy PROXY v1 or v2 framing on the first listener and ordinary HTTP on the second. A single value applies to all listeners. The header is required **before** the TLS handshake when using HTTPS. Use it only behind a trusted TCP proxy with network rules blocking other peers. The server trusts the source address in this header and does not use it for authentication.

## Service lifecycle

Check the running process without opening its data directory or starting any ingestion listeners. Pass its exact addresses, prefix and PROXY settings.

```sh
bin/open-vlogs -healthcheck -httpListenAddr=127.0.0.1:9428,127.0.0.1:9430 \
  -http.pathPrefix=/service/logs
```

- `-healthcheck` issues a local GET to `/ready` for **each** address, substituting loopback for a wildcard binding. Add `-healthcheck.liveness` to use `/health`. A connection error, timeout, redirect or non-200 status fails the command. This verifies the HTTP service. Inspect `/insert/ready` and cluster probes for storage-specific checks.
- For HTTPS, use `-tls` and, for private roots, `-healthcheck.caFile=ca.pem`. The certificate must be valid for the host being checked. Override the expected name with `-healthcheck.serverName`. To authenticate the probe, pair `-healthcheck.certFile` and `-healthcheck.keyFile`. Probes with `-mtls` also accept the older `-tlsCertFile` and `-tlsKeyFile` pair when no probe identity is set.
- SIGINT and SIGTERM fail health probes with HTTP 503 for `-http.shutdownDelay`, zero by default. During this interval normal requests still work so a load balancer can finish routing.
- After the delay, long-lived tails are canceled, new connections stop and ordinary in-flight requests get up to `-http.maxGracefulShutdownDuration` (7 seconds) to finish. Cluster HTTP writes have the additional `-insert.drainTimeout` (5 seconds) limit. Both limits start after the delay. A timed-out upload may be partially committed. Allow extra time for storage flush and exit in a process supervisor.
- SIGHUP reloads [access policies](operations.md#rotate-access-without-restarting) and [rule files](integrations/alerts.md) independently. It leaves listener addresses and ports unchanged.

## TLS per address

A single value applies to all relevant listeners. To vary a setting, pass one entry per address in the same order, using a comma list or repeated flags. Use explicit booleans for `-tls` and `-mtls`. A blank file or name position is allowed where no override applies. Quote filenames containing a comma inside the flag value.

For example, the first endpoint below requires a client certificate and TLS 1.3. The second accepts HTTPS without a client certificate. This gives both endpoints access to the same routes, so use an access policy that is appropriate for the less restricted endpoint.

```sh
bin/open-vlogs -httpListenAddr=127.0.0.1:9428,127.0.0.1:9430 \
  -tls -tlsMinVersion=TLS13,TLS12 -mtls=true,false \
  -tlsCertFile=private.crt,local.crt -tlsKeyFile=private.key,local.key \
  -mtlsCAFile=client-roots.pem,

bin/open-vlogs -healthcheck -httpListenAddr=127.0.0.1:9428,127.0.0.1:9430 \
  -tls -healthcheck.caFile=private-ca.pem,local-ca.pem \
  -healthcheck.serverName=private.example.test,local.example.test \
  -healthcheck.certFile=probe.crt, -healthcheck.keyFile=probe.key,
```

The first HTTP address also sets the TLS policy for the OTLP gRPC socket. Syslog has separate TLS settings. Static server keys, certificates and client CA files are read again on new handshakes. If a file is missing or invalid that handshake fails. Replace files atomically and test each endpoint before retiring previous roots. An omitted client CA selects system roots.

The TLS 1.2 cipher list and automatic issuance settings are global. Do not combine a cipher list with a TLS 1.3 minimum, or automatic issuance with static server keys. In mixed HTTP and HTTPS mode, plaintext addresses must be loopback IPs or Unix sockets in a private directory. The same restriction applies to gRPC when the first address is plaintext. In mixed mode HSTS requires HTTPS on every HTTP address. A server with all HTTP addresses in plaintext can still set the header for an HTTPS-terminating reverse proxy. Browsers [ignore HSTS over plain HTTP](https://developer.mozilla.org/en-US/docs/Web/HTTP/Reference/Headers/Strict-Transport-Security).

## Transport settings

For TLS configuration and client authentication see [existing certificates](operations.md#authentication-and-isolation) and [automatic issuance, renewal and health probes](acme.md).

| Flag | Behavior |
| --- | --- |
| `-http.idleConnTimeout=1m` | Maximum idle time between requests |
| `-http.connTimeout=2m` | Retire older keep-alive connections on a subsequent response. Zero disables this check. It does not interrupt a running query |
| `-http.disableKeepAlive` | Disable HTTP keep-alive |
| `-http.disableResponseCompression` | Disable gzip negotiation for query results, the explorer, JSON status, flags and metrics. The default supports streaming, including tails, and excludes range requests |
| `-http.header.csp` | Override Content-Security-Policy. The explorer has a same-origin policy by default |
| `-http.header.frameOptions`, `-http.header.hsts` | Optional X-Frame-Options and Strict-Transport-Security headers |
| `-http.header.disableServerHostname=false` | Opt into the X-Server-Hostname header, which is hidden by default |
| `-http.corsOrigin=https://logs.example.org` | Permit browser clients from a particular origin to query LogsQL. The default allows same-origin access only. Use `*` only when public cross-origin reads are intended. No cookie credentials are granted by CORS |
| `-http.disableCORS` | Disable cross-origin queries even if an origin was supplied |
| `-tlsCipherSuites` | Comma-separated Go TLS 1.2 cipher suite names. TLS 1.3 negotiates its own suites |
| `-pprof` | Opt into Go profiles at `/debug/pprof/`. Requires administrative access when authentication is enabled. A dedicated `-pprofAuthKey` also enables the route. Profiles and command lines can contain sensitive data |

OTLP gRPC [connection setup](https://pkg.go.dev/google.golang.org/grpc#ConnectionTimeout), including TLS and HTTP/2 negotiation, reserves a quarter of the shutdown grace period (up to 500 ms) for cleanup. The setup timeout is the remaining time, capped at 120 seconds. A seven-second grace period allows 6.5 seconds for setup. This also applies to `ovagent` with its own grace period. Established streams use the regular shutdown path.

## Service logs

Operator logs go to stderr, in UTC, with caller and severity. For one JSON object per line, run

```sh
bin/open-vlogs -loggerFormat=json -loggerJSONFields=ts:timestamp,msg:message \
  -loggerTimezone=Europe/Zurich -loggerOutput=stdout \
  -loggerLevel=INFO -loggerWarnsPerSecondLimit=20 -loggerErrorsPerSecondLimit=10
```

`-loggerLevel` sets a minimum severity of INFO, WARN, ERROR, FATAL or PANIC. Higher levels can hide the listener address and normal maintenance notices. Warn and error limits are independent per process and wall-clock second. Zero disables that limit. JSON keys default to `ts`, `level`, `caller` and `msg`. Choose distinct names. `-loggerDisableTimestamps` omits the timestamp. `-loggerMaxArgLen=5000` preserves the ends of long formatted arguments, rounding inward to UTF-8 boundaries. Zero disables truncation. Invalid logging options may be reported in plain text before logger startup.

Slow query warnings include timing and row counts and omit search text. Enabling `-logIngestedRows`, `-logNewStreams`, or ingestion debugging can include real event content or labels. Keep diagnostics private. Argument truncation is not redaction.

## Configuration from the environment

Pass `-envflag.enable` on the command line. Each remaining flag can be supplied using its case-sensitive name with dots replaced by underscores and an optional `-envflag.prefix`. Explicit arguments take precedence. The prefix and switch themselves must be supplied on the command line.

```sh
export OV_httpListenAddr=127.0.0.1:9428
export OV_search_maxQueryDuration=15s
export OV_retentionPeriod=14d
bin/open-vlogs -envflag.enable -envflag.prefix=OV_ -retentionPeriod=30d
```

The effective retention here is 30 days. The administrative `/flags` endpoint lists explicit settings, including values read from the environment. `-secret.flags=defaultMsgValue,rule` hides additional named values. Credential options use environment variable names, and those options are redacted automatically. Keep secrets out of command lines, URLs and logged arguments. Both `-partitionManageAuthKey` and `-partitionAuthKey` select a dedicated partition endpoint key.
