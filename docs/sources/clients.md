# Collector compatibility

The [VictoriaLogs ingestion guide](https://docs.victoriametrics.com/victorialogs/data-ingestion/) defines the source inventory. We ran **23 HTTP or gRPC configurations** and **three syslog TCP configurations** with released collectors on Apple Silicon. We used Linux ARM64 for the archived Grafana Agent and the three Bindplane transports, and macOS ARM64 for the other 19. Separate runs covered [Datadog Agent](#datadog-agent), the [Docker Splunk driver](#docker-splunk-logging-driver), the [Linux journal tools](#released-linux-journal-tools), the released VictoriaLogs agent and the [optional HEC acknowledgement extension](#vector-with-hec-acknowledgements). The [platform table](#other-senders-and-wire-fixtures) distinguishes simulated clients and captured payloads.

For deployment settings see [JSON and bulk](json.md), [Loki and OTLP](telemetry.md), [syslog and journal](system.md), and [native replication](native.md). The linked configurations below are isolated test templates. Their file paths, loopback ports and tenant values are supplied by the test runner.

## Released HTTP and gRPC clients

The [runner](../../tests/senders/clients_test.go) starts a fresh Open VLogs binary. Each client reads four synthetic checkout events. The [HTTP observer](../../tests/senders/wire_test.go) inspects request bytes, headers and responses. The [gRPC observer](../../tests/senders/grpc_test.go) inspects the decoded message and forwards it with gzip. Both compare event IDs, timestamp precision, messages, nested status codes, stream labels and tenant visibility against `/select/logsql/query`.

Each configuration passed a normal run and a second run with the first data request rejected **before forwarding**. The observer returned HTTP 503 or gRPC `Unavailable`. The clients retried and each ID appeared once. A lost response after commit could still lead to duplicate delivery.

| Client and test configuration | Output | Observed body | Reply |
|---|---|---|---|
| [Fluent Bit 5.2.2](../../tests/senders/config/fluent-bit.conf) | JSON lines | gzip NDJSON, ISO 8601 `date` | 200 |
| [Fluentd 1.16.10](../../tests/senders/config/fluentd.conf) | JSON lines | Plain NDJSON, input `timestamp` | 200 |
| [Vector 0.64.0](../../tests/senders/config/vector-http.yaml) | JSON lines | gzip NDJSON, `timestamp` | 200 |
| [Vector](../../tests/senders/config/vector-elastic.yaml) | Elasticsearch bulk | gzip `index` pairs | 200 |
| [Vector](../../tests/senders/config/vector-loki.yaml) | Loki | Snappy protobuf, JSON log text | 204 |
| [Vector](../../tests/senders/config/vector-splunk.yaml) | Splunk HEC | gzip envelopes, nested `event`, fractional seconds | 200, code 0 |
| [Vector](../../tests/senders/config/vector-datadog.yaml) | Datadog logs | gzip array, integer milliseconds | 202 |
| [Filebeat 8.19.24](../../tests/senders/config/filebeat.yaml) | Elasticsearch bulk | gzip `create` pairs, `@timestamp` | 200 |
| [Filebeat 9.6.0](../../tests/senders/config/filebeat.yaml) | Elasticsearch bulk | gzip `create` pairs, `@timestamp` | 200 |
| [Logstash 9.6.0](../../tests/senders/config/logstash-http.conf) | JSON lines | One gzip JSON object per POST | 200 |
| [Logstash](../../tests/senders/config/logstash-elastic.conf) | Elasticsearch bulk | gzip `index` pairs, `@timestamp` | 200 |
| [Telegraf 1.41.0](../../tests/senders/config/telegraf-http.toml) | JSON lines | One gzip JSON object per POST, nanosecond `timestamp` | 200 |
| [Telegraf](../../tests/senders/config/telegraf-elastic.toml) | Elasticsearch bulk | gzip `index` pairs, `tail.value` | 200 |
| [Promtail 3.5.12](../../tests/senders/config/promtail.yaml) | Loki | Snappy protobuf, no `Content-Encoding` | 204 |
| [Grafana Agent 0.44.2](../../tests/senders/config/grafana-agent.yaml) | Loki | Snappy protobuf, no `Content-Encoding` | 204 |
| [Grafana Alloy 1.23.0](../../tests/senders/config/alloy.alloy) | Loki | Snappy protobuf, `Content-Encoding: snappy` | 204 |
| [Bindplane Collector 1.115.0](../../tests/senders/config/otelcol.yaml) | OTLP/HTTP | gzip protobuf | 200, no rejections |
| [Bindplane Collector](../../tests/senders/config/otelcol.yaml) | OTLP/HTTP | gzip JSON | 200, no rejections |
| [Bindplane Collector](../../tests/senders/config/otelcol-grpc.yaml) | OTLP/gRPC | Protobuf `LogsService/Export` | OK, no rejections |
| [OTel Collector Contrib 0.167.0](../../tests/senders/config/otelcol.yaml) | OTLP/HTTP | gzip protobuf | 200, no rejections |
| [Collector Contrib](../../tests/senders/config/otelcol.yaml) | OTLP/HTTP | gzip JSON | 200, no rejections |
| [Collector Contrib](../../tests/senders/config/otelcol-grpc.yaml) | OTLP/gRPC | Protobuf `LogsService/Export` | OK, no rejections |
| [Collector Contrib](../../tests/senders/config/otelcol-elastic.yaml) | Elasticsearch bulk | gzip `create` pairs, `body.text` and `resource.attributes.*` | 200 |

In the normal run, Telegraf HTTP and Logstash HTTP each sent four successful requests. The other clients each sent one batch. Every bulk response contained four successful item statuses of 201. These are observed batch sizes for the supplied input and flush settings.

### Configuration details

- **Tenant routing.** The suite uses account 71 with a different project per case. Loki uses `X-Scope-OrgID`. For Vector HEC and Datadog, a loopback gateway adds `AccountID` and `ProjectID`. The other clients supply those headers directly. Enforce authentication and authorized tenant selection at the receiving boundary.
- **Fluent Bit and Fluentd.** The [Fluent Bit parser](../../tests/senders/config/parsers.conf) reads JSON, then `Format json_lines` sends NDJSON to `/insert/jsonline`. Fluentd preserves the input's ISO timestamp as a normal field. The configuration explicitly makes HTTP 503 retryable.
- **Bulk discovery.** Filebeat and Logstash check the Elasticsearch base and `_license`. Filebeat 9 needs enough bytes to fingerprint the input, so the sample exceeds 1 KiB. [Logstash settings](../../tests/senders/config/logstash.yml) and its [file input](../../tests/senders/config/logstash.conf) keep state private. Logstash logged a nonfatal build-flavor warning. Both collectors accept the compatibility probes with index template management and lifecycle setup disabled. Vector checks `_cluster/health`. Telegraf and the OTel exporter check the Elasticsearch base. Several releases mark newline-delimited bulk pairs as `application/json`.
- **Telegraf.** The [tail input](../../tests/senders/config/telegraf.toml) keeps each original JSON line as text. Select `fields.value` and `tags.*` on HTTP, or `tail.value` and `tag.*` on bulk. The bulk sink converted a comma-separated `VL-Stream-Fields` setting into two separate headers. Open VLogs [combines repeated field lists](../../tests/senders/options_test.go) in order. An explicit query key takes precedence over all corresponding headers, even when empty. This is an extension. VictoriaLogs v1.56.0 used only the first occurrence in our comparison.
- **Loki.** The four sinks push to `/insert/loki/api/v1/push?_msg_field=message`. The [Vector source](../../tests/senders/config/vector.yaml) parses each JSON record first. Vector 0.64.0 ignored `request.headers` on its Loki sink. Selecting `message` on the URL avoids a missing-message fallback.
- **HEC and Datadog.** Vector probes `/services/collector/health/1.0` before posting to `/services/collector/event`. Indexer acknowledgements are disabled. Use `event.message` and `event.service` for the nested fields. At `/api/v2/logs` the test flattens `http.status` to a string and disables remote key validation. The sink uses a synthetic marker.
- **Bindplane.** The [VictoriaLogs destination](https://bindplane.com/integrations/victoria-logs) uses OTLP. The released collector ran the same local receivers, resource mapping and three OTLP outputs as Collector Contrib. The tests used its standalone mode with a private home and no managed session.
- **OpenTelemetry.** The `file_log` receiver maps the message to the body and `service.name` to resource attributes. The HTTP and gRPC checks compare event time, falling back to observed time. The tested Elasticsearch exporter wrote `@timestamp` as a decimal millisecond string, `body.text` as the message and `attributes.http.status` as `503.0`. The bulk template accepts both `body.text` and the older `Body` field.

### Vector with HEC acknowledgements

The [dedicated Vector test](../../tests/senders/splunk_ack_test.go) uses a separate standalone server with [HEC acknowledgements](json.md#optional-hec-indexer-acknowledgements) enabled. [Vector 0.64.0](https://vector.dev/docs/reference/configuration/sinks/splunk_hec_logs/) used its [ACK-enabled sink](../../tests/senders/config/vector-splunk-ack.yaml) and the same four synthetic events. We observed the health probe followed by a gzip POST to `/services/collector/event`. The server returned one numeric `ackId`. Vector polled `/services/collector/ack` with a second gzip POST using the same GUID and authorization header. The response confirmed the ID. Both the normal run and an injected pre-write 503 retry stored all four IDs once.

The restart test terminates its own disposable server without a graceful shutdown after receiving an ID. Reopening the same storage recovered the event from the write-ahead log. The in-memory receipt was gone. This checks a process failure on local storage, without simulating power loss or filesystem damage.

## Released syslog clients

The [syslog suite](../../tests/senders/system_test.go) uses file-only sources, captures a bounded copy of each TCP stream and forwards the original bytes to an ephemeral Open VLogs listener. Four events per configuration passed framing, priority, hostname, timestamp, stream, tenant and message checks after disk storage. TCP syslog has no per-event acknowledgement. The HTTP retry scenario does not apply.

| Client and configuration | Output | Observed TCP framing |
|---|---|---|
| [rsyslog 8.2610.0](../../tests/senders/config/rsyslog.conf) | `omfwd`, `RSYSLOG_SyslogProtocol23Format` | LF-delimited RFC 5424 |
| [syslog-ng 4.13.1](../../tests/senders/config/syslog-ng.conf) | `network()` | LF-delimited RFC 3164 |
| [syslog-ng](../../tests/senders/config/syslog-ng.conf) | `syslog()` | Octet-counted RFC 5424 |

## Datadog Agent

We ran [Datadog Agent 7.87.0](https://github.com/DataDog/datadog-agent/releases/tag/7.87.0) in a Linux ARM64 guest with only loopback networking. The package matched the SHA-256 in the [stable Debian package index](https://apt.datadoghq.com/dists/stable/7/binary-arm64/Packages.gz). The [test](../../tests/senders/datadog_process_test.go) creates a temporary [agent configuration](../../tests/senders/config/datadog.yaml) and a [file source](../../tests/senders/config/datadog-logs.yaml) for a synthetic UTF-8 checkout log. It supplies a dummy key and pins a different project in a loopback gateway for every case. Use only a disposable host with no existing agent or agent configuration, no external network and no credentials.

The agent first sent the [empty HTTP connectivity probe](https://github.com/DataDog/datadog-agent/blob/7.87.0/comp/logs-library/client/http/destination.go), then an actual zstd-compressed JSON array. Both requests received 202. Only the array created rows. We also rejected the first **data** request with 503, saw the same compressed body on retry and verified the four messages, timestamps, host, source, tags and service stream in the correct tenant. Both runs passed directly and via an authenticated `ovagent` forwarding to the native multitenant endpoint. No hosted service or Lambda runtime was involved.

```sh
OPEN_VLOGS_TEST_SERVER=/absolute/path/to/open-vlogs \
OPEN_VLOGS_TEST_OVAGENT=/absolute/path/to/ovagent \
OPEN_VLOGS_TEST_DATADOG_AGENT=/opt/datadog-agent/bin/agent/agent \
  go test -count=1 -v -run '^TestReleasedDatadogAgent$' ./tests/senders
```

## Docker Splunk logging driver

The [Docker driver test](../../tests/senders/docker_process_test.go) ran on Docker Engine 29.9.3 in an isolated Linux ARM64 guest. Docker performed a real `OPTIONS /services/collector/event/1.0` check before starting each container. It rejected 204. The server and relay now return 200 for this check with no body and still require any configured credentials for the POST.

The [three Docker formats](https://docs.docker.com/engine/logging/drivers/splunk/) ran against the server directly and via the relay. Each run sent four events including UTF-8, stdout and stderr. Inline sent adjacent uncompressed JSON envelopes. JSON and raw used gzip. Docker supplied no Content-Type. JSON mode nested the parsed object at `event.line` alongside plain strings. The test checks the message and ticket field, stream labels, source/host metadata, tag and tenant isolation. Raw mode included the tag prefix in the message. All six combinations returned four accepted events.

Use a disposable local Linux daemon on the same host as the test. Supply a preloaded, trusted local image with `/bin/sh`. The test never pulls an image. Its container has no network, a read-only root and no Linux capabilities. The logging driver contacts the listener from the Docker daemon. Only a synthetic marker is sent to the unauthenticated loopback receiver.

```sh
OPEN_VLOGS_TEST_SERVER=/absolute/path/to/open-vlogs \
OPEN_VLOGS_TEST_OVAGENT=/absolute/path/to/ovagent \
OPEN_VLOGS_TEST_DOCKER=/usr/bin/docker \
OPEN_VLOGS_TEST_DOCKER_SOCKET=/run/docker.sock \
OPEN_VLOGS_TEST_DOCKER_IMAGE=local-test-shell:local \
  go test -count=1 -v -run '^TestReleasedDockerSplunk$' ./tests/senders
```

## Released Linux journal tools

We used [Debian systemd 257.13](https://packages.debian.org/trixie/systemd-journal-remote) in a network-isolated Linux ARM64 guest. The [test](../../tests/senders/journal_process_test.go) uses `systemd-journal-remote` to turn four synthetic export records into a private journal. Each reader opens only that file. Nothing reads the host journal.

- `systemd-journal-upload` appended `/upload` to the configured base, sending one chunked POST with `application/vnd.fdo.journal`. A loopback gateway pinned the tenant. Open VLogs replied 200 with a zstd offer. The stored events retained the host, machine, unit, priority, derived level, multiline UTF-8 and times one microsecond apart. The separate [wire test](../../tests/senders/platforms_test.go) exercises the compressed follow-up.
- `journalctl --output=json --all` exported the same four entries to the JSON lines receiver in a second tenant, with `_msg_field=MESSAGE`, `_time_field=__REALTIME_TIMESTAMP` and `_stream_fields=_SYSTEMD_UNIT`. All four messages, IDs and timestamps matched. No rows appeared in the default tenant.

A separate [continuous upload and restart test](system.md#check-journal-restarts-on-linux) followed four file arrivals. On a simulated pre-write 503, the uploader exited with its checkpoint unchanged. The receiver kept the original four events. The 257.13 uploader attempted IDs 4, 5 and 6 on restart, including the saved boundary. The two-step cursor procedure in the guide recovered eight events exactly once in this test. Replaying a committed request can still create duplicates.

## Other senders and wire fixtures

| Source | Evidence | Scope and limits |
|---|---|---|
| [vlagent 1.56.0 and 1.57.0](../../internal/ingest/native_reference_test.go) | Released process | Single-tenant native, multitenant native and JSON line forwarding. Two events per case. |
| [vlinsert 1.57.0](../../internal/app/victoria_insert_test.go) | Released process | Direct and relay ingestion, zstd, identity, multitenant writes, flush and pre-write 503 retry. |
| [AI application and coding agent logs](genai.md) | [Go SDK and HTTP/gRPC exporters](../../tests/genai) | Ten synthetic events across two projects. Both transports matched the VictoriaLogs 1.57 HTTP receiver and ten field filters. |
| OpenTelemetry SDK | [Captured Go SDK export](../../internal/ingest/testdata/telemetry/otel-go-sdk.pb.gz) replayed through disk | Checks resource labels, trace context, severity, Unicode and nanosecond time. Other SDKs were not launched. |
| [OpenShift ClusterLogForwarder](openshift.md) | Published 6.5–6.7 schemas and [Vector 0.64.0](../../tests/senders/openshift_test.go) | Real TLS, gzip, HTTP NDJSON and bulk with pre-write 503 retries. Simulated application metadata and a hand-configured collector. No live OpenShift cluster. |
| [Datadog Lambda extension v107](lambda.md) | [Released Linux ARM64 process](../../tests/senders/lambda_process_test.go) | Five events per run through the server and authenticated relay, with and without a pre-write 503. Local simulated AWS runtime, no hosted function. |
| Docker, CRI and Kubernetes file collection | [File tests](../../internal/collector/files_test.go), [discovery](../../internal/collector/kubernetes_test.go), [watch](../../internal/collector/watch_test.go) | Synthetic files, partial frames and mock API, plus [live K3s](../kubernetes-checks.md) with CRI files, pod listing, audited watch, permission changes and rollback. |
| Additional syslog variants | [Sample messages](../../internal/ingest/testdata/syslog.json), [socket tests](../../internal/ingest/syslog_test.go), [TLS tests](../../internal/ingest/syslog_tls_test.go) | Simulated senders for UDP, Unix sockets, compression, CEF, CEE and TLS. |

The [17 JSON fixtures](../../internal/ingest/jsonline_reference_test.go) also run against a local VictoriaLogs reference binary. They include field-selection inputs that differ from the live collector templates. The [Loki and OTLP comparisons](../../internal/ingest/loki_otlp_reference_test.go) cover the common HTTP subset. The tested Open VLogs extensions include OTLP JSON and gRPC.

## Reproduce the checks

From the repository root, run `go test -race -count=1 ./tests/senders ./internal/ingest` for the offline fixtures. No test downloads software. To launch real collectors, set only the absolute executable paths available on your machine. The runner creates private home, state and storage directories and uses loopback addresses.

```sh
work=$(mktemp -d)
go build -o "$work/open-vlogs" ./cmd/open-vlogs
export OPEN_VLOGS_TEST_SERVER="$work/open-vlogs"
export OPEN_VLOGS_TEST_VECTOR=/absolute/path/to/vector
export OPEN_VLOGS_TEST_FLUENT_BIT=/absolute/path/to/fluent-bit
export OPEN_VLOGS_TEST_FLUENTD=/absolute/path/to/fluentd
export OPEN_VLOGS_TEST_FILEBEAT=/absolute/path/to/filebeat-9/filebeat
export OPEN_VLOGS_TEST_FILEBEAT8=/absolute/path/to/filebeat-8/filebeat
export OPEN_VLOGS_TEST_BINDPLANE=/absolute/path/to/observiq-otel-collector
export OPEN_VLOGS_TEST_OTELCOL=/absolute/path/to/otelcol-contrib
export OPEN_VLOGS_TEST_TELEGRAF=/absolute/path/to/telegraf
export OPEN_VLOGS_TEST_PROMTAIL=/absolute/path/to/promtail
export OPEN_VLOGS_TEST_GRAFANA_AGENT=/absolute/path/to/grafana-agent-linux-arm64
export OPEN_VLOGS_TEST_ALLOY=/absolute/path/to/alloy
export OPEN_VLOGS_TEST_LOGSTASH=/absolute/path/to/logstash/bin/logstash

go test -race -count=1 -v -run '^TestReleasedSenders$' ./tests/senders
OPEN_VLOGS_TEST_RETRY=1 go test -race -count=1 -v -run '^TestReleasedSenders$' ./tests/senders

# Only OPEN_VLOGS_TEST_SERVER and OPEN_VLOGS_TEST_VECTOR are needed here.
go test -race -count=1 -v -run '^Test(ReleasedVectorSplunkACK|SplunkACKProcessRestart)$' ./tests/senders
OPEN_VLOGS_TEST_RETRY=1 go test -race -count=1 -v -run '^TestReleasedVectorSplunkACK$' ./tests/senders
```

For one configuration, set the server and corresponding binary path and select a subtest such as `-run '^TestReleasedSenders$/^vector-loki$'`. Use `OPEN_VLOGS_TEST_FLUENTD_GEMS` for a private Ruby gem directory and `OPEN_VLOGS_TEST_LIBYAML_DIR` for an unpacked macOS Fluent Bit runtime.

On a Linux test system with the journal packages installed, keep `OPEN_VLOGS_TEST_SERVER` set and run the file-only checks.

```sh
OPEN_VLOGS_TEST_JOURNAL_REMOTE=/usr/lib/systemd/systemd-journal-remote \
OPEN_VLOGS_TEST_JOURNAL_UPLOAD=/usr/lib/systemd/systemd-journal-upload \
OPEN_VLOGS_TEST_JOURNALCTL=/usr/bin/journalctl \
  go test -count=1 -v -run '^TestReleasedJournal$' ./tests/senders
```

The following tests use an in-process receiver. They do not require `OPEN_VLOGS_TEST_SERVER`.

```sh
OPEN_VLOGS_TEST_RSYSLOG=/absolute/path/to/rsyslogd \
OPEN_VLOGS_TEST_SYSLOG_NG=/absolute/path/to/syslog-ng \
  go test -race -count=1 -v -run '^TestReleasedSyslog$' ./tests/senders

OPEN_VLOGS_TEST_VLAGENT_BINARY=/absolute/path/to/vlagent-prod \
OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod \
  go test -race -count=1 -v -run 'Reference' ./internal/ingest
```

For unpacked daemons set `OPEN_VLOGS_TEST_RSYSLOG_MODULES` and `OPEN_VLOGS_TEST_SYSLOG_NG_MODULES` to their module directories. On macOS, `OPEN_VLOGS_TEST_SYSLOG_LIBS` can point to a temporary directory of shared libraries.

## Release provenance and limits

[Vector](https://github.com/vectordotdev/vector/releases/tag/v0.64.0), [Collector Contrib](https://github.com/open-telemetry/opentelemetry-collector-releases/releases/tag/v0.167.0), [Promtail](https://github.com/grafana/loki/releases/tag/v3.5.12), [Alloy](https://github.com/grafana/alloy/releases/tag/v1.23.0) and [vlagent](https://github.com/VictoriaMetrics/VictoriaLogs/releases/tag/v1.56.0) matched the public GitHub release SHA-256 digests. Both Filebeat and Logstash archives matched Elastic's SHA-512 sidecars. The [Fluentd gem](https://rubygems.org/gems/fluentd/versions/1.16.10) matched RubyGems SHA-256 metadata and ran under Ruby 2.6.10. The [Telegraf](https://formulae.brew.sh/formula/telegraf), [rsyslog](https://formulae.brew.sh/formula/rsyslog) and [syslog-ng](https://formulae.brew.sh/formula/syslog-ng) bottles and runtime libraries matched Homebrew SHA-256 metadata.

The [Bindplane Collector](https://github.com/observIQ/bindplane-otel-collector/releases/tag/v1.115.0) archive matched the release SHA-256 digest. The [archived Grafana Agent](https://github.com/grafana/agent/releases/tag/v0.44.2) Linux arm64 archive matched the release checksum. Its macOS arm64 build stopped during CPU detection before loading the configuration. The successful run used Linux kernel 6.12.117 with only loopback networking. The Debian packages matched the SHA-256 values in the Trixie arm64 package index.

The [Fluent Bit Apple package](https://packages.fluentbit.io/macos/fluent-bit-5.2.2-apple.pkg) matched the package repository's CRC64NVME checksum. It reported no installer signature. It was expanded in a private directory with a separate verified libyaml 0.2.7 bottle. These local tests cover the specific versions, configurations and synthetic inputs shown. They leave production TLS deployments, sustained throughput and historical backlogs unmeasured.
