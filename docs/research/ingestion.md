# Ingestion compatibility research

Research baseline for [VictoriaLogs](https://victoriametrics.com/products/victorialogs/), [release 1.57.0](https://docs.victoriametrics.com/victorialogs/changelog/) on 2026-12-25. This is a list of integration targets and proposed tests. It does **not** certify the implementation. Every example below is a synthetic fixture. The fixed clock is 2026-12-25 12:00 UTC. Shift dated samples together when testing against a live server with retention enabled.

## Compatibility priorities

1. **Normalize and verify the records.** Keep exact time, message, searchable fields and tenant isolation. Fetch stored rows via `/select/logsql/query` under both the sending tenant and a second tenant. Confirm the actual fields and counts. A 2xx response alone cannot detect a silently dropped batch.
2. **Support the real senders.** Start with the eight external protocol families below. Test compressed and uncompressed input, startup probes, error shapes, partial streams and expected status codes. Exercise both protobuf and JSON where clients send binary data.
3. **Exercise collectors and migration.** Tail files, handle Kubernetes container runtimes, and replay query exports. Verify agent remote write, restart, rotation and buffering separately. Grafana and Perses are query clients. Bindplane sends logs over [OTLP](https://bindplane.com/integrations/victoria-logs).
4. **Separate extensions from compatibility.** Optional extra paths, formats, or permissive input handling should carry separate tests. A protocol-shaped success response for unparsed data is a data loss bug.

## Common record contract

The [data model](https://docs.victoriametrics.com/victorialogs/keyconcepts/) uses flat UTF-8 field names and string values. Join nested object keys with dots. Preserve numbers without binary floating-point round trips, serialize arrays as JSON text, and convert booleans to lowercase strings. Empty values behave like missing fields. Include Unicode, escaped newlines, dotted keys, empty strings, arrays, booleans, integers beyond 2⁵³, and collisions in tests.

[HTTP ingestion options](https://docs.victoriametrics.com/victorialogs/data-ingestion/#http-parameters) apply across transports where appropriate. The query option takes precedence over its case-insensitive header. Read options from the URL and headers even when curl defaults to a form content type. Treat the POST body as log data.

| URL option | Header | Acceptance test |
|---|---|---|
| `_msg_field` | `VL-Msg-Field` | Select the first nonempty candidate in a comma-separated list. Ordinary JSON defaults to `_msg`, then the configurable missing-message value. |
| `_time_field` | `VL-Time-Field` | Select an ordered candidate. Default to `_time`. Missing, zero and `-` use ingestion time. Exercise a malformed nonempty first candidate separately. |
| `_stream_fields` | `VL-Stream-Fields` | Use available nonempty members of the configured field set, keeping label values searchable. With no explicit fields, respect protocol defaults. For JSON, validate a supplied `_stream` against the row, otherwise use `{}`. |
| `ignore_fields` | `VL-Ignore-Fields` | Drop exact keys and terminal-star prefixes. Verify ignored secrets never reach stored rows or labels. |
| `decolorize_fields` | `VL-Decolorize-Fields` | Strip ANSI color codes only on matching keys or prefixes. |
| `extra_fields` | `VL-Extra-Fields` | Apply comma-separated `name=value` overrides to every row, including collisions with existing fields. |
| `preserve_json_keys` | `VL-Preserve-JSON-Keys` | Preserve a designated subtree as JSON text, including nested dotted paths. |
| `debug=1` | `VL-Debug: 1` | Inspect parsed data without storing it. The reference writes diagnostics and counts the dropped rows. Avoid leaking payloads and credentials into normal logs. |

- [Time](https://docs.victoriametrics.com/victorialogs/keyconcepts/#time-field) accepts RFC3339 and ISO 8601, including a space separator, offsets, local zone when absent and up to nine fractional digits. Infer Unix seconds, milliseconds, microseconds or nanoseconds. Compare `1798200000.123456789` and `1798200000123456789` to `2026-12-25T12:00:00.123456789Z`. Keep event time distinct from receipt time.
- [Tenants](https://docs.victoriametrics.com/victorialogs/#multitenancy) use two independent unsigned 32-bit headers, `AccountID` and `ProjectID`, each defaulting to zero. Reject malformed and overflowing IDs. Header routing alone does not authenticate a sender. Keep endpoints private or use a trusted authenticating gateway that sets tenant identity.
- [Streams](https://docs.victoriametrics.com/victorialogs/keyconcepts/#stream-fields) represent stable sources. Test matching `_stream` and mismatched labels on export/reimport, label escaping, input order independence and stable `_stream_id`. Per-event trace or user IDs belong in ordinary fields.
- [Flags](https://docs.victoriametrics.com/victorialogs/#list-of-command-line-flags) and [hard limits](https://docs.victoriametrics.com/victorialogs/faq/#how-many-fields-a-single-log-entry-may-contain) distinguish default limits of 262,144 bytes per line including LF and 1,000 fields from ceilings of 2 MB per row, 2,000 fields and 128 bytes per field name. Loki, Datadog, OTLP, Splunk and native request limits default to 64 MiB. Bound decompressed input. Stream JSON lines and bulk records incrementally.
- [Release history](https://docs.victoriametrics.com/victorialogs/changelog/) covers zstd on HTTP ingestion, charset-bearing media types, partial invalid batches, oversized lines, and clients sending missing tags. Track received bytes, accepted rows, dropped rows by reason, per-route errors and duration, and new streams. Test retries after backpressure and failed durable writes.

## JSON line and Elasticsearch bulk

[JSON stream](https://docs.victoriametrics.com/victorialogs/data-ingestion/#json-stream-api) uses `POST /insert/jsonline`. Send newline-delimited JSON objects. Exercise a single record without trailing LF, CRLF, blank lines, split UTF-8 chunks, malformed lines followed by good records, and gzip or zstd. Invalid JSON increments the error counter and parsing continues.

```jsonl
{"date":"2026-12-25T13:00:00.123456789+01:00","stream":"stdout","log":"cart loaded","kubernetes":{"pod_name":"checkout-3"},"elapsed_ms":12}
{"date":"0","stream":"stderr","log":"cart failed","retry":false}
```

Use `?_msg_field=log&_time_field=date&_stream_fields=stream`. Expect the first row at 12:00 UTC plus 123456789 ns, message `cart loaded`, stream `{stream="stdout"}`, `kubernetes.pod_name=checkout-3` and `elapsed_ms="12"`. The second row uses receipt time with `retry="false"`.

[Bulk](https://docs.victoriametrics.com/victorialogs/data-ingestion/#elasticsearch-bulk-api) uses `/insert/elasticsearch/_bulk`. The [sender format](https://www.elastic.co/docs/api/elasticsearch/operation/operation-bulk) alternates action metadata and JSON source lines, each terminated by LF. Exercise `application/x-ndjson`, JSON, gzip and compatibility parameters. Support `create` and `index` writes. A malformed pair stops processing at the first failure. Check that earlier valid rows remain visible and later rows do not appear. Do not interpret update or delete operations as logs.

```jsonl
{"create":{"_index":"filebeat-8"}}
{"@timestamp":"2026-12-25T12:00:00.500Z","message":"read queued","host":{"name":"node4"},"log":{"file":{"path":"/srv/app.log"},"offset":420}}
{"index":{"_index":"gateway"}}
{"@timestamp":"2026-12-25T12:00:01Z","message":"write complete","host":{"name":"node5"}}
```

Map `message` and `@timestamp` with `host.name,log.file.path` as stream fields. The second stream contains just the host. Return ordered per-operation results with successful statuses and the aggregate errors flag. Check version discovery and GET/HEAD probes before POST. The [Filebeat guide](https://docs.victoriametrics.com/victorialogs/data-ingestion/filebeat/) documents version negotiation and `allow_older_versions`. The reference advertises 8.9.0 by default. Verify product headers, health, template, lifecycle and rollup probes against actual clients before claiming plugin compatibility. This interface covers incoming log writes, not Elasticsearch search or index management.

### Producer fixtures

Each row describes actual output settings to simulate. Use the three mapping options from the common contract. Field names are case-sensitive.

| Producer | Transport | Message | Time | Stream candidates and notes |
|---|---|---|---|---|
| [Fluent Bit](https://docs.victoriametrics.com/victorialogs/data-ingestion/fluentbit/) | HTTP json_lines | log | date | stream, ISO 8601, optional gzip |
| [Fluentd](https://docs.victoriametrics.com/victorialogs/data-ingestion/fluentd/) | HTTP | log | time | path, set mapping by headers |
| [Filebeat](https://docs.victoriametrics.com/victorialogs/data-ingestion/filebeat/) | Bulk | message | @timestamp | host.hostname or host.name, log.file.path |
| [Logstash](https://docs.victoriametrics.com/victorialogs/data-ingestion/logstash/) | Bulk or HTTP JSON | message | @timestamp | host.name or host.ip, process.name |
| [Vector](https://docs.victoriametrics.com/victorialogs/data-ingestion/vector/) | Bulk v8 or HTTP newline framing | message | timestamp | host, container_name, gzip |
| [Telegraf](https://docs.victoriametrics.com/victorialogs/data-ingestion/telegraf/) | Bulk | tail.value | @timestamp | tag.log_source, tag.metric_type |
| [Telegraf](https://docs.victoriametrics.com/victorialogs/data-ingestion/telegraf/) | HTTP nonbatch | fields.message or fields.value | timestamp | tags.log_source, tags.metric_type. Separate URL options with `&`. |
| [OpenShift ClusterLogForwarder](https://docs.victoriametrics.com/victorialogs/data-ingestion/openshift/) | Bulk 6.4.2+ or HTTP NDJSON 6.5.0+ | msg,_msg,message | source-dependent | [Versioned manifests and wire checks](../sources/openshift.md) for stable pod metadata |
| [OTel Collector ES exporter](https://docs.victoriametrics.com/victorialogs/data-ingestion/opentelemetry/#elasticsearch) | Bulk | Body | exporter-dependent | resource attributes if present |

## Loki push

[Promtail, Grafana Agent and Alloy](https://docs.victoriametrics.com/victorialogs/data-ingestion/promtail/) use `POST /insert/loki/api/v1/push`. Test the [default sender](https://grafana.com/docs/loki/latest/reference/loki-http-api/#ingest-logs) with Snappy block-compressed PushRequest protobuf and `application/x-protobuf`. Also send JSON, including gzip and charset parameters. Success is **204** with no body. Test the `/insert/ready` health check.

```json
{"streams":[{"stream":{"job":"edge","instance":"r7"},"values":[["1798200000123456789","socket reset",{"trace_id":"t7"}],["1798200000123456790","{\"status\":503,\"reason\":\"busy\"}"]]}]}
```

Labels become the default stream. Structured metadata belongs to its entry only. Verify one-nanosecond ordering. Parse JSON in lines by default, including trailing whitespace. Respect `disable_message_parsing` / `VL-Loki-Disable-Message-Parsing` and `message_fields_prefix` / `VL-Loki-Message-Fields-Prefix`. The transport timestamp takes precedence over an inner `_time`. Test protobuf labels containing escaped quotes, whitespace and commas. Test `X-Scope-OrgID: 12:34` from client `tenant_id`.

## OpenTelemetry logs

[OTLP/HTTP](https://docs.victoriametrics.com/victorialogs/data-ingestion/opentelemetry/) uses `POST /insert/opentelemetry/v1/logs` from SDKs or collectors. Test binary `ExportLogsServiceRequest` with gzip and uncompressed data first. The [OTLP specification](https://opentelemetry.io/docs/specs/otlp/) also defines JSON with decimal-string 64-bit integers and hexadecimal IDs. The VictoriaLogs guide uses JSON for readability. Verify actual JSON support separately. A conforming successful sender response uses HTTP 200 and a same-format `ExportLogsServiceResponse`. Exercise partial-success rejected counts.

```json
{"resourceLogs":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"risk"}}]},"scopeLogs":[{"scope":{"name":"audit","version":"2"},"logRecords":[{"timeUnixNano":"1798200000123456789","body":{"stringValue":"transfer held"},"severityNumber":13,"severityText":"WARN","attributes":[{"key":"attempt","value":{"intValue":"2"}}],"traceId":"112233445566778899aabbccddeeff00","spanId":"0011223344556677"}]}]}]}
```

Expect a stream containing `service.name=risk`, message `transfer held`, `scope.name`, `scope.version`, `attempt="2"`, `trace_id`, `span_id`, `severity_number="13"` and `severity_text=WARN`. Check [observed time fallback](https://opentelemetry.io/docs/specs/otel/logs/data-model/#field-observedtimestamp), every AnyValue type, multiple resources and scopes, key-value bodies and optional event names. Default attributes are unprefixed except `scope.attributes.*`. Consistent-prefix mode uses `resource.attribute.*`, `scope.attribute.*`, `log.attribute.*`, and `body.*`. Overriding the message field can keep the original text under `body`. Do not route metrics or traces here.

## Datadog Logs

[Datadog Agent](https://docs.victoriametrics.com/victorialogs/data-ingestion/datadog-agent/) appends its own routes. Support `GET /api/v1/validate` returning [validity JSON](https://docs.datadoghq.com/api/latest/authentication/validate-api-key/) and `POST /api/v2/logs`, both with and without the `/insert/datadog` prefix. The [logs API](https://docs.datadoghq.com/api/latest/logs/send-logs/) expects **202** and `{}` for accepted input. Test identity, gzip, deflate, zstd and a batch containing mixed timestamps.

```json
[{"message":"cache refresh","hostname":"edge4","service":"dns","ddsource":"go","ddtags":"env:test,canary","timestamp":1798200000123},{"message":{"message":"handler finished","lambda":{"request_id":"req2"}},"service":"function"}]
```

Check `message` as both text and a serverless object. Split tags without losing a colon in the value, and assign `no_label_value` to a standalone tag. Keep [Lambda metadata and nested event time](../sources/lambda.md). The second item must not inherit the first timestamp. Exercise configurable stream and ignore fields.

## Splunk HEC

[VictoriaLogs HEC](https://docs.victoriametrics.com/victorialogs/data-ingestion/splunk/) accepts `POST /services/collector/event`, the optional `/1.0` suffix, and both forms under `/insert/splunk`. Send [batched event envelopes](https://help.splunk.com/en/splunk-enterprise/get-data-in/get-started-with-getting-data-in/9.4/get-data-with-http-event-collector/format-events-for-http-event-collector), including adjacent JSON objects, with no enclosing array. Check a [successful HEC response](https://help.splunk.com/en/data-management/collect-http-event-data/use-hec-in-splunk-enterprise/set-up-and-use-http-event-collector-in-splunk-web) containing `text=Success` and numeric `code=0`.

```jsonl
{"time":1798200000.125,"host":"node9","source":"docker","sourcetype":"container","event":{"line":"started","source":"stdout","tag":"api"}}
{"time":1798200001,"host":"node9","source":"cron","event":"finished","fields":{"exit":0}}
```

Use fractional epoch seconds from `time`. Resolve `event`, `event.log`, `event.line`, then `event.message`. Default stream fields are `host,source,sourcetype`. Keep the inner `event.source` distinct from outer `source`. Test Docker-style metadata and its connectivity probe. Raw HEC and indexer acknowledgements are separate sender capabilities.

## systemd journal export

The [configured base](https://docs.victoriametrics.com/victorialogs/data-ingestion/journald/) is `/insert/journald`. The [systemd receiver](https://www.freedesktop.org/software/systemd/man/latest/systemd-journal-remote.service.html) accepts `POST /upload` with `application/vnd.fdo.journal`, yielding `/insert/journald/upload`. Test chunked HTTP and [compression negotiation](https://www.freedesktop.org/software/systemd/man/latest/journal-upload.conf.html). This [binary-safe export format](https://systemd.io/JOURNAL_EXPORT_FORMATS/) differs from journalctl JSON.

```text
__REALTIME_TIMESTAMP=1798200000123456
_MACHINE_ID=0123456789abcdef0123456789abcdef
_HOSTNAME=node8
_SYSTEMD_UNIT=cache.service
PRIORITY=3
MESSAGE=cache exhausted

```

A blank line terminates each record. For multiline values, send the key followed by LF, a little-endian uint64 byte length, exactly that many bytes and LF. Exercise short reads, repeated fields, embedded LF and oversized lengths. Extract microseconds from `__REALTIME_TIMESTAMP`, `_msg` from `MESSAGE`, and level from `PRIORITY`. Group on machine, host and unit fields above. Double-underscore entry metadata is optional. Check remote IP capture, tenant defaults, and header overrides on newer agents.

## Syslog

[Syslog, rsyslog and syslog-ng](https://docs.victoriametrics.com/victorialogs/data-ingestion/syslog/) use configured TCP, UDP, Unix stream or Unix datagram listeners. Exercise multiple LF-delimited messages in one packet and a line split across TCP reads. [Octet-counted frames](https://www.rfc-editor.org/info/rfc6587/) are worth testing separately. Configure timezone, receipt-time override, per-listener tenant, fields, remote IP, compression (gzip, deflate, zstd), TLS and optional client certificates.

```text
<35>Dec 25 12:00:00 gate sshd[88]: login rejected
<165>1 2026-12-25T12:00:00.125Z gate api 55 EVT [req@123 id="xyz"] slow handler
<134>1 2026-12-25T12:00:01Z gate fw 22 - - CEF:0|Example|Filter|1|42|Denied|6|src=192.0.2.3 msg=access denied
<134>1 2026-12-25T12:00:02Z gate api 55 - - @cee: {"operation":"sync","ok":true}
```

Check RFC3164 year rollover and timezone, RFC5424 nil markers, escaping and multiple structured-data elements. Map `hostname,app_name,proc_id` to the default stream, `msg_id` and `req@123.id` to fields, and populate `format`, `priority`, `facility`, `facility_keyword`, `severity` and `level`. For PRI 35 expect facility 4 and severity 3. Parse CEE JSON and CEF headers plus `cef.extension.*`. CEF adds `cef.device_vendor`, `cef.device_product` and `cef.device_event_class_id` to the stream.

## Collector and migration checks

[Agent remote write](https://docs.victoriametrics.com/victorialogs/vlagent/#remote-write-format) supports zstd-compressed JSON lines via `-remoteWrite.format=jsonline`. The default native binary path is `/insert/native` with tenant headers. Mixed tenants use `/insert/multitenant/native`. The public setup guide does not specify the binary framing. Test these endpoints with a real sender before advertising native compatibility. Cluster `/internal/rpc/insert` is a different transport.

[File collection](https://docs.victoriametrics.com/victorialogs/vlagent/#collect-logs-from-files) defaults to file and hostname labels. [Kubernetes collection](https://docs.victoriametrics.com/victorialogs/vlagent/#kubernetes-collector-configuration) uses `kubernetes.container_name`, `kubernetes.pod_name` and `kubernetes.pod_namespace`. Simulate CRI partial and full messages, Docker JSON lines, pod labels, include/exclude filters, rotation, persisted read checkpoints, disk buffering during outage, independent replication to multiple destinations and recovery. Both collectors detect `message,msg,log` and `time,timestamp,ts`. Identical times in a single source are ordered by one-nanosecond increments.

A useful end-to-end migration check is to export a bounded tenant query as JSON lines, ingest it into a fresh tenant, and compare the multiset of message, timestamp, stream labels and ordinary fields. Test missing labels separately. Equal counts alone would miss field corruption.
