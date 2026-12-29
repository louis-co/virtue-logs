# HTTP log senders

Use these examples against a local Open VLogs server. All records below are synthetic. Replace the loopback address with a reachable private endpoint when configuring a separate collector. Set `AccountID` and `ProjectID` on both writes and queries when using a non-default tenant. Client-provided tenant IDs are routing information. Restrict who can set them at the authenticated gateway.

See [how the receiver picks a timestamp](field-precedence.md#json-lines-and-elasticsearch-bulk) when the configured field is missing or invalid. See [JSON ingestion benchmarks](json-performance.md) for memory limits, cache behavior and repeatable performance checks.

## Send five test events

Each command prints the response headers. Look for `X-Open-VLogs-Ingested` and `X-Open-VLogs-Skipped`. All samples use receipt time so they stay within retention.

```sh
base=http://127.0.0.1:9428

# Two Fluent Bit-style records
curl -fsiS -H 'Content-Type: application/x-ndjson' --data-binary @- \
  "$base/insert/jsonline?_msg_field=log&_time_field=date&_stream_fields=stream&extra_fields=demo=json-senders" <<'LOGS'
{"date":"0","stream":"stdout","log":"cart loaded","elapsed_ms":12}
{"date":"0","stream":"stderr","log":"cart failed","retry":false}
LOGS

# Filebeat-style action and document, compressed
printf '%s\n' '{"create":{"_index":"filebeat"}}' \
  '{"@timestamp":0,"message":"read queued","host":{"name":"node4"},"log":{"file":{"path":"/srv/app.log"}}}' |
  gzip -c | curl -fsiS -H 'Content-Type: application/x-ndjson' \
    -H 'Content-Encoding: gzip' --data-binary @- \
    "$base/insert/elasticsearch/_bulk?_msg_field=message&_time_field=@timestamp&_stream_fields=host.name,log.file.path&extra_fields=demo=json-senders"

# Datadog Agent batch
curl -fsiS -H 'Content-Type: application/json' --data-binary \
  '[{"message":"cache refresh","hostname":"edge4","service":"dns","ddsource":"go","ddtags":"env:test,canary"}]' \
  "$base/api/v2/logs?_stream_fields=hostname,service&extra_fields=demo=json-senders"

# Docker-style Splunk HEC event
curl -fsiS -H 'Content-Type: application/json' --data-binary \
  '{"host":"node9","source":"docker","sourcetype":"container","event":{"line":"started","source":"stdout","tag":"api"}}' \
  "$base/services/collector/event?extra_fields=demo=json-senders"

curl -fsS --data-urlencode 'query=demo:="json-senders"' "$base/select/logsql/query"
```

A fresh tenant should return five matching rows in any order. Check that `elapsed_ms` is the string `12`, `retry` is `false`, the file path is searchable as `log.file.path`, `canary` has the value `no_label_value`, and `event.source` remains distinct from `source`. Replaying the example deliberately appends five more rows.

## Check a JSON Lines receipt

A mixed upload to `/insert/jsonline` keeps valid events on both sides of a malformed line. If at least one line succeeds, expect HTTP 200 and inspect **both** count headers. For mixed uploads, `X-Open-VLogs-First-Invalid` gives the first invalid line number (starting at 1) and a short reason without its contents. A body containing only malformed records returns 400. On a local server, even a 200 with zero ingested rows is possible when every timestamp falls outside the ingestion window. Check the [time limits and durability mode](../operations.md) before importing historical data.

Keep the source until you reconcile the rows. Counts do not identify individual events. Replaying a whole request after partial success, a timeout or a later write failure can duplicate earlier commits. Use a stable event ID to find missing events and resend only those. The server does not deduplicate by ID.

## Choose a sender

| Sender | Destination | Configuration |
|---|---|---|
| Fluent Bit | `/insert/jsonline` | HTTP output with `Format json_lines`, `Json_date_format iso8601` and `?_msg_field=log&_time_field=date&_stream_fields=stream` |
| Fluentd | `/insert/jsonline` | HTTP output with `VL-Msg-Field: log`, `VL-Time-Field: time` and `VL-Stream-Fields: path` |
| Filebeat | `/insert/elasticsearch/` | Elasticsearch output. The example below handles startup discovery. |
| Logstash | `/insert/elasticsearch/` or `/insert/jsonline` | Use `message`, `@timestamp` and `host.name,process.name` |
| Vector | `/insert/elasticsearch/` or `/insert/jsonline` | Use `message`, `timestamp` and `host,container_name`. For HTTP choose newline-delimited JSON. |
| Telegraf | `/insert/elasticsearch/` | For a tail input try `tail.value`, `@timestamp` and `tag.log_source,tag.metric_type` |
| Telegraf | `/insert/jsonline` | Disable batch format. Try `fields.message,fields.value`, `timestamp` and `tags.log_source,tags.metric_type`. |
| [OpenShift ClusterLogForwarder](openshift.md) | `/insert/elasticsearch` or `/insert/jsonline` | Use `VL-Msg-Field: msg,_msg,message`. In the current `observability.openshift.io/v1` manifest set `http.format: ndjson`. |
| OpenTelemetry Elasticsearch exporter | `/insert/elasticsearch` | Map the exporter’s actual fields, e.g. `VL-Msg-Field: Body`. Native OTLP uses the separate `/insert/opentelemetry/v1/logs` route. |
| journalctl | `/insert/jsonline` | Pipe `journalctl -o json` with `?_msg_field=MESSAGE&_time_field=__REALTIME_TIMESTAMP&_stream_fields=_SYSTEMD_UNIT`. Journal export has its own binary route. |
| vlagent | `/insert/jsonline` | Set `-remoteWrite.format=jsonline` to send zstd-compressed NDJSON. |
| Datadog Agent | `/api/v2/logs` | Point `logs_config.logs_dd_url` at the server base and enable HTTP. The agent appends its API path. |
| Docker Splunk driver | `/services/collector/event` | Set `splunk-url` to the server base. HEC event and health requests are accepted with or without the `/insert/splunk` prefix. |

### Filebeat

```yaml
output.elasticsearch:
  hosts: ["http://127.0.0.1:9428/insert/elasticsearch/"]
  allow_older_versions: true
  compression_level: 1
  parameters:
    _msg_field: message
    _time_field: "@timestamp"
    _stream_fields: host.name,log.file.path
setup.ilm.enabled: false
setup.template.enabled: false
```

The version probe advertises `8.9.0` by default. Select `host.hostname` if that is what the producer sends. Use the collector to perform transformations before sending.

### Vector HTTP sink

```yaml
sources:
  example:
    type: stdin
sinks:
  vlogs:
    inputs: [example]
    type: http
    uri: "http://127.0.0.1:9428/insert/jsonline?_msg_field=message&_time_field=timestamp&_stream_fields=host"
    compression: gzip
    method: post
    framing:
      method: newline_delimited
    encoding:
      codec: json
    healthcheck:
      enabled: false
```

### Raw HEC extension

```sh
printf '%s\n' 'worker ready' 'worker stopped' |
  curl -fsiS -H 'X-Splunk-Request-Channel: 21f67f7d-04d8-48ae-8c48-08f33d79a99c' \
    --data-binary @- \
    'http://127.0.0.1:9428/services/collector/raw?host=node1&source=worker&index=demo'
```

Use `X-Splunk-Request-Channel` or the `channel` query parameter. Each nonempty line becomes a literal message. Optional `host`, `source`, `sourcetype`, `index` and `time` apply to all lines.

### Optional HEC indexer acknowledgements

Open VLogs can accept the [Splunk acknowledgement protocol](https://help.splunk.com/en/splunk-enterprise/get-data-in/collect-http-event-data/about-http-event-collector-indexer-acknowledgment) on a standalone receiver with local storage. This extension is **off by default**. VictoriaLogs v1.56.0 returned the usual event response without an ID and rejected the polling route in our [reference test](../../internal/ingest/splunk_ack_test.go).

Enabling it affects all HEC event and raw requests on this receiver. Give each sender a distinct GUID via `X-Splunk-Request-Channel` or `?channel=`. Use exactly one of these methods. Write and poll through the same server, with the same channel, effective tenant and credentials. A channel is a correlation key. Configure [authentication and TLS](../operations.md#authentication-and-isolation) before accepting traffic from other hosts.

For a local test, start a fresh server with

```sh
go run ./cmd/open-vlogs -demo.disable -storageDataPath="$(mktemp -d)" \
  -httpListenAddr=127.0.0.1:9428 -splunk.enableACK
```

From another terminal, send one event and use Python 3 to extract its numeric `ackId`. The first poll should show `true` and the second should show `false`.

```sh
base=http://127.0.0.1:9428/services/collector
channel=$(python3 -c 'import uuid; print(uuid.uuid4())')
reply=$(curl -fsS -H "X-Splunk-Request-Channel: $channel" \
  -H 'Content-Type: application/json' --data-binary '{"event":"order queued","host":"queue-1"}' \
  "$base/event")
id=$(printf '%s' "$reply" | python3 -c 'import sys,json; print(json.load(sys.stdin)["ackId"])')
for attempt in 1 2; do
  curl -fsS -H "X-Splunk-Request-Channel: $channel" -H 'Content-Type: application/json' \
    --data-binary "{\"acks\":[$id]}" "$base/ack"
done
```

- **Confirmation.** The receiver issues an ID after all storage batches complete their synchronous local writes, including the write-ahead log sync. An out-of-window event rejects the affected batch. Invalid, skipped, empty, debug or failed requests do not receive an ID. Earlier batches or days can persist after an error. Retries can duplicate events.
- **Polling.** POST to `/services/collector/ack` or `/insert/splunk/services/collector/ack` with one `acks` array of 1 to 1,024 unsigned integers. The decoded poll limit is 64 KiB or a lower applicable request limit. The first matching poll consumes a confirmation. Unknown, expired, already claimed or differently scoped IDs return `false`. A lost polling response or process restart can lose the confirmation even when the logs remain stored.
- **Bounds.** `-splunk.ackMaxPending` defaults to 100,000 reservations and unclaimed receipts combined. The maximum is 1,000,000. At capacity the receiver returns HTTP 503 with HEC code 9 before ingesting another request. `-splunk.ackTTL` defaults to 10 minutes from commit. Expired receipts are reclaimed on the next reservation or poll. Zero selects the default for either flag.
- **Scope.** This confirms local storage only. It gives no replication or exactly-once delivery guarantee. The feature is unavailable on the relay, preview decoder, custom sinks and cluster gateway. See the [tested Vector configuration](../../tests/senders/config/vector-splunk-ack.yaml) and [client checks](clients.md).

## What the adapters guarantee

- **JSON lines** accepts POST, parses records incrementally, and recovers at the next line after malformed or oversized input. A nonempty batch with no valid rows returns 400. Mixed batches return 200, with skipped rows counted. JSON arrays require a protocol-specific route.
- **Bulk** accepts POST or PUT with alternating `create` or `index` metadata and document lines. The first invalid pair stops parsing. Earlier writes may persist, so retry only the unsent suffix when possible. Success returns a create status of 201 per document, including `index` actions. Startup probes include version, license, health, nodes, rollup, templates, lifecycle policy and pipelines. Setup replies are compatibility responses. They do not install Elasticsearch templates, pipelines or lifecycle policies. Index names and IDs do not deduplicate, route or mutate stored rows. `/insert/opensearch/_bulk`, `/_bulk` and a one-segment index before `/_bulk` under either configured prefix are additional aliases.
- **Datadog** accepts arrays at `/api/v2/logs` and `/insert/datadog/api/v2/logs`, returning 202 and `{}`. The Agent also POSTs `{}` to check connectivity before sending data. It receives 202 and stores no rows. Nonempty objects outside arrays are rejected. Use integer epoch milliseconds in `timestamp`, the [Lambda extension’s](lambda.md) `message.timestamp`, or `DD-Message-Timestamp`, in that order. Missing event times fall back to the header or receipt time. A serverless `message` object maps its nested message, status and scalar Lambda metadata. Ordinary agent labels must be strings. If a tag collides with a top-level label, the explicit label wins. The matching `/api/v1/validate` routes answer the local agent probe with `{"valid":true}`. This does not authenticate a Datadog API key or forward it to Datadog.
- **Splunk** accepts adjacent JSON objects at `/services/collector/event`, `/services/collector/event/1.0` and the collector base. The same routes accept the `/insert/splunk` prefix. Use `time` for fractional epoch seconds. Message candidates in order are `event`, `event.log`, `event.line` and `event.message`, followed by `_msg`, `message`, `msg` and `log` under `event.line` for Docker JSON envelopes. Explicit message settings replace that list. The [Docker connection probe](clients.md#docker-splunk-logging-driver) requires HTTP 200 on OPTIONS before logging begins. The stream uses `host,source,sourcetype`. By default a valid envelope with an invalid timestamp is skipped and counted. A malformed envelope returns 400. Earlier valid events may persist. Health probes return HEC code 17 when a sink is configured. Raw input uses line breaks only. [Indexer acknowledgements](#optional-hec-indexer-acknowledgements) require explicit configuration. Splunk parsing rules are outside this adapter.
- **Failure handling** delays success until the sink accepts the last batch. A sink failure returns 503, and earlier committed batches can be present after a retry. The default decoded request limit for Datadog and HEC is 64 MiB. Normal JSON lines and bulk use a per-line limit of 262,144 bytes including LF. To test field mapping without persistence, use `debug=1` with synthetic data only.

## Reproduce the checks

The [sender fixtures](../../internal/ingest/testdata/json-senders.json) are modeled after [documented collector settings](../research/ingestion.md). They exercise the HTTP wire and expected rows. The tests simulate sender behavior without running vendor agents.

```sh
go test -count=1 -run '^Test(JSON|Elastic|Datadog|Splunk)' ./internal/ingest
```

The optional test starts a supplied local VictoriaLogs executable with a temporary data directory and a loopback-only listener. It submits each fixture, checks the HTTP status, queries the stored row and compares all fields except the opaque database-specific `_stream_id`. It stops the process and removes test data afterwards. The comparison was exercised against VictoriaLogs v1.56.0. It downloads nothing.

```sh
OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod \
  go test -count=1 -run '^TestJSONReferenceCompatibility$' -v ./internal/ingest
```
