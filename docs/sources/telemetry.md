# Loki and OpenTelemetry log sources

Use the receiver's HTTP base URL in place of `http://127.0.0.1:9428`. Point existing **log** exporters at the paths below. Keep authentication at the receiver or a trusted proxy. Tenant selection alone does not authenticate a sender.

See [sender field precedence](field-precedence.md) for message aliases, resource labels and field overrides on relayed writes.

## Grafana Alloy and Promtail

Alloy's [loki.write](https://grafana.com/docs/alloy/latest/reference/components/loki/loki.write/) can forward an existing pipeline to a tenant with this destination.

```hcl
loki.write "open_vlogs" {
  endpoint {
    url       = "http://127.0.0.1:9428/insert/loki/api/v1/push"
    tenant_id = "7:9"
  }
}
```

Forward the source's logs to `loki.write.open_vlogs.receiver`. Existing Promtail or Grafana Agent configurations use the same URL and tenant.

```yaml
clients:
  - url: http://127.0.0.1:9428/insert/loki/api/v1/push
    tenant_id: "7:9"
```

The endpoint accepts POST with a [Loki push](https://grafana.com/docs/loki/latest/reference/loki-http-api/#ingest-logs) protobuf request compressed as a Snappy **block** or with JSON. Explicit `Content-Encoding: snappy` works for either. Omit the encoding for ordinary JSON and default Snappy protobuf. Explicit `identity` sends raw protobuf. Gzip wraps the JSON or uncompressed protobuf directly. A successful push returns 204.

Try a synthetic event with `"0"` as its timestamp to use receiver time.

```sh
curl --fail-with-body -X POST http://127.0.0.1:9428/insert/loki/api/v1/push \
  -H 'Content-Type: application/json' -H 'X-Scope-OrgID: 7:9' \
  --data-binary '{"streams":[{"stream":{"app":"cart","zone":"west"},"values":[["0","order submitted",{"order_id":"synthetic-81"}]]}]}'
```

- Each tuple carries a Unix timestamp **string**, line and optional metadata object. Send nanoseconds for full precision. Metadata stays outside the stream labels. Ordinary JSON object lines expand into dotted fields by default. Choose `_msg_field=message` if the original object uses `message` instead of `_msg`.
- The [VictoriaLogs sender settings](https://docs.victoriametrics.com/victorialogs/data-ingestion/promtail/) support `disable_message_parsing=1` or `VL-Loki-Disable-Message-Parsing: 1` for preserving the original line. Use `message_fields_prefix=parsed.` or `VL-Loki-Message-Fields-Prefix: parsed.` to namespace JSON fields. The query argument overrides the header, then the server setting. Select `_msg_field=parsed._msg` when prefixing the message. If the parsed object has no chosen message, the standard missing-message fallback applies.
- Labels define the stream unless `_stream_fields` or `VL-Stream-Fields` overrides it. If an attribute shadows a label, the original label stays in the default stream key. Metadata overrides ordinary label fields and parsed JSON overrides metadata.
- `tenant_id` becomes `X-Scope-OrgID`. Accept numeric `account:project` or `account`, with project defaulting to zero. Explicit `AccountID` or `ProjectID` supersedes the Loki tenant, including a proxy's explicit zero. Federated and arbitrary text tenant names are unsupported.
- `/loki/api/v1/push` is a native alias. `/api/prom/push` and `/insert/loki/api/prom/push` additionally accept the earlier `labels` string and `entries` array with `ts` and `line` properties. These aliases are Open VLogs conveniences. The reader API uses LogsQL.

## OpenTelemetry Collector and SDKs

Set the logs endpoint on an existing OTLP/HTTP exporter. Match the exporter component name to the installed Collector distribution. The example assumes the `otlphttp` component.

```yaml
exporters:
  otlphttp/open_vlogs:
    logs_endpoint: http://127.0.0.1:9428/insert/opentelemetry/v1/logs
    headers:
      AccountID: "7"
      ProjectID: "9"
      VL-Stream-Fields: service.name,k8s.namespace.name
      VL-Msg-Field: msg,message,body
      VL-Ignore-Fields: request.authorization
```

Add `otlphttp/open_vlogs` to the logs pipeline's exporters. The signal-specific endpoint includes the entire path. For application SDKs using [OTLP exporter configuration](https://opentelemetry.io/docs/specs/otel/protocol/exporter/), set the logs protocol and endpoint explicitly.

```sh
export OTEL_EXPORTER_OTLP_LOGS_PROTOCOL=http/protobuf
export OTEL_EXPORTER_OTLP_LOGS_ENDPOINT=http://127.0.0.1:9428/insert/opentelemetry/v1/logs
export OTEL_EXPORTER_OTLP_LOGS_HEADERS='AccountID=7,ProjectID=9'
```

The [VictoriaLogs path](https://docs.victoriametrics.com/victorialogs/data-ingestion/opentelemetry/) and aliases `/v1/logs`, `/otlp/v1/logs` and `/insert/otlp/v1/logs` accept [OTLP/HTTP](https://opentelemetry.io/docs/specs/otlp/) POST bodies encoded as `application/x-protobuf` or `application/json`. The optional gRPC listener serves `opentelemetry.proto.collector.logs.v1.LogsService/Export` with the same tenant and `VL-*` metadata. Use `grpc` and the configured gRPC address, without an HTTP signal path. JSON, gRPC and the short aliases extend the HTTP protobuf path checked against VictoriaLogs v1.56.0.

```sh
curl --fail-with-body http://127.0.0.1:9428/v1/logs \
  -H 'Content-Type: application/json' -H 'AccountID: 7' -H 'ProjectID: 9' \
  --data-binary '{"resourceLogs":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"cart"}}]},"scopeLogs":[{"logRecords":[{"severityNumber":9,"body":{"stringValue":"order submitted"},"attributes":[{"key":"order_id","value":{"stringValue":"synthetic-81"}}]}]}]}]}'
```

Both samples can be found with the same request.

```sh
curl -sS --fail-with-body http://127.0.0.1:9428/select/logsql/query \
  -H 'AccountID: 7' -H 'ProjectID: 9' \
  --data-urlencode 'query=order_id:="synthetic-81" | fields _time, _stream, _msg'
```

| OTLP source | Default result | Consistent prefix enabled |
|---|---|---|
| Resource attribute `service.name` | `service.name` | `resource.attribute.service.name` |
| Scope name and version | `scope.name`, `scope.version` | Same |
| Scope attribute `lib.language` | `scope.attributes.lib.language` | `scope.attribute.lib.language` |
| Record attribute `response.code` | `response.code` | `log.attribute.response.code` |
| Scalar or array body | `_msg`, or `body` when an explicit message field list is configured | Same |
| Key-value body property `message` | `message` | `body.message` |
| Trace and span IDs | `trace_id` and `span_id` in lowercase hexadecimal | Same |
| Event name | `event_name` | Same |
| Severity | `severity_number` and `severity_text` with a fallback based on number | Same |

Use prefixed names in selectors and headers when `-opentelemetry.consistentPrefix` is enabled. This avoids ordinary field collisions across attribute sources. Resource attributes and nonempty event name form the default stream. Choose a smaller label set when resource fields vary per request. Key-value bodies expand into fields. Arrays retain JSON structure and byte values use Base64. JSON-looking string bodies remain strings. The event timestamp takes priority over observed time, then the receiver clock. Both protocols ignore embedded `_time` and time-field overrides in favor of wire timestamps.

### Overlapping attribute names

Use [consistent prefixes](https://docs.victoriametrics.com/victorialogs/data-ingestion/opentelemetry/#field-names) when multiple sources can supply the same field. Enable `-opentelemetry.consistentPrefix` at every OTLP receiver, then use `VL-Stream-Fields: resource.attribute.service.name` to group by the resource. In unprefixed mode, both the structured body and log attributes can override a resource attribute. For both OTLP/HTTP and OTLP/gRPC, the last remaining occurrence in sender order wins after message selection. Without a selector, the last of a scalar body and an explicit `_msg` attribute supplies the message. The default stream still uses the resource. An explicit stream selector reads the final visible field. See [message selection and wire order](field-precedence.md#otlp-messages) for examples.

The [four-event collision fixture](../../internal/ingest/testdata/telemetry/collisions.json) was sent as OTLP protobuf to VictoriaLogs v1.56.0 and Open VLogs. The second event supplies `service.name` in the resource (`checkout`), scope (`library`), body (`cart`) and log (`gateway`).

| Setup | Open VLogs | VictoriaLogs v1.56.0 |
| --- | --- | --- |
| Default | Stream label `checkout`, field `gateway` | Same |
| Explicit `service.name` selector | One label `gateway` | Three labels named `service.name` with values `cart`, `checkout` and `gateway` |
| Consistent prefixes, default or explicit resource selector | One resource label `checkout` and all four distinct fields | Same |

The last event intentionally repeats keys **within** a resource and a record. The [OTLP model](https://opentelemetry.io/docs/specs/otel/common/) expects unique attribute names within each collection. Prefixes cannot repair this input. The reference returned repeated JSON names and repeated region labels. Open VLogs stores one name and keeps the last provided value (`east` and `last`). The preview can flag overwritten field names. Rename repeated attributes at the producer if both values matter.

The [comparison](../../internal/ingest/otlp_collisions_test.go) checks exact stream labels and compares ordinary field values using a last-key-wins JSON reader. The offline cases also send OTLP JSON. To repeat with an isolated local reference process, run

```sh
OPEN_VLOGS_TEST_REFERENCE_BINARY=/path/to/victoria-logs-prod \
  go test -run '^TestOTLPCollision' -count=1 ./internal/ingest
```

## Limits and response handling

- The smaller of the global request limit and a positive per-source `-loki.maxRequestSize` or `-opentelemetry.maxRequestSize` applies. Loki validates the decoded Snappy size before allocation. Both OTLP transports limit nesting to 64 levels and bound exceptionally large collections of nested messages. The open-vlogs and ovagent gRPC listeners enforce the smaller request limit on both the received and decompressed message.
- A failed storage commit yields HTTP 503 or gRPC `Unavailable`. Large requests flush incrementally. If a request fails after earlier rows have been persisted, replay may create duplicates. Inspect `X-Open-VLogs-Ingested` and `X-Open-VLogs-Skipped` where available.
- Successful OTLP responses use the request encoding. A single invalid record in a decoded export can return OTLP `partialSuccess` and `rejectedLogRecords`. Check those fields before treating HTTP 200 as acceptance of every record. Invalid encodings, invalid JSON ID lengths and malformed protobuf bodies are rejected. The shared HTTP layer can return plain text on transport, auth or storage failures.
- As in the reference mapping, the receiver does not project schema URLs, dropped-attribute counters, trace flags or Loki's query-time parsed labels into event fields. Distinct opaque stream IDs belong to this database. Do not copy a stream ID between backends.

## Wire evidence

The [fixtures](../../internal/ingest/testdata/telemetry/) contain synthetic records. They use June 1, 2026 timestamps so tests can detect a one-nanosecond difference without depending on wall time. Keep the configured retention window in mind if replaying them on a running server.

| Fixture | Producer |
|---|---|
| `alloy-promtail.pb.snappy` | Grafana `github.com/grafana/loki/pkg/push` `v0.0.0-20250904052457-ce8d70506c5b`, `PushRequest.Marshal` and `github.com/golang/snappy` v1.0.0 block compression. Models the shared Alloy and Promtail wire format. |
| `loki-push.json` | Hand-authored JSON equivalent with an additional region label. |
| `collector.pb`, `collector.json` | OpenTelemetry Collector `plogotlp.ExportRequest` v1.73.0 encoded by `MarshalProto` and `MarshalJSON`. The JSON file has been indented for reading. |
| `otel-go-sdk.pb.gz` | Captured gzip request body from `otlploghttp` v0.24.0 with Go SDK v1.48.0, using a synthetic resource and an in-memory HTTP transport. |

The [Loki tests](../../internal/ingest/loki_test.go) and [OTLP tests](../../internal/ingest/otlp_test.go) check field mappings, malformed requests, compression, tenant precedence, limits, failures and a real gRPC client/server exchange. They use the sender libraries listed above, except for the manually simulated Loki JSON request. The [optional collector suite](clients.md#released-http-and-grpc-clients) also launches Promtail, Alloy and Collector Contrib processes and verifies delivery after a temporary failure.

The [optional reference test](../../internal/ingest/loki_otlp_reference_test.go) replays eight HTTP requests with 22 synthetic events against a temporary loopback instance of a supplied VictoriaLogs binary. It compares status, body, tenant isolation, timestamps, labels and all event fields except the database-specific opaque ID. The test passed with v1.56.0. The local OTLP JSON and gRPC extensions are covered separately.

```sh
go test -race -run '^Test(Loki|OTLP)' ./internal/ingest
OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod \
  go test -count=1 -run '^TestLokiOTLPReferenceCompatibility$' ./internal/ingest
```

```sh
go test -race -run '^(Test|Fuzz)(Loki|OTLP)' ./internal/ingest
```
