# AI application and coding agent logs

Use the [VictoriaLogs OTLP logs endpoint](https://docs.victoriametrics.com/victorialogs/data-ingestion/opentelemetry/) for an application that already emits OpenTelemetry log records. A logs exporter can send events with trace and span IDs. It cannot turn spans or metrics into log records.

For a local receiver and an SDK that honors the [standard exporter settings](https://opentelemetry.io/docs/specs/otel/protocol/exporter/), set the full signal path and tenant headers.

```sh
export OTEL_EXPORTER_OTLP_LOGS_PROTOCOL=http/protobuf
export OTEL_EXPORTER_OTLP_LOGS_ENDPOINT=http://127.0.0.1:9428/insert/opentelemetry/v1/logs
export OTEL_EXPORTER_OTLP_LOGS_HEADERS='AccountID=7,ProjectID=9'
```

For SDKs that require gRPC, Open VLogs offers an optional [OTLP gRPC listener](telemetry.md#opentelemetry-collector-and-sdks). VictoriaLogs v1.57.0 provides the HTTP reference for this comparison. The drill sends each batch directly to each server without a Collector.

Keep prompt, completion, tool input and output recording disabled unless the data is safe to retain. Even error text can contain private content. Authenticate senders separately from routing their tenant headers.

## Query the events

[VictoriaMetrics' AI observability guides](https://docs.victoriametrics.com/ai-tools/#ai-observability) cover [application instrumentation](https://victoriametrics.com/blog/ai-agents-observability/) and [coding tools](https://victoriametrics.com/blog/vibe-coding-observability/). The [synthetic producer](../../tests/genai/producer_test.go) models a subset of those event schemas. Each filter below selects one fixture per populated tenant with the default [field mapping](telemetry.md#opentelemetry-collector-and-sdks).

| Modeled event and source | LogsQL filter exercised by the drill |
| --- | --- |
| [GenAI inference details](https://github.com/open-telemetry/semantic-conventions-genai/blob/56cac97c800e7b669d0328098cf036583083690d/docs/gen-ai/registry/events/gen_ai.client.inference.operation.details.md) | `gen_ai.usage.input_tokens:="327" AND gen_ai.provider.name:="synthetic"` |
| [GenAI inference exception](https://github.com/open-telemetry/semantic-conventions-genai/blob/56cac97c800e7b669d0328098cf036583083690d/docs/gen-ai/registry/events/gen_ai.client.inference.exception.md) | `error.type:="TimeoutError" AND retry.exhausted:="true"` |
| [Claude Code API response](https://code.claude.com/docs/en/monitoring-usage#api-request-event) | `event.name:="api_request" AND cache_read_tokens:="1024"` |
| [Codex API failure](https://github.com/openai/codex/blob/f8cc658d4616a071489aa0d2d67a04b57cb20412/codex-rs/otel/src/events/session_telemetry.rs) | `http.response.status_code:="429" AND attempt:="2"` |
| [Gemini CLI tool call](https://geminicli.com/docs/cli/telemetry/#gemini_clitool_call) | `function_name:="read_file" AND success:="true"` |

The SDK sets the wire event name explicitly. For example, the Claude fixture stores `event_name=claude_code.api_request` alongside the record attribute `event.name=api_request`. Real producers can supply different names, attributes or types. The GenAI conventions are in development. The retry map and tenant marker are fixture additions. Nested maps such as `retry` produce dotted fields, while arrays such as `gen_ai.input.messages` retain JSON structure in a single field.

## Repeat the local comparison

From the repository root, point the [runner](../../tests/genai/run.sh) at a local Go toolchain compatible with this checkout and an official VictoriaLogs v1.57.0 executable. The verified run used Go 1.26.12.

```sh
OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod \
  tests/genai/run.sh
```

The [separate Go module](../../tests/genai/go.mod) pins the OpenTelemetry Go log SDK v1.48.0 and the HTTP and gRPC log exporters v0.24.0. The runner builds the current Open VLogs binary and test in temporary caches, reading existing Go download archives first and fetching missing pinned dependencies from the public Go proxy. It clears inherited telemetry settings and uses ephemeral IPv4 loopback ports and disposable stores. The drill requires no credentials, account, model, agent CLI, or external telemetry destination.

The [comparison](../../tests/genai/parity_test.go) checks the reference release, sends five events to each of `7:9` and `7:10`, flushes storage and queries both projects. It also requires `8:9` and `0:0` to remain empty. The same ten events go to VictoriaLogs over gzip HTTP/protobuf and to separate Open VLogs stores over gzip HTTP/protobuf and gRPC. **Both Open VLogs runs passed** against the v1.57.0 HTTP rows.

Checks cover the default stream, resource and scope, Unicode messages, nested attributes, token counts, error metadata, severity, trace and span IDs and event timestamps spaced one nanosecond apart. The observed timestamp differs to detect incorrect timestamp selection. Every returned field must agree except the database-specific `_stream_id`, which must be present. Missing, duplicate or extra rows and failed selectors fail the drill.

This verifies released SDK transport and storage of synthetic logs. No vendor application, inference service, billing system, trace pipeline or metrics pipeline was exercised.
