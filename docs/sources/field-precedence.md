# Sender field precedence

## JSON Lines and Elasticsearch bulk

Without a selector, the receiver reads `_time`. A nonempty `_time_field` query parameter or `VL-Time-Field` header replaces that default. The query parameter takes precedence over the header. The receiver parses the first nonempty selected field and uses receipt time if none is present.

For the document `{"_time":"bad","_msg":"hello"}` the result depends on the selector.

| Selector | Result |
| --- | --- |
| None | Invalid timestamp |
| `_time_field=ts` | Accepted with receipt time |
| `_time_field=ts,_time` | Invalid timestamp |

The receiver chooses the timestamp from the document before applying `extra_fields` or `ignore_fields`. For example, with `_time_field=ts` and a document containing `"ts":"2026-06-01T12:00:00Z"`, both options below keep that exact time.

| Additional option | Stored `ts` |
| --- | --- |
| `extra_fields=ts=bad` | `bad` |
| `ignore_fields=ts` | Absent |

If the document omits `ts`, an extra field named `ts` cannot supply the timestamp. If the document supplies an invalid `ts`, ignoring or replacing it cannot repair the event. A later valid candidate also cannot repair it. These rules apply to both packed and ordinary [JSON Lines](json.md) ingestion and to bulk documents.

## Loki messages

Loki JSON and Snappy protobuf pushes use the same per-entry rules. With `_msg_field=message` or `VL-Msg-Field: message`, the following examples assume no explicit `_msg` field.

| Line | Structured metadata | Stored `_msg` | Stored `message` |
| --- | --- | --- | --- |
| `important line` | `message=metadata` | `important line` | `metadata` |
| `{"message":"body"}` | None | `body` | Absent |
| `{"message":"body"}` | `message=metadata` | `metadata` | `body` |
| `{"message":"body"}` with `disable_message_parsing=1` | `message=metadata` | `{"message":"body"}` | `metadata` |

Plain text, malformed JSON and lines with parsing disabled keep their original text. For a parsed object, the receiver tries each selected name in order, checking metadata before the corresponding body field. Only the selected occurrence is consumed. Stream labels do not supply message aliases. A matching label remains in the stream and can be visible under its original name when the body field is consumed. When using `message_fields_prefix=parsed.`, select `parsed.message` for the body field.

When an explicit `_msg` competes with a selected alias, the first message in sender order wins. Labels come first, then structured metadata, then the parsed object. Inside an object, field order matters. The receiver still consumes the selected occurrence. For example, with metadata `_msg=meta`, body `{"message":"json"}` and `_msg_field=message`, the stored message is `meta` and the body field is consumed. Selecting `_msg_field=_msg,message` instead consumes the metadata occurrence and keeps `message=json`.

## OTLP messages

With a message selector, a scalar log body is available as `body`. The receiver searches the selected names in order among scope fields, record fields and the body. Resource labels and request extras cannot supply an alias. The selected occurrence becomes the message before the receiver applies extras.

On both OTLP/HTTP and OTLP/gRPC, when a structured body and log attributes supply the same selected name, the first nonempty occurrence in sender order supplies the message. Open VLogs keeps the last remaining occurrence under the original name. Without a selector the last occurrence is visible. These examples use `_msg_field=job` or gRPC metadata `vl-msg-field: job`, a structured body containing `job=B` and log attributes containing `job=A` and optionally `job=C`.

| Protobuf record order | Stored `_msg` | Stored `job` |
| --- | --- | --- |
| Body B, attribute A | B | A |
| Attribute A, body B | A | B |
| Body B, attributes A and C | B | C |
| Attribute A, body B, attribute C | A | C |
| Attributes A and C, body B | A | B |

A scalar body selected as `body` follows the same rule when an attribute is named `body`. Without a selector, a scalar body and an explicit `_msg` attribute both write to `_msg`. The last occurrence wins. For the five orders above with scalar body B and `_msg` attributes A and C, the messages are **A, B, C, C, B**.

The [wire-order tests](../../internal/ingest/otlp_wire_order_test.go) send hand-built protobuf records to VictoriaLogs v1.57.0 over HTTP and compare query results using a JSON reader that keeps the last value for each name. Open VLogs tests the same bytes over HTTP and gRPC, including gzip on gRPC. OTLP/HTTP JSON respects the order of the record’s `body` and `attributes` properties. The attributes form one array, so a JSON sender cannot place the body between two attributes.

Order means the bytes the receiver gets. A client or relay that decodes and re-encodes protobuf can change that order. To select a source independently of field order, enable consistent prefixes and select `body.job` or `log.attribute.job` explicitly.

For a resource with `job=orig`, a scalar body of `hello` and `_msg_field=job,body` the following outcomes depend on the log attributes and request extras.

| Record attribute | Extra field | Stored `_msg` | Stored `job` | Stored `body` |
| --- | --- | --- | --- | --- |
| None | `job=override` | `hello` | `override` | Absent |
| `job=shadow` | `job=override` | `shadow` | `override` | `hello` |
| `job=shadow` | None | `shadow` | `orig` | `hello` |

Ignored message sources stay excluded. Ignoring `_msg` also suppresses a promoted value. Required tenant fields still take precedence over sender fields and extras.

## Loki and OTLP streams

Given Loki labels or OTLP resource attributes `job=orig` and `zone=eu`, sending `extra_fields=job=override` (or `VL-Extra-Fields: job=override`) replaces the visible job and removes its name from the implicit stream. To group by the replacement value, select it explicitly.

| Request options | Visible `job` | Stored `_stream` |
| --- | --- | --- |
| No override | `orig` | `{job="orig",zone="eu"}` |
| `extra_fields=job=override` | `override` | `{zone="eu"}` |
| `extra_fields=job=override&_stream_fields=job,zone` | `override` | `{job="override",zone="eu"}` |

Both JSON Lines and native v1 relays carry the replacement without recreating the original label. An ordinary OTLP record attribute can still shadow a resource label. For example, if the record supplies `job=shadow` without an override, the receiver keeps the resource stream and shows `job=shadow`. The relay preserves both values by sending `job=orig` and `record.job=shadow` when that name is available.

See [Loki and OpenTelemetry sources](telemetry.md) for complete sender examples.
