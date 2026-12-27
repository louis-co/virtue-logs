# Inspect sample events before writing

Open **Sources**, choose a protocol and paste a small synthetic example or open a UTF-8 text file up to 256 KiB. A local file stays in the tab until you press **Preview** or **Send event**. Both actions send the body to the configured server. Avoid credentials and sensitive records. The terminal command includes the sample in clear or base64-encoded form. Review it before copying.

**Preview** runs a separate receiver with the live parsing options. It has an in-memory output, no persistent sink or debug log, and independent ingest counters. It shows up to ten normalized events, including the selected timestamp, message and stream identity. The response also counts all successfully parsed and skipped records. Local servers flag rows currently outside their retention, backfill or future window. A cluster frontend cannot predict a remote storage node's policy. The response does not predict disk health, connectivity or later retention changes.

- **JSON Lines** and **Elasticsearch bulk** let you choose the message, timestamp, stream and ignored fields. Stream and ignored fields accept comma-separated lists. Recheck the resulting `_stream` and the visible fields after any change.
- **Native v1** takes a flat JSON object and encodes one real binary record in the browser. The example uses `service`, `host` and `region` as stream labels when present. Optional `_time` accepts a UTC string ending in Z with up to nine decimal places or quoted Unix nanoseconds. The default time is when you opened the example. The generated terminal command uses Python 3 to decode the embedded packet.
- **Syslog** runs the default UTC TCP framing and parsing logic. Use a real listener to send the example. The preview does not inherit per-socket options, TLS, transport compression or remote IP.
- **Loki**, **OpenTelemetry**, **Datadog**, **Splunk HEC** and **Journald** use their normal receive handlers. The editable examples use text representations. The [collector tests](clients.md) exercise additional native client payloads.

**Send event** writes the body to the selected tenant and can insert multiple events. It is unavailable for syslog, sample mode or accounts without write access. An accepted row count reports receiver processing. A local time policy can still drop events.

## Inspect from the terminal

The endpoint is available on servers with public ingestion enabled. When access control is configured it requires administrative credentials. It accepts identity-encoded requests on a separate bounded queue. Use the corresponding source's normal content type, tenant headers and query parameters.

```sh
curl -fsS 'http://127.0.0.1:9428/api/ingest/preview/jsonline?_msg_field=message&_stream_fields=service&ignore_fields=example' \
  -H 'AccountID: 7' -H 'ProjectID: 9' -H 'Content-Type: application/x-ndjson' \
  --data-binary '{"message":"Order ready","service":"cart","example":"temporary"}'
```

The final path segment can be `jsonline`, `elasticsearch`, `loki`, `opentelemetry`, `datadog`, `splunk`, `journald`, `native` or `syslog`. Use `?version=v1` and send binary records for native. A preview is a separate operation from a write. It never forwards records to a storage node or opens a syslog socket.
