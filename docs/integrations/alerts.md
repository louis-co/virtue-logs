# Alerting and recording from logs

Open VLogs can evaluate local [VictoriaLogs-style rule groups](https://docs.victoriametrics.com/victorialogs/vmalert/) against stored events. An alerting rule tracks when a LogsQL condition becomes true, stays true and clears. A recording rule turns the matching logs into numerical samples. Both work without a notification service or a metrics database. External delivery is opt-in.

## Try a rule in the explorer

Choose **Alerts → New rule**. Edit the LogsQL expression, select the evaluation interval and test it against the current workspace. Matching series appear in the preview. A filtered stats query can express a threshold, such as at least three failures per service. The preview does not deliver notifications. **Download YAML** saves a local definition for review. The file targets the selected real tenant even if the preview uses isolated sample data.

Start the server with `-rule=alerts.yaml` to schedule it. Administrators can inspect grouped rule states, failed evaluations, labels and the latest recorded values, reload files, and open a rule's query in its assigned tenant. **Reload files** and SIGHUP both keep the previous working configuration when a replacement is invalid.

## Trigger an alert locally

Start in the repository root with a fresh directory. This example listens on loopback and has no external delivery configured.

```sh
data=$(mktemp -d)
go run ./cmd/open-vlogs -httpListenAddr=127.0.0.1:9428 \
  -storageDataPath="$data" -rule=examples/alerts/service-health.yaml
```

In a second terminal, send four synthetic events to tenant `0:0`. The primary database is separate from the explorer’s sample workspace.

```sh
base=http://127.0.0.1:9428
now=$(date +%s)
curl -fsS -H 'Content-Type: application/x-ndjson' --data-binary @- \
  "$base/insert/jsonline?_stream_fields=service,region" <<LOGS
{"_time":$((now-12)),"_msg":"payment declined","service":"checkout","region":"east","level":"error"}
{"_time":$((now-11)),"_msg":"order created","service":"checkout","region":"east","level":"info"}
{"_time":$((now-10)),"_msg":"order created","service":"checkout","region":"east","level":"info"}
{"_time":$((now-9)),"_msg":"order created","service":"checkout","region":"east","level":"info"}
LOGS
curl -fsS "$base/api/rules/status"
```

Check again after 15 seconds. [Service health](../../examples/alerts/service-health.yaml) evaluates a five-minute window every 15 seconds. The recordings should show four events and 25 percent errors. The alert requires at least four events and more than 10 percent errors. It starts in `pending` and becomes `firing` after 30 seconds of matching evaluations.

To see recovery sooner, send eight successful events.

```sh
for n in 1 2 3 4 5 6 7 8
do
  printf '{"_msg":"order %d created","service":"checkout","region":"east","level":"info"}\n' "$n"
done | curl -fsS --data-binary @- "$base/insert/jsonline?_stream_fields=service,region"
curl -fsS "$base/api/v1/alerts"
```

The percentage falls to about 8.33. At the first clean evaluation, `stabilizing` becomes true. If the result stays clear for 30 seconds, the alert disappears from `/api/v1/alerts`. Inspect `/api/rules/status` to see the resolution time. With no further input the logs also age out of the five-minute window.

## Choose the right series

Each series **returned** by a rule is a match, even with a zero value. Put the threshold inside the LogsQL expression. Use `fields` to drop intermediate values before they create extra alerts. The following request previews the actual instant vector used by the example.

```sh
curl -fsSG "$base/select/logsql/stats_query" \
  --data-urlencode 'query=_time:5m service:* | stats by (service) count() if (level:=error) failed, count() total | math (failed / total) * 100 as failed_percentage | filter total:>=4 failed_percentage:>10 | fields service, failed_percentage'
```

Group on stable dimensions such as service and region. Keep individual request IDs and timestamps out of the group key. The examples count log events. To measure failed requests, select one completion event per request first. Adapt `level:=error` to the values your [sender](../sources/json.md) emits.

The [regional burst example](../../examples/alerts/tenant-volume.yaml) selects `AccountID: 8` and `ProjectID: 2`, groups by `region` and `service`, and fires on three errors per evaluation window. It omits `_time`, so the one-minute group interval also sets its default lookback. Both examples set a static `tenant` label to keep identities distinct in shared sinks. Set it to match the headers when changing tenants.

## Configuration and scheduling

Use `-rule='examples/alerts/*.yaml'` to load both examples. Quote globs to let the server expand them again on reload. Repeat `-rule` for additional files. Files are local, single-document YAML with an explicit `type: vlogs`, one or more named groups, and at least one rule per group. Group names must be unique within each tenant. Use distinct rule names within a group.

| Flag | Default | Effect |
|---|---|---|
| `-evaluationInterval` | `1m` | Evaluation cadence when the group omits `interval` |
| `-rule.lookback` | `0` | Use the group interval for the query window. A positive duration overrides the default window |
| `-rule.evalDelay` | `0` | Shift the evaluation timestamp back to allow for late arrivals |
| `-rule.timeout` | `30s` | Deadline per in-process query and per delivery request |
| `-rule.resendDelay` | `1m` | Minimum time between successful refreshes of an alert |
| `-notifier.url` | unset | Optional Alertmanager base URL |
| `-remoteWrite.url` | unset | Optional remote-write base URL |
| `-vmalert.proxyURL` | unset | Serve an external evaluator at `/select/vmalert/` |

Group `interval` controls scheduling even when an expression specifies `_time:5m`. An explicit time filter controls the query window. Otherwise the engine supplies `start` and `end` to `/select/logsql/stats_query`. The default schedule aligns with interval boundaries. Use `eval_alignment: false` for wall-clock evaluation. A group can override its `eval_delay` or specify an `eval_offset` within the interval, including a negative offset. An offset requires an explicit interval and excludes group `eval_delay`.

`limit` caps the number of results per rule. Zero disables this cap. A response over 16 MiB, a partial response, an exceeded limit, duplicate output labels or a query failure sets `health` to `err` and preserves existing alert state. An empty, successful response clears pending alerts immediately. For firing alerts, `keep_firing_for` starts at the first absent evaluation. A match during this period cancels recovery.

Rule files can specify tenant headers and the group `params` lists `extra_filters`, `extra_stream_filters` and `hidden_fields_filters`. Protect file access like other administrator configuration. Keep credentials out of YAML. An embedded caller may supply an access-controlled HTTP handler, trusted query headers and a pinned tenant through `alertrules.Config`. Outbound delivery never forwards query credentials.

### Labels and annotations

Output dimensions become labels. The stats measurement name becomes `stats_result`. An alert also carries `alertname` and `alertgroup`. Overwritten source values survive under an `exported_` prefix. Recording names become `__name__`. Use static labels for recordings.

Alert labels and annotations accept Go text templates. Labels participate in identity. Put changing measurements in annotations. Available fields include `$labels`, `$value`, `$expr`, `$type`, `$for`, `$interval`, `$activeAt`, `$groupID` and `$alertID`. Use `{{ index .Labels "k8s.pod.name" }}` for dotted names. Helpers include `printf`, `toUpper`, `toLower`, `humanize`, `humanize1024`, `humanizePercentage`, `humanizeDuration`, `queryEscape` and `pathEscape`. The percentage helper expects a fraction, so the example uses `printf` for a value already multiplied by 100. Templates cannot run additional queries. Rendered fields are limited to 64 KiB each.

## Inspect and reload

These administrator endpoints expose state across configured tenants. Keep them private and authenticate access on a shared deployment.

| Request | Result |
|---|---|
| `GET /api/rules/status` | Groups, query text, tenant, last evaluation, health, errors, recordings, active alerts and recent recoveries |
| `GET /api/v1/rules?type=alert` | Alert rules only. Use `type=record` for recordings. Optional filters include `group_name[]`, `rule_name[]` and `file[]` |
| `GET /api/v1/alerts` | Pending and firing alerts |
| `POST /api/rules/reload` | Re-read the startup paths and validate all groups before replacing the configuration |

```sh
curl -fsS -X POST "$base/api/rules/reload"
curl -fsS "$base/api/v1/rules?type=record"
```

A failed reload returns HTTP 400, preserves the previous configuration and exposes `lastReloadError`. Sending the server `SIGHUP` also reloads the files. Unchanged rules retain pending and firing timers. Annotation edits preserve identity. Changes to expressions, labels, tenant or evaluation timing create new state. The engine keeps active state in memory. Recent recoveries remain visible for at least five minutes or four intervals, subject to a history limit of 1,024 prior recoveries per rule. A restart resets timers. Removed rules stop refreshing notifications and their previous Alertmanager deadlines expire.

Monitor the evaluator using `open_vlogs_rules`, `open_vlogs_rules_failed` and `open_vlogs_alerts{state="firing"}` or `open_vlogs_alerts{state="pending"}` on `/metrics`.

## Optional delivery

The [Alertmanager API](https://prometheus.io/docs/alerting/latest/alerts_api/) receives JSON arrays at `/api/v2/alerts`. The evaluator refreshes firing alerts, including previously firing alerts during a query error. Resolved notifications preserve the original end time and are refreshed for up to five minutes. A failed send is eligible for retry on the next evaluation. Pending alerts stay local.

The [remote-write 1.0 wire format](https://prometheus.io/docs/specs/prw/remote_write_spec/) carries only log-derived `record` samples at `/api/v1/write`. Each POST uses Snappy block compression, protobuf, sorted labels and Unix millisecond timestamps. Each rule exposes the latest samples locally even if delivery fails. Delivery is best effort with no durable queue. There is no general metrics ingestion or metrics database in this integration.

Set a base URL or include its full API suffix. Configure a trusted destination. The engine sends `AccountID` and `ProjectID` with each delivery. It rejects URL userinfo, query strings and redirects. Use a privately managed forwarding proxy if a receiver needs additional authentication.

## Use an external evaluator

The built-in engine implements the documented subset above. To use other [vmalert features](https://docs.victoriametrics.com/victoriametrics/vmalert/), run a separate vmalert process with `-datasource.url=http://127.0.0.1:9428` and these same rule files. Configure its own notifier and recording destination. Avoid evaluating the same files twice against the same receiver. For a configuration check without sending any data, run this command with the release binary on your path.

```sh
vmalert-prod -dryRun -rule='examples/alerts/*.yaml'
```

With built-in rules enabled, `/select/vmalert/api/v1/rules` and `/select/vmalert/api/v1/alerts` mirror the local status APIs. When `-vmalert.proxyURL` is set, that prefix goes to the external client. The built-in status stays under `/api/`.

### Replay a historical interval

The released client uses `/select/logsql/stats_query_range` for [historical rule evaluation](https://docs.victoriametrics.com/victorialogs/vmalert/#rules-backfilling). Use the regional example, which has no explicit time filter. The client rejects rules containing `_time` during replay, including the five-minute rolling service example. Removing the filter changes the query window to the group interval.

Set `REPLAY_FROM` and `REPLAY_TO` to UTC RFC3339 timestamps covered by tenant `8:2`. Point `REPLAY_RECEIVER` at a dedicated remote-write test receiver. Replay writes historical samples, including the external client's own alert-state series. Avoid writing an overlapping interval into an existing series.

```sh
vmalert-prod -rule=examples/alerts/tenant-volume.yaml \
  -datasource.url=http://127.0.0.1:9428 \
  -remoteWrite.url="${REPLAY_RECEIVER:?set an isolated receiver}" \
  -replay.timeFrom="${REPLAY_FROM:?set the start time}" \
  -replay.timeTo="${REPLAY_TO:?set the end time}" \
  -replay.disableProgressBar
```

## Validation

```sh
go test -race ./internal/alertrules
```

Tests load both files, ingest synthetic logs over HTTP, evaluate against the search server and check pending, firing, stabilization, recovery, failed reloads and access policies. Loopback receivers inspect notification JSON and independently decode remote-write protobuf. Separately, released vmalert `v1.159.0` accepted both files in dry-run mode and evaluated them against a local Open VLogs server. With three failures in four synthetic events, the client reported 75 percent and fired the regional and service alerts in their respective tenants. A five-minute replay of the regional example with three active buckets generated nine samples, including the client's two alert-state series. Notification and recording destinations in these checks were isolated local mocks.
