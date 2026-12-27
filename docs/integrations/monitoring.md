# Monitor Open VLogs with Prometheus and Grafana

Use the [scrape job](../../examples/monitoring/prometheus.yml), [15 alert rules](../../examples/monitoring/rules.yml) and [operations dashboard](../../examples/monitoring/grafana/dashboards/open-vlogs-operations.json) to check ingestion, disk headroom, CPU and mapping pressure, query performance and storage routing. They follow the [VictoriaLogs monitoring workflow](https://docs.victoriametrics.com/victorialogs/#monitoring) using the [metrics this server exposes](../metrics.md).

Prometheus evaluates these PromQL alerts across processes. For conditions involving individual log events or tenants, use the [LogsQL rule engine](alerts.md). Keep these files separate.

## Start a local monitor

Run the commands in separate terminals from the repository root. The example uses a fresh directory, loopback listeners and the default ports. If Open VLogs is running already, use its `/metrics` endpoint and skip starting another node.

```sh
go build -o bin/open-vlogs ./cmd/open-vlogs
bin/open-vlogs -httpListenAddr=127.0.0.1:9428 \
  -storageDataPath="$(mktemp -d)" -demo.disable -metrics.exposeMetadata
```

Check the configuration and start an installed Prometheus release. The scrape interval is 15 seconds. Rules evaluate every 30 seconds.

```sh
promtool check config examples/monitoring/prometheus.yml
promtool test rules tests/monitoring/rules.test.yml
prometheus --config.file=examples/monitoring/prometheus.yml \
  --web.listen-address=127.0.0.1:9090 --storage.tsdb.path="$(mktemp -d)"
```

Open [Targets](http://127.0.0.1:9090/targets), check for a successful `open-vlogs` scrape and inspect [Alerts](http://127.0.0.1:9090/alerts). No notification receiver is configured. To route notifications, integrate these rules into a Prometheus installation with [Alertmanager](https://prometheus.io/docs/alerting/latest/alertmanager/).

To create activity on this disposable node, wait for the initial scrape, then send synthetic events and run a query. The first write creates the protocol counter. Allow at least one more scrape between batches so the rate has a baseline.

```sh
base=http://127.0.0.1:9428
for batch in 1 2; do
  curl -fsS --data-binary '{"_msg":"synthetic checkout","service":"cart","level":"info"}' \
    "$base/insert/jsonline?_stream_fields=service"
  curl -fsS --data-urlencode 'query=service:="cart" | stats count() as events' \
    "$base/select/logsql/query"
  if [ "$batch" = 1 ]; then sleep 20; fi
done
```

For a larger deployment, merge `scrape_configs` and `rule_files` with your own configuration. Add each store or router exactly once under `job_name: open-vlogs`. Use addresses reachable from Prometheus, including a nondefault `metrics_path` if `-http.pathPrefix` is set. The examples assume one unique `instance` per process. A load-balanced address can mix counters from different processes.

The endpoint contains node-wide data. Restrict access as described in [server authentication](../operations.md#authentication-and-isolation). When `-metricsAuthKey` is set, the endpoint requires the dedicated key in `authKey`. Prefer a private scrape proxy that injects this authorization and redacts URLs. Keep secrets out of tracked examples, dashboard variables and series labels.

## Provision Grafana

Use the bundled Prometheus datasource. Set the [datasource URL](../../examples/monitoring/grafana/provisioning/datasources/open-vlogs-metrics.yaml) to the Prometheus address as seen from the Grafana server. The supplied URL works when both processes share the same host and network namespace. The dashboard provider and data source have separate identifiers from the [service activity dashboard](dashboards.md), so both can share the **Open VLogs** folder.

On a host where you manage Grafana's conventional Linux paths, place the files before starting or restarting Grafana. For other layouts, update the [file provider](../../examples/monitoring/grafana/provisioning/dashboards/open-vlogs-operations.yaml) to match the dashboard directory.

```sh
src=examples/monitoring/grafana
install -d /var/lib/grafana/dashboards/open-vlogs-operations
install -m 0644 "$src/dashboards/open-vlogs-operations.json" /var/lib/grafana/dashboards/open-vlogs-operations/
install -m 0644 "$src/provisioning/datasources/open-vlogs-metrics.yaml" /etc/grafana/provisioning/datasources/
install -m 0644 "$src/provisioning/dashboards/open-vlogs-operations.yaml" /etc/grafana/provisioning/dashboards/
```

Open [Open VLogs operations](http://127.0.0.1:3000/d/open-vlogs-operations/open-vlogs-operations) and choose an **Instance**. Close the selection menu to apply the filter. Compare like roles when summing rates. A write passing through multiple observed stages can contribute more than once. Routers have no local storage gauges.

- **Ingestion** compares accepted rows, normalized input bytes and losses. Debug events contribute to accepted rates and are excluded from drop warnings. Five-minute increases are extrapolated estimates. A first event observed before the first counter sample cannot be reconstructed from a delta.
- **Storage and durability** shows disk headroom, buffered rows, compression, disk syncs and cache reuse. The filesystem includes other applications. The compression ratio needs immutable parts and recorded source sizes. An idle cache has no hit-rate denominator.
- **Search and capacity** includes request volume, weighted mean HTTP duration, rows scanned at p95, worker utilization, queue depth and Go heap. HTTP duration uses summary sums and counts. The scan percentile uses histogram buckets.
- **Routers and log rules** is collapsed by default. Expand it on nodes with configured remote storage or built-in log rules. Storage indices are zero-based within a router. Missing optional series and inactive rate windows can produce gaps.
- **Linux resource usage** is also collapsed. Expand it to compare file-backed mappings, all process mappings and the limit. Inspect CPU pressure alongside quota throttling, and compare resident memory with its anonymous portion. These [Linux readings](../metrics.md#process-and-linux-resource-readings) can be absent on restricted hosts and are omitted on macOS. A blank panel means the series is unavailable.

## Interpret and tune the alerts

Each rule includes a suggested operator action. The thresholds are starting points for this example. Match them to your workload and available recovery time. Names below omit the common `OpenVLogs` prefix.

| Alerts | Trigger |
|---|---|
| `TargetDown`, `TargetsMissing`, `UnexpectedTarget` | A target fails for 2 minutes, the entire job disappears for 5 minutes, or a successful target lacks the build identity for 5 minutes. |
| `ProcessNearMaxMapCount` | Total virtual memory areas exceed 60% of a known positive `vm.max_map_count` for 5 minutes. |
| `CPUThrottled` | The 5-minute rate of cgroup quota throttling exceeds 0.10 CPU seconds per second for 5 minutes. |
| `LowDisk`, `ReadOnly` | Less than 10% free for 15 minutes on a measurable writable disk, or a node reports blocked writes for 1 minute. The actual write cutoff uses `-storage.minFreeDiskSpaceBytes`. |
| `FlushFailures`, `WriteErrors` | Background flush failures or rows lost to write errors increase over 5 minutes. |
| `RejectedRows` | A 5-minute increase in invalid, too-old or future rows persists for 1 minute. Grouping keeps each reason separate. |
| `QueueTimeouts`, `QueryErrorRate` | Admission timeouts increase over 5 minutes, or errors exceed 5% of at least 30 queries in a rolling 5-minute window for 5 minutes. |
| `PartialResults`, `StorageNodeUnavailable` | Partial results increase over 5 minutes, or an unavailable storage node has at least two estimated failed calls over 5 minutes for 1 minute. An old state alone stays quiet. |
| `RuleErrors` | An evaluation error in the built-in LogsQL rules persists for 5 minutes. |

A successful `/metrics` scrape establishes reachability. It does not prove a write can be committed. Correlate write and storage alerts with [health and operational endpoints](../operations.md). The [VictoriaLogs catalog](https://docs.victoriametrics.com/victorialogs/metrics/) and Open VLogs differ in role-specific series and storage labels. These examples target Open VLogs.

The mapping warning uses the same threshold and hold time as the [VictoriaLogs v1.57.0 health rule](https://raw.githubusercontent.com/VictoriaMetrics/VictoriaLogs/v1.57.0/deployment/docker/rules/alerts-health.yml). Open VLogs compares the limit to all observed virtual memory areas because anonymous memory also consumes slots. Check which line is growing before changing the host setting. The [storage I/O controls](../storage-io.md) affect storage mappings only.

The separate CPU warning is a local example. High CPU waiting time alone can indicate competition for CPU. Rising throttled seconds show a cgroup quota is taking effect. Compare both with query and ingestion queues before changing resource limits. Other processes in the same cgroup can contribute to both signals. The example job targets servers. Scrape `ovagent` in its own job and adjust the resource selectors separately to avoid the server identity check.

## Verify a release

`go test -race ./tests/monitoring` checks metric names against both server roles, datasource wiring, grid geometry, rule coverage and query scoping. The [promtool scenarios](../../tests/monitoring/rules.test.yml) exercise firing, quiet periods, recovery, counter resets and missing data. See [Prometheus rule testing](https://prometheus.io/docs/prometheus/latest/configuration/unit_testing_rules/) and [Grafana provisioning](https://grafana.com/docs/grafana/latest/administration/provisioning/).

The [live check](../../tests/monitoring/verify.py) requires Python 3.9+, a built Open VLogs binary and a Prometheus distribution with `promtool` alongside `prometheus`. It creates fresh state and ephemeral loopback ports, accelerates scrape and evaluation intervals to one second, and keeps the delivered alert expressions and hold durations. A separate test-only target named `synthetic-linux` serves a [fixed sample](../../tests/monitoring/linux-snapshot.prom) checked against the collector by [Go tests](../../internal/metrics/process_test.go). This exercises optional series on hosts without Linux controllers. The example scrape configuration for operators contains no fixture. Add `--grafana /absolute/path/to/grafana/bin/grafana` for an unpacked Grafana release with its bundled plugins. Add `--browser` when Node, Playwright and Chromium are available. Use `CHROMIUM_EXECUTABLE` for a custom browser path.

```sh
OV_BINARY="$PWD/bin/open-vlogs" \
  python3 tests/monitoring/verify.py --prometheus /absolute/path/to/prometheus

NODE_PATH="$PWD/tests/browser/node_modules" OV_BINARY="$PWD/bin/open-vlogs" \
  python3 tests/monitoring/verify.py --prometheus /absolute/path/to/prometheus \
    --grafana /absolute/path/to/grafana/bin/grafana --browser --wait-for-alert
```

The integration check ran with [Prometheus and promtool 3.17.0](https://github.com/prometheus/prometheus/releases/tag/v3.17.0) and [Grafana OSS 13.4.1](https://grafana.com/grafana/download/13.4.1) on Apple Silicon. All 43 queries across 27 data panels returned values through Prometheus and the Grafana data source API. One malformed synthetic row triggered the expected warning after its hold time. This covered a live local store, router and the synthetic Linux target. Live Linux resource exhaustion, browser rendering of the new panels, external notifications and production authentication were outside this check.
