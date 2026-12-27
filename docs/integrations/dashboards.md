# Grafana and Perses dashboards

Both **Service activity** dashboards read ingested events through the VictoriaLogs API. They show event volume, errors, warnings, operations over 500 ms, errors over time, the ten busiest services, per-service activity and p95 duration, plus the latest 250 events. Service and region filters affect every panel. The level selector affects only the event list, so the error count stays meaningful while inspecting other levels.

Use the [Grafana dashboard](../../integrations/grafana/dashboards/service-activity.json) or the [Perses dashboard](../../integrations/perses/service-activity.json) with its matching datasource. The clients query the primary stored data. The explorer’s temporary sample workspace is separate.

## Send a small data set

With a local instance listening on port 9428, run the following from a shell. This appends five synthetic events to the default tenant. Use a fresh test directory if you want to check the exact totals below.

```sh
now=$(date +%s)
curl -fsS -H 'Content-Type: application/x-ndjson' --data-binary @- \
  'http://127.0.0.1:9428/insert/jsonline?_stream_fields=service,region,host' <<LOGS
{"_time":$((now-120)),"service":"checkout","region":"east","host":"cart-01","level":"info","duration_ms":32,"trace_id":"0000000000000000000000000000001a","_msg":"order accepted"}
{"_time":$((now-90)),"service":"payments","region":"east","host":"pay-03","level":"error","duration_ms":720,"trace_id":"0000000000000000000000000000001a","_msg":"provider timeout"}
{"_time":$((now-60)),"service":"checkout","region":"east","host":"cart-01","level":"warn","duration_ms":230,"trace_id":"0000000000000000000000000000001a","_msg":"retry scheduled"}
{"_time":$((now-45)),"service":"payments","region":"west","host":"pay-05","level":"error","duration_ms":980,"trace_id":"0000000000000000000000000000002b","_msg":"payment rejected"}
{"_time":$((now-15)),"service":"payments","region":"west","host":"pay-05","level":"info","duration_ms":44,"trace_id":"0000000000000000000000000000003c","_msg":"payment authorized"}
LOGS
```

A fresh tenant shows **5 events, 2 errors, 1 warning and 2 over 500 ms** in the last hour. Selecting `checkout` leaves two events. The first trace joins three events across two services.

### Adapt a real source

| Field | Expected value |
|---|---|
| `_time`, `_msg` | Event timestamp and message. Choose the source fields at ingestion if their names differ. |
| `service`, `region` | Populated, stable labels used for grouping and filtering. An installation with only one region can set `extra_fields=region=local` on the ingest URL. |
| `level` | Lowercase severity. The error and warning panels match exactly `error` and `warn`. Normalize values like `ERROR` or `warning` in the collector, or update both dashboards’ filters. |
| `duration_ms` | Nonnegative numeric milliseconds. The latency chart excludes missing or invalid measurements. The slow-event count tests `>500`. |
| `trace_id`, `host` | Optional detail fields. Use plain trace identifiers for the Grafana Explore link. Keep trace IDs out of stream labels. |

For a different schema, rename fields at the collector or update the variable definitions and panel expressions together. See the [sender setup](../sources/json.md) and [aggregation reference](../query/aggregates.md). Grafana loads up to 200 options per selector and expands **All** to `in(*)`. Perses expands **All** into the current list of field values. Missing selector fields can therefore exclude events in Perses. Its `:doublequote` formatter preserves literal dots in service names.

## Grafana

The [VictoriaLogs datasource plugin](https://grafana.com/grafana/plugins/victoriametrics-logs-datasource/) runs in Grafana’s backend. Configure the URL as seen by the Grafana process. For separate containers, replace `127.0.0.1` in the [datasource file](../../integrations/grafana/provisioning/datasources/open-vlogs.yaml) with the address of the private Open VLogs service.

1. Install `victoriametrics-logs-datasource` in Grafana. The tested release was `0.36.1` on Grafana `13.4.1`.
2. Copy the datasource file into Grafana’s `provisioning/datasources` directory. Keep the UID `open-vlogs` unless you also change its references in the dashboard and derived field.
3. Copy the [file provider](../../integrations/grafana/provisioning/dashboards/open-vlogs.yaml) into `provisioning/dashboards`. The configured path is `/var/lib/grafana/dashboards/open-vlogs`. Put `service-activity.json` alone in that directory, or change `options.path` to point at the directory containing the file.
4. Restart Grafana and open **Dashboards → Open VLogs → Service activity**. The dashboard UID is `open-vlogs-services`.

For a local installation using the conventional Linux paths, the file placement from the repository root is as follows. Run these commands only on a host where you manage those paths.

```sh
install -d /var/lib/grafana/dashboards/open-vlogs
install -m 0644 integrations/grafana/dashboards/service-activity.json /var/lib/grafana/dashboards/open-vlogs/
install -m 0644 integrations/grafana/provisioning/datasources/open-vlogs.yaml /etc/grafana/provisioning/datasources/
install -m 0644 integrations/grafana/provisioning/dashboards/open-vlogs.yaml /etc/grafana/provisioning/dashboards/
```

Select a bar in **Top services** to filter the dashboard while preserving the time range and region. Expand an event to inspect its labels. With Explore permission, **Related events** opens an exact `trace_id` query against the same datasource. The double dollar sign in the provisioning file preserves Grafana’s runtime variable through [configuration interpolation](https://grafana.com/docs/grafana/latest/administration/provisioning/).

For non-default tenants and authenticated endpoints, configure `jsonData.multitenancyHeaders` and Grafana’s protected HTTP settings as described in the [VictoriaLogs Grafana guide](https://docs.victoriametrics.com/victorialogs/integrations/grafana/). Do not commit credentials to the dashboard or datasource file.

## Perses

Use the [VictoriaLogs plugin models](https://perses.dev/docs/plugins/victorialogs/model/) and the [official integration](https://docs.victoriametrics.com/victorialogs/integrations/perses/). Perses `0.55.2` ships with VictoriaLogs `0.5.2`, LogsTable, TimeSeriesChart, StatChart and BarChart in its default release archives. The shipped VictoriaLogs variable schema takes `field`. Some documentation shows `fieldName`, which this release rejects.

The [project datasource](../../integrations/perses/datasource.json) uses the Perses HTTP proxy and allows only read queries and field metadata. Set its URL to the address reachable from Perses. For deployed services, prefer the private DNS name. The [Perses proxy configuration](https://perses.dev/docs/perses/latest/configuration/configuration/#datasourceproxy-config) blocks loopback by default.

For an isolated local test only, start Perses from its unpacked release directory with this configuration. It restricts proxy hosts to the local IPv4 address. Use a separate test directory because these settings affect all datasources on that Perses process.

```sh
cat > local-vlogs.yaml <<'YAML'
database:
  file:
    folder: "./open-vlogs-test-data"
    extension: "json"
datasource:
  proxy:
    allowed_hosts: ["127.0.0.1"]
    allowed_networks: ["127.0.0.1/32"]
YAML
./perses -config local-vlogs.yaml -web.listen-address=127.0.0.1:8080
```

With `percli` on your PATH, run the following in the repository root. Use a separate CLI configuration for this test. Applying the files creates or updates the `open-vlogs` project and the named resources within it.

```sh
cfg=$(mktemp -d)/percli.json
percli --percliconfig "$cfg" login http://127.0.0.1:8080
for resource in project datasource service-activity; do
  file="integrations/perses/$resource.json"
  percli --percliconfig "$cfg" lint --online -f "$file" &&
    percli --percliconfig "$cfg" apply -f "$file" || break
done
```

Open [Service activity](http://127.0.0.1:8080/projects/open-vlogs/dashboards/service-activity). Use the arrow beside an event to inspect its fields and copy a trace ID. Perses computes the stat cards by summing per-interval counts. A subquery ranks services over the entire selected period before the bar chart sums the selected series. To add authentication, configure the [Perses HTTP proxy](https://perses.dev/docs/perses/latest/concepts/proxy/) with a managed secret and tenant headers.

## Validation

```sh
go test -race ./internal/dashboards
```

The tests read the provisioned files, check panel grids and plugin references, ingest data over HTTP and execute every query on a temporary Open VLogs server. They reproduce the plugins’ timestamp formats and variable interpolation for the supplied schema, including multi-selection, cross-tenant isolation and a 12-service top-ten test. They run offline without the visualization clients.

The release versions above were also run separately on loopback. Both were provisioned and opened in Chromium against 120 synthetic HTTP-ingested records. Both showed 120 events, 17 errors, 21 warnings and 38 slow events. Choosing one service and region produced 20, 2, 4 and 6 respectively. Grafana’s datasource health check, top-service link and three-event trace in Explore worked. Perses passed online validation and showed the full fields in expanded event rows. This exercise used the default tenant without an external identity provider.
