# Replay the bundled panels and rules locally

Run from the repository root with a local VictoriaLogs v1.57.0 release, Go and the module dependencies already available.

```sh
GOMAXPROCS=2 GOPROXY=off \
OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod \
  go test -race -count=1 -v ./tests/replay
```

[The test](../../tests/replay/replay_test.go) builds this checkout’s `open-vlogs` and `ovmigrate`, checks the reference version, starts both servers on ephemeral IPv4 loopback ports and writes synthetic JSON lines into temporary stores. It runs the [replay CLI](../query-replay.md) against those stores and checks the JSON reports and exit codes. The test also reads each result directly from both servers to check it against the fixture. No existing database, client credentials or visualization tools are needed. The race detector covers the Go test harness. The child binaries run normally.

With the reference variable unset, `TestBundledCoverage` still reads the files and `TestBundledReplay` explicitly skips. A bad binary or an unexpected version fails the test.

## What to expect

The [manifest builder](../../tests/replay/bundles_test.go) reads the dashboard JSON and example rule YAML on every run. The test expects four complete replay reports.

| Subtest | Requests | Differences | CLI exit |
| --- | ---: | ---: | ---: |
| `0:0/match` | 42 | 0 | 0 |
| `8:2/match` | 6 | 0 | 0 |
| `raw-stream-ids` | 4 | 4 | 2 |
| `extra-duplicate` | 11 | 11 | 2 |

### Dashboard values

Each of the nine [Grafana](../../integrations/grafana/dashboards/service-activity.json) and nine [Perses](../../integrations/perses/service-activity.json) panels runs twice for tenant `0:0` from 12:00 to 13:00 UTC on June 1, 2026. Grafana’s All expands to `in(*)`. Perses All lists the quoted fixture values for each selector, including the dotted service name `worker.api`. The focused run selects checkout in east and errors in the event list. Grafana range statistics use 30-second buckets and a one-hour offset. Perses uses 15-second buckets and sums the counts for its stat cards.

| Selection | Events | Errors | Warnings | Over 500 ms | Latest events |
| --- | ---: | ---: | ---: | ---: | ---: |
| All | 12 | 4 | 2 | 4 | 12 |
| Focused | 8 | 3 | 1 | 3 | 3 |

[Independent checks](../../tests/replay/outputs_test.go) also verify the service totals, peak bucket p95 values, field contents and duplicate multiplicities. The CLI compares all samples, labels and timestamps. Series order is immaterial. Perses explicitly sorts events newest first, so its row comparison is ordered. Grafana’s expression has no sort and its rows are compared as a multiset.

### Rule values

Each rule runs with the tenant from its group headers at 13:00 UTC and again at 12:50 UTC on the same day.

- [Service health](../../examples/alerts/service-health.yaml) uses five-minute windows on tenant `0:0`. Checkout has three errors in five events, so the alert returns 60. The other service has only three events and stays below the minimum volume. In the quiet window the recordings still return four checkout events and zero percent errors, and the alert is empty.
- [Regional errors](../../examples/alerts/tenant-volume.yaml) uses one-minute windows on tenant `8:2`. East/checkout has three errors in the active minute and two in the quiet minute. Only the first reaches the threshold. Both rules also run through `stats_query_range` from 12:49 to 13:00 UTC at the group interval. The service rules contain explicit `_time` filters, which [vmalert excludes from historical replay](alerts.md).

### Reproduce the differences

Run just the controls with the same environment by adding `-run '^TestBundledReplay$/(raw-stream-ids|extra-duplicate)$'` to the test command.

**Raw Latest events.** Both databases return the same stream labels and synthetic fields but assign different opaque `_stream_id` values to the same stream. For example, the focused Grafana expression is `service:in("checkout") region:in("east") level:in("error")` with a limit of 250. Both servers return three rows, including two identical errors at 12:59:48 UTC. The unmodified expression differs on replay. Appending `| delete _stream_id` gives an exact match while retaining `_stream` and every application field. The test checks the raw rows separately and removes only that identifier for the 36 dashboard comparisons. Neither dashboard file is modified.

**Extra duplicate.** After the matched runs, only Open VLogs receives one more copy of the 620 ms checkout error at 12:59:48 UTC. The focused event lists grow from three to four rows. The event totals grow from eight to nine, and the service alert changes from 60% to four errors in six events. Replay must detect every changed count, list and active service rule, including series whose label sets and item counts stay the same.

These checks cover the select APIs and the replay command. They simulate variable choices and evaluate alert expressions. They do not launch Grafana, Perses or vmalert, query selector metadata, advance alert timers, send notifications or write recorded metrics.
