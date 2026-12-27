# Distributed counts and time buckets

Open VLogs can count matching events on each storage node and combine the counts at the frontend. This reduces the traffic across a [storage cluster](cluster.md) for broad searches, dashboards and alert queries with a small number of groups. Existing LogsQL clients use the same public HTTP requests. A standalone server uses its local query plan.

## Which requests benefit

The first reduction must follow the selector and any leading filters. It can be grouped, including by time, and each expression in that first reduction must be one of `count`, `count_empty`, `sum_len` and `rate`. The aggregate compiler checks the actual expressions, including conditional and aliased expressions. For example, each of these works over the public query API.

```logsql
* | stats count() as events
level:=error | stats by (app) count() errors | sort by (errors desc, app) | limit 10
* | stats by (_time:5m, app) count() requests, count() if (level:=error) errors, rate() rps
* | stats by (zone) count_empty(trace_id) missing_traces, sum_len(_msg) message_bytes
```

The same path supports `/select/logsql/stats_query` and `/select/logsql/stats_query_range`. The [hits API](query/compatibility.md#time-buckets-and-pagination) can also reduce one count per time bucket and label tuple when no row transformation is needed. To count just the events visible in a selected interval, including parts of its two edge buckets, request `exact_time_range=1`.

```sh
curl -fsS http://127.0.0.1:9428/select/logsql/hits \
  --data-urlencode 'query=level:=error' \
  --data-urlencode 'start=2026-06-01T12:00:08.500000001Z' \
  --data-urlencode 'end=2026-06-01T12:00:23Z' \
  -d 'step=10s&field=app&fields_limit=5&exact_time_range=1'
```

Each worker receives the same tenant and effective half-open scan interval. It evaluates the selector using the original request's clock and zone. Ordinary `extra_filters` and `extra_stream_filters` travel with it. Labels carry the already computed group identities, including stream labels, sparse values and calendar or numeric buckets. A rate travels as its integer numerator. The final frontend computes the rate once and runs downstream stages, ranking, pagination and chart gap filling after merging all peers.

The planner keeps the original row scan when it needs a field redaction, access-policy filter, nested query, `global_filter`, nonzero `time_offset`, live tail, a transformation before reduction or physical diagnostics. The same applies to unsupported aggregates such as distinct counts, floating-point sums, histograms and quantiles in the first stage. Every expression in that stage then sees the original rows. Filters and hidden fields from access policies remain on the public frontend.

## Mixed versions and failures

The optional `counts-v1` extension uses the existing Open VLogs RPC v1 `select/scan` route. It makes no extra probe. A peer can decline before starting the scan and return ordinary rows on the same request. An older frontend can still send an ordinary scan to an upgraded storage node. A tree may contain both kinds of peer. This private protocol is for Open VLogs nodes only.

Both sides explicitly advertise `X-Open-VLogs-Reduction: counts-v1` for a reduced response. Data and completion frames have distinct types. Each batch carries a starting group index, label count and value count. The receiver checks the shape, sequence, frame checksum, final group count and end of stream. An interrupted, mixed or malformed response is a failed scan. There is no retry after data starts, and the caller never interprets count frames as ordinary log records.

Strict requests require every node. With `allow_partial_response=true`, at least one peer must complete and a failure sets `VL-Partial-Response: true` on the public result. As with normal scans, a partial answer can contain valid earlier batches from a peer that later failed. Treat it as incomplete. Never use partial results to decide that historical rows are missing. Request cancellation and deadlines propagate through intermediate frontends.

## Limits and observability

* A reduction request contains at most 16 labels, 16 integer counters, 64 extra filters and 64 KiB of selector, expression and extra text. Larger forms stay on the normal path. The existing request size and hop limits apply.
* Workers check their estimated retained state between bounded input batches. At 1 MiB they emit intermediate groups and clear the map. One key can therefore appear in several batches. Individual worker stages also enforce a 64 MiB budget. The root still charges the complete merged state against its configured query budget. High-cardinality grouping can cost as much as returning rows and still exceed the root budget.
* Each reduced frame holds up to 512 groups and 8 MiB of decoded data. Responses use the negotiated Snappy or uncompressed format. RPCs require trusted peers because they carry selectors and label values. Keep them on the [protected storage network](cluster.md#access-controls).
* In each peer's `NodeStatus`, `Read` counts ordinary rows. `ReducedScans` counts completed reduction streams, `ReducedGroups` counts transferred intermediate groups and `ReducedRows` counts matching source events represented by those completed streams. A relaying frontend reports its own hop. Adding counters from all levels of a tree would count the same data more than once.

## Reproduce the measurement

```sh
go test -race -count=3 -run '^TestCounts' -v ./internal/cluster
go test -race ./internal/aggregate ./internal/search ./internal/app
```

[The transfer test](../internal/cluster/counts_test.go) inserts 60,000 synthetic events across two real temporary storage databases, including flushed parts and pending WAL rows. It issues the same HTTP query with and without peer reduction and requires each public response to match a standalone database byte for byte. The baseline suppresses the capability on each storage node. It retains the existing column projection and Snappy compression. The test measures the two RPC response bodies together, including framing and completion data. HTTP headers, requests and the public client response are excluded.

Three consecutive race-enabled runs on December 25, 2026 produced these ranges.

| Request | Projected rows, bytes | Reduced groups, bytes | Raw / reduced |
| --- | ---: | ---: | ---: |
| Count all | 134,556 | 420 | 320× |
| Count by application | 300,920–302,212 | 496 | 607–609× |
| Five-second hits by application | 297,947–302,706 | 1,023–1,027 | 290–296× |
| Grouped count, presence, absence, message bytes and rate | 920,416–922,095 | 576 | 1,598–1,601× |

These figures describe transfer volume for the synthetic fixture. Compression varies with field order. They do not measure latency, WAN reliability, or production throughput.

A separate [mixed-version process test](../internal/cluster/counts_compat_test.go) accepts a trusted older **Open VLogs** executable that predates the extension.

```sh
OPEN_VLOGS_TEST_LEGACY_BINARY=/absolute/path/to/old-open-vlogs \
  go test -race -count=1 -v -run '^TestCountsCompatibilityProcess$' ./internal/cluster
```

The check ran with the pre-extension RPC and planner sources from `8c83ed0`, using private temporary storage and loopback. Both frontend generations queried the same old and new leaves. Four queries over 7,201 events matched the standalone result. Across those requests the new frontend received 14,400 ordinary rows from the older leaf and 52 intermediate groups from the upgraded leaf.
