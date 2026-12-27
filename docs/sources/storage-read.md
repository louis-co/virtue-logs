# Reading Open VLogs with VictoriaLogs 1.57.0

A trusted VictoriaLogs select frontend can query one or more Open VLogs storage nodes through an opt-in subset of the private v5 read protocol. The [public cluster guide](https://docs.victoriametrics.com/victorialogs/cluster/) describes node roles, HTTP routing, authentication and transport security. The form and response formats below come from observing ordinary reads between disposable [v1.57.0 releases](https://github.com/VictoriaMetrics/VictoriaLogs/releases/tag/v1.57.0) on loopback with synthetic data. Recheck compatibility before upgrading.

## Connect a select frontend

Enable the adapter only on the authenticated storage node. Keep the internal listener private. The storage credential grants administrative access across tenants. Restrict access to the frontend and authorize its callers separately, including the tenant they may request. The frontend sends one tenant per v5 query or metadata RPC.

For an isolated loopback drill, provision an [access policy](../operations.md) containing an administrator with `token_file` pointing to a protected file. Set `POLICY_PATH` to that policy and `ADMIN_TOKEN_PATH` to the same **raw** token file. Start the storage server in a disposable directory.

```sh
open-vlogs -httpListenAddr=127.0.0.1:19428 -storageDataPath=./drill-data \
  -auth.file="$POLICY_PATH" -internalselect.victoriaLogs \
  -select.disablePublic -insert.disablePublic
```

The flag defaults off. It requires authenticated local storage, an enabled private select route, and TLS on every TCP listener outside literal loopback addresses. It cannot be combined with a bridge, `-storageNode`, `-insert.victoriaLogs`, `-select.disable` or `-internalselect.disable`. A Unix listener is also allowed. Protect its parent directory. The public-only switches leave the private routes available. Add `-insert.disable` to prevent private writes as well.

Start the release in a separate disposable directory.

```sh
victoria-logs-prod \
  -httpListenAddr=127.0.0.1:19429 \
  -storageNode=127.0.0.1:19428 \
  -storageNode.bearerTokenFile="$ADMIN_TOKEN_PATH" \
  -insert.disable \
  -search.allowPartialResponse=false
```

The automated drill uses `-storageNode.bearerToken=<raw-synthetic-token>` with a fresh random test value. Supply only one of the two token flags. Omit the `Bearer ` prefix because the frontend adds it. Avoid passing live credentials on the command line. Outside loopback, use a protected network with verified TLS, including `-storageNode.tls` and the appropriate CA or server name settings. See the [cluster security guide](https://docs.victoriametrics.com/victorialogs/cluster/#security).

Send ordinary public requests to the frontend. This example assumes synthetic rows for tenant 258:7 in the stated interval. Adjust the bounds to the fixture.

```sh
curl -fsS -H 'AccountID: 258' -H 'ProjectID: 7' \
  --data-urlencode 'query=* | fields _time, _msg, host | sort by (_time desc)' \
  --data-urlencode 'start=2026-10-01T00:00:00Z' \
  --data-urlencode 'end=2026-10-01T00:01:00Z' \
  --data-urlencode 'allow_partial_response=0' \
  http://127.0.0.1:19429/select/logsql/query

curl -fsS -H 'AccountID: 258' -H 'ProjectID: 7' \
  --data-urlencode 'query=*' --data-urlencode 'field=host' \
  --data-urlencode 'start=2026-10-01T00:00:00Z' \
  --data-urlencode 'end=2026-10-01T00:01:00Z' \
  --data-urlencode 'allow_partial_response=0' \
  http://127.0.0.1:19429/select/logsql/field_values
```

## Supported reads

- Supply explicit positive `start` and `end` bounds up to 31 days apart. The start is inclusive and the public end is exclusive. The release sends a closed UTC nanosecond range to storage. The 31-day bound applies after any bucket alignment by the frontend.
- Select all rows with `*` or combine simple terms by conjunction. Examples include `host:=red`, `host:!=blue`, `event host:bl*`, `optional:*`, `{host="red"}` and a local `_stream_id` selector. The adapter accepts a restricted literal grammar. It refuses nested queries, OR expressions, arbitrary regular expressions and relative time expressions on the wire.
- Row queries allow an explicit `fields` projection of up to 128 distinct simple names and [bounded sorting, distinct groups and ranking](storage-rows.md). Multi-key sorts allow up to 16 distinct keys, individual directions and a positive sorted limit. A projection before sorting must retain every key. Ordinary rows retain duplicate occurrences. Without sorting, compare results as multisets. Equal keys have no guaranteed secondary order.
- Metadata includes `field_names`, `field_values`, `streams`, `stream_ids`, `stream_field_names` and `stream_field_values`. Names and values accept a case-sensitive substring filter. Leave metadata limits at zero for complete counts. A positive wire limit must exceed the number of distinct results. Missing ordinary fields contribute to the empty-string value bucket. Missing stream labels contribute no hits.
- Field-name hits on the release can depend on physical block layout. The adapter requires a uniform field set per stream in the scanned window for `field_names`. It refuses rows with missing or shadowed stream labels. Stream IDs remain opaque Open VLogs identifiers. Use IDs read from the same database. A separate VictoriaLogs store can assign other IDs to identical labels.
- The v5 query and metadata routes refuse unbounded reads, hidden-field policies, partial responses, unsorted limit pipes and subquery stages. The frontend can perform local processing, so support depends on the actual storage request it generates. Keep partial responses disabled at the frontend, especially with multiple storage nodes.

**Avoid unsorted limits and limited `uniq` on mixed clusters.** A released frontend can return early from a responding shard before another shard's rejection arrives, even with partial responses disabled. A successful status alone cannot verify those results. See [supported row operations](storage-rows.md#storage-requests-and-limits).

The same frontend supports [tenant discovery and live tails](storage-discovery.md). Tenant enumeration has its own limits on candidates and time. Tail polling uses bounded reads and can miss late arrivals outside the lookback.

## Counts and time series

Send these requests to the released frontend, using the same tenant headers and explicit time bounds as above. The frontend translates each to a bounded `query` RPC with one final `stats_remote` stage.

| Public path under `/select/logsql/` | Example `query` | Additional form fields |
| --- | --- | --- |
| `hits` | `*` | `step=1s`, `field=host` |
| `stats_query` | `* \| stats by (host) count() as events` | |
| `stats_query_range` | `* \| stats by (host) count() as events, rate() as r` | `step=1s`, `offset=300ms` |
| `query` | `* \| stats by (_time:1m, host) count() as events` | |

The release can expand the scan to whole buckets for `hits` and `stats_query_range`. Storage uses the exact window in the RPC, including events in those expanded edges. For a fixed step, add the signed offset to the event time, round down to a multiple of the step from the Unix epoch, then subtract the offset. Wire intervals use integer nanoseconds or a single duration with `ns`, `ms`, `s`, `m`, `h`, `d` or `w`. The step must be positive and both step and offset magnitude must fit within 31 days. Calendar periods and buckets on other columns are unsupported.

- Use up to 16 distinct grouping fields and 16 metrics. Group on simple fields, exact `_time` or a fixed `_time` bucket. Missing group values form an empty-string group. Results without a group key include a zero state even when no rows match.
- Supported count metrics are `count()` (sent as `count(*)`), `count(field)`, `count_empty(field)`, `rate()` and `sum_len(field)`. With up to 16 explicit fields, `count` tests whether any is present, `count_empty` tests whether all are absent and `sum_len` adds byte lengths. Avoid `sum_len` on `_time`, `_stream` or `_stream_id` because their stored representations can differ. The adapter rejects those forms.
- [Numeric aggregates](storage-numeric.md) include `sum`, `avg`, `min` and `max` on one explicit field per function. Check data spellings before using this path. Ambiguous numeric forms and unsupported values can reject an entire query.
- Use simple aliases or the release's default expression names. Simple `if` conditions such as `count() if (host:=red) as red` share the query's 16-term filter budget. Prefix field selectors, distinct counts, quantiles, mixed unsupported metrics and extra storage stages fail the entire request.
- Every occurrence contributes independently, including identical events on different nodes. Configure distinct shards. The frontend merges the per-shard states, computes rates and renders the public series. The adapter never retries an unsupported reduction as a row scan.

## Bounds and framing

The v5 query and metadata operations use seven exact POST routes under `/internal/rpc/select/`. Native Open VLogs routes retain their own version checks. Each request needs a single Authorization header and a successful admin check. Multipart fields carry `version=v5`, a canonical singleton `tenant_ids` array, `query`, `timestamp`, `disable_compression`, `allow_partial_response=false` and `hidden_fields_filters=null`. Metadata adds operation-specific `field`, `filter` and `limit` parts. Unexpected or repeated form fields fail closed.

Two requests can run at once. Each has a 15-second deadline, a 64 KiB request cap, an 8 KiB query cap and at most 16 filter terms including the window. Before applying predicates, the adapter counts up to 20,000 in-window rows, 200,000 fields and 8 MiB of logical row data. The statistics reducer has a separate 8 MiB memory budget for group state. Both the encoded response and its uncompressed payload are capped at 8 MiB. It buffers the result through scan completion and returns an HTTP error on unsupported semantics, exceeded bounds or incomplete storage reads.

Query frames start with an eight-byte big-endian payload size. Row blocks use tag 0 and the final statistics block uses tag 1. Each block carries unsigned variable-length row and column counts. The adapter emits one-row blocks with length-prefixed field names, a constant marker and length-prefixed string values. For `stats_remote`, each data block represents one group. Group labels come first, followed by metrics in declaration order. Each metric state occupies a length-prefixed byte string. Counters use unsigned variable-length integers. [Numeric states](storage-numeric.md#intermediate-states) can contain binary64 totals, counts or selected text. For example, a count of 16,665 has the value bytes `03 99 82 01`, including the length. A rate carries its event count. Metadata carries a big-endian 64-bit entry count, string and big-endian 64-bit hit-count pairs, then the statistics row. With default compression, Zstandard applies to each query frame payload or to the entire metadata body. The release also supports `-select.disableCompression`. Storage-specific statistics unavailable locally are zero in the required trailer. Avoid interpreting those counters as measurements of VictoriaLogs storage.

## Repeat the comparison

```sh
OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod \
  GOMAXPROCS=2 go test -race ./internal/cluster ./internal/app ./cmd/open-vlogs -run '^TestVictoria(Read|Tail|Discovery)' -count=1 -v
```

The opt-in reference test starts a released select frontend and an independent released single-node store. It compares public results against identical synthetic events, checks full rows and local stream IDs against the Open VLogs fixture, and requires explicit errors for unsupported operations. The [shard comparison](../../internal/cluster/victoria_stats_reference_test.go) checks public hits, instant vectors, range matrices and rows with duplicates, sparse labels, signed offsets, empty results and multiple tenants. It compares two Open VLogs shards and a mixed Open VLogs and released VictoriaLogs pair against the same released single-node dataset. Both compression modes run on loopback. A [combined frontend check](../../cmd/open-vlogs/victoria_read_test.go) writes through the release to an Open VLogs node with public routes disabled, flushes and reads duplicates from two projects. It checks reader denial, revoked credentials and recovery with a new token. Without the binary, the admission and failure tests still run.
