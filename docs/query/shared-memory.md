# Shared query memory

Concurrent queries on a frontend share a memory budget for retained execution
state. A large sort, for example, can leave too little space for another
query to add a stats group. The second query fails immediately. A streaming
filter or fixed-column [CSV export](csv.md) can still run with a full pool
if its pipeline needs no retained state.

The sizing rule follows the [VictoriaLogs v1.57.0 query limits](https://github.com/VictoriaMetrics/VictoriaLogs/blob/v1.57.0/docs/victorialogs/querying/README.md#resource-usage-limits).
The shared limit is half of the allowed memory. The [VictoriaLogs flag
reference](https://docs.victoriametrics.com/victorialogs/#list-of-command-line-flags)
gives a default allowance of 60% of RAM.

| Open VLogs settings | Shared query limit | Local decoded column cache limit |
| --- | --- | --- |
| Positive `-memory.allowedBytes=B` | B / 2 | B |
| Otherwise, positive `-memory.allowedPercent=P` | P / 2 percent of detected RAM | P percent of detected RAM |
| Both zero or omitted | 30% of detected RAM | Smaller of 64 MiB and one eighth of detected RAM |

Byte limits round down, with a one-byte minimum. Detection uses the smallest
known host, Linux cgroup and positive Go memory limit. When detection fails,
the defaults are 256 MiB for queries and 64 MiB for the cache. An explicit
percentage then requires a byte override.

For example, `-memory.allowedBytes=512MiB -search.maxMemoryPerQuery=96MiB`
allows 256 MiB of combined query reservations, with a separate 96 MiB
limit for each blocking stage. The latter flag defaults to 256 MiB.
A stateless frontend gets the same query limit without opening a cache.
Each frontend has its own pool across tenants and the built-in sample workspace. Local cache capacity remains
independent, so leave room for both budgets and other process memory.

## Diagnosing failures

Before output starts, memory exhaustion returns HTTP 422. During a download,
check the `X-Open-VLogs-Error` trailer and discard an incomplete stream.
Framed downloads omit the successful terminal frame on error. Allowing partial
shard reads never turns a frontend memory failure into a successful reduction.
Retry after other queries finish, narrow the time range, filter earlier or
reduce grouping cardinality. For ordered pages, a sort with a limit can
retain fewer rows.

Use these [query memory metrics](https://docs.victoriametrics.com/victorialogs/metrics/#vl_query_memory_usage_bytes)
on `/metrics`.

| Metric | Meaning |
| --- | --- |
| `vl_query_memory_usage_bytes` | Current reservations across running queries |
| `vl_query_memory_limit_bytes` | Shared capacity, previously the per-stage cap |
| `vl_query_memory_limit_reached_total` | Failed shared reservations |
| `open_vlogs_query_stage_memory_limit_bytes` | Independent per-stage cap |
| `open_vlogs_select_memory_rejections_total` | Requests that failed a shared or local query memory check, including interrupted streams |

## Accounting boundaries

The frontend charges sorts and bounded pages, stats and windows, distinct
sets, discovery groups, facets, joins, unions, membership lookups, stream
context, pending tail events, hits, time-series results, observed block
metadata and collected rows. Local column reductions and merged shard counts
use the same checks. Child plans release their own working state after each
lookup. The parent reserves retained side rows as they arrive. Replacements
can return space, and a join reuses the reservation for its largest output
batch. Other reservations can conservatively overlap through the final
response write. Completion, errors and cancellation release the remaining
reservations when the handler unwinds.

When a query groups or joins on several fields, the engine checks the
input values against existing keys before copying them. It reserves space
before building a new combined key, even if a field appears many times in
the key list. At the exact limit, an existing group can still increment a
counter. A new time bucket or another matching join row can require more
space. `count_uniq_hash` hashes the fields directly and retains only the hash.

These are estimates based on retained values and data structures. Heap usage
also depends on Go map and slice capacity, allocator overhead, temporary
objects, garbage collection and sharing between stages. Parsing, transient
input and transform batches, storage reads and caches, RPC buffers,
serialization and HTTP buffering are outside the pool. Storage-side partial
reducers have separate batch and stage bounds. Standalone compiler users
outside the query server retain their own limits.
