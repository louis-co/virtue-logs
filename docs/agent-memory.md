# Agent memory budgets

`ovagent` uses `-memory.allowedBytes` and `-memory.allowedPercent` to bound the
tables and text retained by its live batch-local string caches. These caches
reuse field names, values, canonical stream labels and stream IDs. The agent
allocates them on demand. A smaller allowance can increase CPU and allocation
work. **Process RSS can exceed this budget.**

For example, with only HTTP ingestion, these settings allow four simultaneous
inserts and up to 64 KiB of cache per active batch.

```sh
ovagent -remoteWrite.url=http://127.0.0.1:9428 \
  -maxConcurrentInserts=4 -memory.allowedBytes=256KiB
```

## Choosing the allowance

- `-memory.allowedPercent` defaults to `60`. When used, it must be finite,
  at least 1 and below 100. Fractional values such as `12.5` work. The agent
  truncates the calculated byte count.
- `-memory.allowedBytes` defaults to `0`. A positive byte count overrides the
  percentage, including its range check. A supplied percentage must still
  be a finite number. The byte count must leave some RAM when the total is
  known. Use plain bytes, decimal `KB`, `MB`, `GB`, `TB` or binary `KiB`, `MiB`,
  `GiB`, `TiB`. Suffixes are case insensitive. The agent scales the number
  before truncating fractional bytes, so `1.5KiB` means 1536 and `0.5` falls
  back to the percentage. Negative, nonfinite and overflowing sizes fail.
- At startup, the shared [memory detector](../internal/membudget/memory.go)
  uses the smallest known physical RAM, Linux cgroup limit and positive,
  finite Go runtime memory limit. It checks Linux v1 and v2 roots and
  visible ancestors of the process cgroup. Physical RAM detection also
  supports macOS, FreeBSD and OpenBSD. Changing limits requires a restart
  to resize caches. If detection fails, specify bytes. An explicit
  percentage alone then fails startup, while the implicit default disables
  caching so collection can continue.

## What the limit covers

The agent divides the allowance equally, rounding down, across the maximum
number of simultaneous batches. Idle slots cannot lend memory to busy ones.

| Source | Slots |
| --- | --- |
| HTTP and OTLP gRPC together | One shared `-maxConcurrentInserts` limit, default twice `GOMAXPROCS` at startup |
| Syslog TCP and Unix streams | 1024 per listener, the connection limit |
| Syslog UDP and Unix datagrams | One per listener |
| File collector and Kubernetes collector | One each when enabled, regardless of the number of files |

Disabled ingestion listeners consume no slots. Each slot pays for the fixed
Go `StringCache` structure, then for at most 256 KiB of text. For an effective
string length of `L` bytes the table can hold up to `256 × L` bytes of names
and values. At `L >= 48`, it can also hold `128 × (L + 48)` bytes of labels and
IDs. The [sizing function](../internal/logdata/memory.go) lowers
`-internStringMaxLen` (default 500) until the bound fits. It disables caching
when even two-byte entries cannot fit. Larger strings still ingest normally.
`-internStringDisableCache` always wins. The existing expiry and per-tenant
isolation still apply.

The budget excludes allocator overhead, unreachable objects awaiting garbage
collection, rows, read buffers, compression, request bodies, queue metadata,
credentials and other process memory. It leaves the Go runtime limit intact.
Size requests, send workers, remote blocks and disk capacity separately.
[Queue durability and backpressure](agent.md) stay unchanged. A successful
normal insert still waits for local queue sync. Even a one-byte allowance
does not truncate records, evict packets or lower the remote block limit.

## Compatibility

The [vlagent documentation](https://docs.victoriametrics.com/victorialogs/vlagent/#common-flags)
and v1.57.0 help describe cache limits with the same defaults and precedence.
The released binary also rejects 100 percent or a byte budget consuming all
detected RAM. It falls back to the percentage for negative bytes, whereas
`ovagent` rejects them. The cache layout, slot accounting, Go memory limit
and low-budget fallback above are specific to `ovagent`. There is no storage
block cache or `-blockcache.missesBeforeCaching` flag in the agent. The
[server's decoded column cache](operations.md) keeps its own defaults.
